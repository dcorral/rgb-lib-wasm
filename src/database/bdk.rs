//! Persistence of the BDK wallet [`ChangeSet`] in the `bdk_*` tables, which mirror `bdk_chain`'s.
//! The derived SPK cache is left out: the wallet does not enable `use_spk_cache`.

use super::*;
use crate::database::db::RgbLibDatabase;
use bdk_wallet::bitcoin::consensus::{Decodable, Encodable};
use bdk_wallet::chain::{BlockId, ConfirmationBlockTime, DescriptorId};
use bdk_wallet::miniscript::{Descriptor, DescriptorPublicKey};
use sea_orm::{
    ActiveValue, ColumnTrait, DatabaseConnection, DbErr, EntityTrait, QueryFilter,
    sea_query::{Alias, Expr, ExprTrait, Func, OnConflict, SimpleExpr},
};

use crate::database::entities::{
    bdk_anchor, bdk_block, bdk_descriptor_last_revealed, bdk_tx, bdk_txout,
    bdk_wallet as bdk_wallet_entity, bdk_wallet_locked_outpoint,
    prelude::{
        BdkAnchor, BdkBlock, BdkDescriptorLastRevealed, BdkTx, BdkTxout,
        BdkWallet as BdkWalletEntity, BdkWalletLockedOutpoint,
    },
};

fn bad_row(e: impl fmt::Display) -> Error {
    Error::Database {
        details: format!("invalid BDK data: {e}"),
    }
}

// The wallet-level data is stored in a single row, pinned to this ID, as in BDK.
const BDK_WALLET_ID: i32 = 0;

/// The `bdk_tx` columns a [`bdk_wallet::chain::tx_graph::ChangeSet`] can carry for one transaction.
#[derive(Default)]
struct TxRow {
    raw_tx: Option<Vec<u8>>,
    first_seen: Option<u64>,
    last_seen: Option<u64>,
    last_evicted: Option<u64>,
}

fn encode_tx(tx: &BdkTransaction) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    tx.consensus_encode(&mut bytes).map_err(bad_row)?;
    Ok(bytes)
}

fn decode_tx(bytes: &[u8]) -> Result<BdkTransaction, Error> {
    let tx =
        BdkTransaction::consensus_decode_from_finite_reader(&mut &bytes[..]).map_err(bad_row)?;
    Ok(tx)
}

/// Upsert expression keeping the stored `bdk_tx` value when the incoming one is NULL.
fn keep_stored_bdk_tx(column: bdk_tx::Column) -> SimpleExpr {
    Func::coalesce([
        Expr::col((Alias::new("excluded"), column)),
        Expr::col((bdk_tx::Entity, column)),
    ])
    .into()
}

impl RgbLibDatabase {
    /// Get the aggregate BDK [`ChangeSet`] from the database.
    pub(crate) fn get_bdk_changeset(&self) -> Result<ChangeSet, Error> {
        load_changeset(&self.connection)
    }

    /// Merge the given BDK [`ChangeSet`] delta into what is stored.
    pub(crate) fn update_bdk_changeset(&self, changeset: &ChangeSet) -> Result<(), Error> {
        let txn = self.begin()?;
        persist_changeset(&self.connection, changeset)?;
        txn.commit()
    }
}

fn load_changeset(connection: &DatabaseConnection) -> Result<ChangeSet, Error> {
    let mut changeset = ChangeSet::default();

    // wallet-level data
    if let Some(row) = BdkWalletEntity::find_by_id(BDK_WALLET_ID).one(connection)? {
        changeset.descriptor = row
            .descriptor
            .map(|d| Descriptor::<DescriptorPublicKey>::from_str(&d))
            .transpose()
            .map_err(bad_row)?;
        changeset.change_descriptor = row
            .change_descriptor
            .map(|d| Descriptor::<DescriptorPublicKey>::from_str(&d))
            .transpose()
            .map_err(bad_row)?;
        changeset.network = row
            .network
            .map(|n| BdkNetwork::from_str(&n))
            .transpose()
            .map_err(bad_row)?;
    }

    // locked outpoints
    for row in BdkWalletLockedOutpoint::find().all(connection)? {
        let outpoint = OutPoint::new(Txid::from_str(&row.txid).map_err(bad_row)?, row.vout);
        changeset.locked_outpoints.outpoints.insert(outpoint, true);
    }

    // local chain
    for row in BdkBlock::find().all(connection)? {
        let hash = BlockHash::from_str(&row.block_hash).map_err(bad_row)?;
        changeset
            .local_chain
            .blocks
            .insert(row.block_height, Some(hash));
    }

    // tx graph
    for row in BdkTx::find().all(connection)? {
        let txid = Txid::from_str(&row.txid).map_err(bad_row)?;
        if let Some(raw_tx) = row.raw_tx {
            changeset.tx_graph.txs.insert(Arc::new(decode_tx(&raw_tx)?));
        }
        if let Some(first_seen) = row.first_seen {
            changeset
                .tx_graph
                .first_seen
                .insert(txid, first_seen.parse().map_err(bad_row)?);
        }
        if let Some(last_seen) = row.last_seen {
            changeset
                .tx_graph
                .last_seen
                .insert(txid, last_seen.parse().map_err(bad_row)?);
        }
        if let Some(last_evicted) = row.last_evicted {
            changeset
                .tx_graph
                .last_evicted
                .insert(txid, last_evicted.parse().map_err(bad_row)?);
        }
    }
    for row in BdkTxout::find().all(connection)? {
        let outpoint = OutPoint::new(Txid::from_str(&row.txid).map_err(bad_row)?, row.vout);
        changeset.tx_graph.txouts.insert(
            outpoint,
            TxOut {
                value: BdkAmount::from_sat(row.value.parse().map_err(bad_row)?),
                script_pubkey: ScriptBuf::from_bytes(row.script),
            },
        );
    }
    for row in BdkAnchor::find().all(connection)? {
        let txid = Txid::from_str(&row.txid).map_err(bad_row)?;
        let hash = BlockHash::from_str(&row.block_hash).map_err(bad_row)?;
        changeset.tx_graph.anchors.insert((
            ConfirmationBlockTime {
                block_id: BlockId {
                    height: row.block_height,
                    hash,
                },
                confirmation_time: row.confirmation_time.parse().map_err(bad_row)?,
            },
            txid,
        ));
    }

    // indexer (`spk_cache` is left out, see the module note)
    for row in BdkDescriptorLastRevealed::find().all(connection)? {
        let descriptor_id = DescriptorId::from_str(&row.descriptor_id).map_err(bad_row)?;
        changeset
            .indexer
            .last_revealed
            .insert(descriptor_id, row.last_revealed);
    }

    Ok(changeset)
}

fn persist_changeset(connection: &DatabaseConnection, changeset: &ChangeSet) -> Result<(), Error> {
    // wallet-level data
    if let Some(descriptor) = &changeset.descriptor {
        BdkWalletEntity::insert(bdk_wallet_entity::ActiveModel {
            id: ActiveValue::Set(BDK_WALLET_ID),
            descriptor: ActiveValue::Set(Some(descriptor.to_string())),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(bdk_wallet_entity::Column::Id)
                .update_column(bdk_wallet_entity::Column::Descriptor)
                .to_owned(),
        )
        .exec(connection)?;
    }
    if let Some(change_descriptor) = &changeset.change_descriptor {
        BdkWalletEntity::insert(bdk_wallet_entity::ActiveModel {
            id: ActiveValue::Set(BDK_WALLET_ID),
            change_descriptor: ActiveValue::Set(Some(change_descriptor.to_string())),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(bdk_wallet_entity::Column::Id)
                .update_column(bdk_wallet_entity::Column::ChangeDescriptor)
                .to_owned(),
        )
        .exec(connection)?;
    }
    if let Some(network) = &changeset.network {
        BdkWalletEntity::insert(bdk_wallet_entity::ActiveModel {
            id: ActiveValue::Set(BDK_WALLET_ID),
            network: ActiveValue::Set(Some(network.to_string())),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(bdk_wallet_entity::Column::Id)
                .update_column(bdk_wallet_entity::Column::Network)
                .to_owned(),
        )
        .exec(connection)?;
    }

    // locked outpoints
    for (outpoint, is_locked) in &changeset.locked_outpoints.outpoints {
        if *is_locked {
            let res = BdkWalletLockedOutpoint::insert(bdk_wallet_locked_outpoint::ActiveModel {
                idx: ActiveValue::NotSet,
                txid: ActiveValue::Set(outpoint.txid.to_string()),
                vout: ActiveValue::Set(outpoint.vout),
            })
            .on_conflict(
                OnConflict::columns([
                    bdk_wallet_locked_outpoint::Column::Txid,
                    bdk_wallet_locked_outpoint::Column::Vout,
                ])
                .do_nothing()
                .to_owned(),
            )
            .exec(connection);
            // this returns RecordNotInserted if the outpoint is already stored and on_conflict is
            // do_nothing, which is the intended outcome for insert-or-ignore
            match res {
                Ok(_) | Err(DbErr::RecordNotInserted) => {}
                Err(err) => return Err(err.into()),
            }
        } else {
            BdkWalletLockedOutpoint::delete_many()
                .filter(bdk_wallet_locked_outpoint::Column::Txid.eq(outpoint.txid.to_string()))
                .filter(bdk_wallet_locked_outpoint::Column::Vout.eq(outpoint.vout))
                .exec(connection)?;
        }
    }

    // local chain
    for (height, hash) in &changeset.local_chain.blocks {
        match hash {
            Some(hash) => {
                BdkBlock::insert(bdk_block::ActiveModel {
                    idx: ActiveValue::NotSet,
                    block_height: ActiveValue::Set(*height),
                    block_hash: ActiveValue::Set(hash.to_string()),
                })
                .on_conflict(
                    OnConflict::column(bdk_block::Column::BlockHeight)
                        .update_column(bdk_block::Column::BlockHash)
                        .to_owned(),
                )
                .exec(connection)?;
            }
            None => {
                BdkBlock::delete_many()
                    .filter(bdk_block::Column::BlockHeight.eq(*height))
                    .exec(connection)?;
            }
        }
    }

    // tx graph: a transaction's raw bytes and its timestamps arrive in separate maps, and an
    // anchor needs its transaction to exist for the foreign key, so gather them and write each
    // txid once
    let mut tx_rows: BTreeMap<Txid, TxRow> = BTreeMap::new();
    for tx in &changeset.tx_graph.txs {
        tx_rows.entry(tx.compute_txid()).or_default().raw_tx = Some(encode_tx(tx)?);
    }
    for (txid, first_seen) in &changeset.tx_graph.first_seen {
        tx_rows.entry(*txid).or_default().first_seen = Some(*first_seen);
    }
    for (txid, last_seen) in &changeset.tx_graph.last_seen {
        tx_rows.entry(*txid).or_default().last_seen = Some(*last_seen);
    }
    for (txid, last_evicted) in &changeset.tx_graph.last_evicted {
        tx_rows.entry(*txid).or_default().last_evicted = Some(*last_evicted);
    }
    // the anchor references its transaction, which may not be stored in full yet; a stub row
    // keeps the foreign key satisfied, exactly as bdk_chain does
    for (_, txid) in &changeset.tx_graph.anchors {
        tx_rows.entry(*txid).or_default();
    }
    for (txid, row) in tx_rows {
        BdkTx::insert(bdk_tx::ActiveModel {
            idx: ActiveValue::NotSet,
            txid: ActiveValue::Set(txid.to_string()),
            raw_tx: ActiveValue::Set(row.raw_tx),
            first_seen: ActiveValue::Set(row.first_seen.map(|v| v.to_string())),
            last_seen: ActiveValue::Set(row.last_seen.map(|v| v.to_string())),
            last_evicted: ActiveValue::Set(row.last_evicted.map(|v| v.to_string())),
        })
        .on_conflict(
            // a changeset carries any subset of these columns, so an absent value must leave
            // what is already stored alone instead of overwriting it with NULL
            OnConflict::column(bdk_tx::Column::Txid)
                .value(
                    bdk_tx::Column::RawTx,
                    keep_stored_bdk_tx(bdk_tx::Column::RawTx),
                )
                .value(
                    bdk_tx::Column::FirstSeen,
                    keep_stored_bdk_tx(bdk_tx::Column::FirstSeen),
                )
                .value(
                    bdk_tx::Column::LastSeen,
                    keep_stored_bdk_tx(bdk_tx::Column::LastSeen),
                )
                .value(
                    bdk_tx::Column::LastEvicted,
                    keep_stored_bdk_tx(bdk_tx::Column::LastEvicted),
                )
                .to_owned(),
        )
        .exec(connection)?;
    }
    for (outpoint, txout) in &changeset.tx_graph.txouts {
        BdkTxout::insert(bdk_txout::ActiveModel {
            idx: ActiveValue::NotSet,
            txid: ActiveValue::Set(outpoint.txid.to_string()),
            vout: ActiveValue::Set(outpoint.vout),
            value: ActiveValue::Set(txout.value.to_sat().to_string()),
            script: ActiveValue::Set(txout.script_pubkey.to_bytes()),
        })
        .on_conflict(
            OnConflict::columns([bdk_txout::Column::Txid, bdk_txout::Column::Vout])
                .update_columns([bdk_txout::Column::Value, bdk_txout::Column::Script])
                .to_owned(),
        )
        .exec(connection)?;
    }
    for (anchor, txid) in &changeset.tx_graph.anchors {
        BdkAnchor::insert(bdk_anchor::ActiveModel {
            idx: ActiveValue::NotSet,
            txid: ActiveValue::Set(txid.to_string()),
            block_height: ActiveValue::Set(anchor.block_id.height),
            block_hash: ActiveValue::Set(anchor.block_id.hash.to_string()),
            confirmation_time: ActiveValue::Set(anchor.confirmation_time.to_string()),
        })
        .on_conflict(
            OnConflict::columns([
                bdk_anchor::Column::Txid,
                bdk_anchor::Column::BlockHeight,
                bdk_anchor::Column::BlockHash,
            ])
            .update_column(bdk_anchor::Column::ConfirmationTime)
            .to_owned(),
        )
        .exec(connection)?;
    }

    // indexer (`spk_cache` is left out, see the module note)
    for (descriptor_id, last_revealed) in &changeset.indexer.last_revealed {
        let res = BdkDescriptorLastRevealed::insert(bdk_descriptor_last_revealed::ActiveModel {
            idx: ActiveValue::NotSet,
            descriptor_id: ActiveValue::Set(descriptor_id.to_string()),
            last_revealed: ActiveValue::Set(*last_revealed),
        })
        // never lower the stored index: BDK's `ChangeSet::merge` keeps the greater value and the
        // persisted one has to behave the same way, or a stale writer would silently un-reveal
        // indices that have already been handed out
        .on_conflict(
            OnConflict::column(bdk_descriptor_last_revealed::Column::DescriptorId)
                .update_column(bdk_descriptor_last_revealed::Column::LastRevealed)
                .action_and_where(
                    Expr::col((
                        Alias::new("excluded"),
                        bdk_descriptor_last_revealed::Column::LastRevealed,
                    ))
                    .gt(Expr::col((
                        bdk_descriptor_last_revealed::Entity,
                        bdk_descriptor_last_revealed::Column::LastRevealed,
                    ))),
                )
                .to_owned(),
        )
        .exec(connection);
        // the guarded update touches no row when the stored index is already the greater one
        match res {
            Ok(_) | Err(DbErr::RecordNotInserted) => {}
            Err(err) => return Err(err.into()),
        }
    }

    Ok(())
}

/// Persists the BDK wallet in the wallet database.
pub(crate) struct BdkPersister {
    pub(crate) database: Arc<RgbLibDatabase>,
}

impl BdkPersister {
    /// The error of a BDK load through this persister.
    pub(crate) fn load_error(e: bdk_wallet::LoadWithPersistError<Error>) -> Error {
        match e {
            bdk_wallet::LoadWithPersistError::Persist(e) => e,
            bdk_wallet::LoadWithPersistError::InvalidChangeSet(e) => e.into(),
        }
    }

    /// The error of a BDK creation through this persister.
    pub(crate) fn create_error(e: bdk_wallet::CreateWithPersistError<Error>) -> Error {
        match e {
            bdk_wallet::CreateWithPersistError::Persist(e) => e,
            e => Error::Internal {
                details: e.to_string(),
            },
        }
    }
}

impl bdk_wallet::WalletPersister for BdkPersister {
    type Error = Error;

    fn initialize(persister: &mut Self) -> Result<ChangeSet, Error> {
        persister.database.get_bdk_changeset()
    }

    fn persist(persister: &mut Self, changeset: &ChangeSet) -> Result<(), Error> {
        persister.database.update_bdk_changeset(changeset)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bdk_wallet::bitcoin::{TxIn, absolute::LockTime, hashes::Hash as _, transaction::Version};

    const TPUB: &str = "tpubD6NzVbkrYhZ4WLczPJWReQycCJdd6YVWXubbVUFnJ5KgU5MDQrD998ZJLSmaB7GVcCnJSDWprxmrGkJ6SvgQC6QAffVpqSvonXmeizXcrkN";

    fn tx() -> BdkTransaction {
        BdkTransaction {
            version: Version::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn::default()],
            output: vec![TxOut {
                value: BdkAmount::from_sat(1000),
                script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
            }],
        }
    }

    // every table
    #[test]
    fn changeset_round_trip() {
        let db = RgbLibDatabase::new().unwrap();
        let tx = tx();
        let txid = tx.compute_txid();
        let descriptor =
            |path| Descriptor::<DescriptorPublicKey>::from_str(&format!("wpkh({TPUB}/{path}/*)"));
        let mut changeset = ChangeSet {
            descriptor: Some(descriptor(0).unwrap()),
            change_descriptor: Some(descriptor(1).unwrap()),
            network: Some(BdkNetwork::Regtest),
            ..Default::default()
        };
        changeset
            .local_chain
            .blocks
            .insert(100, Some(BlockHash::from_byte_array([7; 32])));
        changeset.tx_graph.txs.insert(Arc::new(tx));
        changeset.tx_graph.txouts.insert(
            OutPoint::new(txid, 0),
            TxOut {
                value: BdkAmount::from_sat(2000),
                script_pubkey: ScriptBuf::from_bytes(vec![0x52]),
            },
        );
        changeset.tx_graph.anchors.insert((
            ConfirmationBlockTime {
                block_id: BlockId {
                    height: 123,
                    hash: BlockHash::from_byte_array([9; 32]),
                },
                confirmation_time: 456,
            },
            txid,
        ));
        changeset.tx_graph.first_seen.insert(txid, 111);
        changeset.tx_graph.last_seen.insert(txid, 222);
        // beyond i64::MAX
        changeset.tx_graph.last_evicted.insert(txid, u64::MAX);
        changeset
            .indexer
            .last_revealed
            .insert(DescriptorId::from_str(&"03".repeat(32)).unwrap(), 5);
        changeset
            .locked_outpoints
            .outpoints
            .insert(OutPoint::new(txid, 1), true);

        // the second write takes the upsert path
        for _ in 0..2 {
            db.update_bdk_changeset(&changeset).unwrap();
        }
        assert_eq!(db.get_bdk_changeset().unwrap(), changeset);
    }

    #[test]
    fn partial_tx_changeset_keeps_stored_columns() {
        let db = RgbLibDatabase::new().unwrap();
        let tx = tx();
        let txid = tx.compute_txid();
        let mut changeset = ChangeSet::default();
        changeset.tx_graph.txs.insert(Arc::new(tx.clone()));
        changeset.tx_graph.first_seen.insert(txid, 111);
        db.update_bdk_changeset(&changeset).unwrap();
        let mut changeset = ChangeSet::default();
        changeset.tx_graph.last_seen.insert(txid, 222);
        db.update_bdk_changeset(&changeset).unwrap();

        let loaded = db.get_bdk_changeset().unwrap().tx_graph;
        assert_eq!(loaded.txs, BTreeSet::from([Arc::new(tx)]));
        assert_eq!(loaded.first_seen.get(&txid), Some(&111));
        assert_eq!(loaded.last_seen.get(&txid), Some(&222));
    }

    #[test]
    fn last_revealed_never_regresses() {
        let db = RgbLibDatabase::new().unwrap();
        let descriptor_id = DescriptorId::from_str(&"03".repeat(32)).unwrap();
        // a stale index does not lower the stored one
        for (written, stored) in [(4, 4), (0, 4), (7, 7)] {
            let mut changeset = ChangeSet::default();
            changeset
                .indexer
                .last_revealed
                .insert(descriptor_id, written);
            db.update_bdk_changeset(&changeset).unwrap();
            let loaded = db.get_bdk_changeset().unwrap().indexer.last_revealed;
            assert_eq!(loaded.get(&descriptor_id), Some(&stored));
        }
    }
}
