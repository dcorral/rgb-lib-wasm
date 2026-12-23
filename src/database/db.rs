//! The wallet database: rgb-lib's SQLite schema, in memory.

use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicU64, Ordering};

use rgb_lib_migration::{Migrator, MigratorTrait};
use rusqlite::Connection;
use rusqlite::backup::{Backup, StepResult};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, ConnectionTrait, Database, DatabaseConnection,
    EntityTrait, ExprTrait, QueryFilter, QueryOrder, QuerySelect,
};

use crate::database::entities::{
    asset, asset_transfer, batch_transfer, coloring, invoice, media, pending_witness_script,
    prelude as e, reserved_txo, token, token_media, transfer, transfer_transport_endpoint,
    transport_endpoint, txo, wallet_transaction,
};
use crate::database::rgb::OUTPOINT_CHUNK;
use crate::utils::fault_point;
use crate::wallet::Balance;

use super::*;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn raw_err(e: rusqlite::Error) -> Error {
    Error::Database {
        details: e.to_string(),
    }
}

/// The unpaid blind invoices with their UTXO: incoming transfers that wait for the counterparty
/// and have no colorings yet. Each one reserves the slot of the single allocation that pays it.
fn unpaid_invoices<'a>(
    transfers: &'a [DbTransfer],
    asset_transfers: &[DbAssetTransfer],
    batch_transfers: &[DbBatchTransfer],
    colorings: &[DbColoring],
) -> Vec<(&'a DbTransfer, &'a Outpoint)> {
    let colored: HashSet<i32> = colorings.iter().map(|c| c.asset_transfer_idx).collect();
    transfers
        .iter()
        .filter(|t| !colored.contains(&t.asset_transfer_idx))
        .filter_map(|t| match &t.recipient_type {
            Some(RecipientTypeFull::Blind { unblinded_utxo }) => t
                .related_transfers(asset_transfers, batch_transfers)
                .ok()
                .filter(|(_, bt)| bt.incoming && bt.status.waiting_counterparty())
                .map(|_| (t, unblinded_utxo)),
            _ => None,
        })
        .collect()
}

/// The wallet database.
pub(crate) struct RgbLibDatabase {
    /// Runs every query.
    pub(crate) connection: DatabaseConnection,
    /// A second connection to the same database, to copy its bytes.
    raw: RefCell<Connection>,
    /// The number of open savepoints.
    depth: Cell<u32>,
    /// A rollback failed: the database can hold the rows of a failed operation.
    broken: Cell<bool>,
}

// `RgbStore` needs it
impl fmt::Debug for RgbLibDatabase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RgbLibDatabase").finish_non_exhaustive()
    }
}

/// An open savepoint. Drop it without a commit to roll back.
pub(crate) struct DbTxn<'a> {
    db: &'a RgbLibDatabase,
    done: bool,
}

impl DbTxn<'_> {
    pub(crate) fn commit(mut self) -> Result<(), Error> {
        self.done = true;
        self.db.release_savepoint()
    }
}

impl Drop for DbTxn<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.db.rollback_savepoint();
        }
    }
}

impl RgbLibDatabase {
    fn connect() -> Result<Self, Error> {
        let url = format!(
            "file:/wallet-{}?vfs=memdb",
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let raw = Connection::open(&url).map_err(raw_err)?;
        raw.busy_timeout(std::time::Duration::ZERO)
            .map_err(raw_err)?;
        raw.execute_batch("PRAGMA page_size = 4096")
            .map_err(raw_err)?;
        let connection = Database::connect(format!("sqlite:{url}"))?;
        connection.execute_unprepared("PRAGMA page_size = 4096")?;
        connection.execute_unprepared("PRAGMA foreign_keys = ON")?;
        Ok(Self {
            connection,
            raw: raw.into(),
            depth: Cell::new(0),
            broken: Cell::new(false),
        })
    }
    pub(crate) fn new() -> Result<Self, Error> {
        let db = Self::connect()?;
        Migrator::up(&db.connection)?;
        Ok(db)
    }
    pub(crate) fn open_savepoint(&self) -> Result<(), Error> {
        self.connection
            .execute_unprepared(&format!("SAVEPOINT sp{}", self.depth.get()))?;
        self.depth.set(self.depth.get() + 1);
        Ok(())
    }
    pub(crate) fn release_savepoint(&self) -> Result<(), Error> {
        let sp = self.depth.get() - 1;
        if let Err(e) = self
            .connection
            .execute_unprepared(&format!("RELEASE sp{sp}"))
        {
            self.rollback_savepoint();
            return Err(e.into());
        }
        self.depth.set(sp);
        Ok(())
    }
    pub(crate) fn rollback_savepoint(&self) {
        let sp = self.depth.get() - 1;
        self.depth.set(sp);
        if self
            .connection
            .execute_unprepared(&format!("ROLLBACK TO sp{sp}; RELEASE sp{sp}"))
            .is_err()
        {
            self.broken.set(true);
        }
    }
    /// Open a transaction. Never hold it across an await.
    pub(crate) fn begin(&self) -> Result<DbTxn<'_>, Error> {
        self.open_savepoint()?;
        Ok(DbTxn {
            db: self,
            done: false,
        })
    }
    /// The bytes of the database.
    pub(crate) fn image(&self) -> Result<Vec<u8>, Error> {
        if self.broken.get() {
            return Err(Error::Database {
                details: "a failed operation could not be rolled back: reload the wallet"
                    .to_owned(),
            });
        }
        if self.depth.get() > 0 {
            return Err(Error::Internal {
                details: "database copied in a transaction".to_owned(),
            });
        }
        Ok(self
            .raw
            .borrow()
            .serialize("main")
            .map_err(raw_err)?
            .to_vec())
    }
    fn load_image(bytes: &[u8]) -> Result<Self, Error> {
        let db = Self::connect()?;
        let mut src = Connection::open_in_memory().map_err(raw_err)?;
        src.deserialize_read_exact("main", bytes, bytes.len(), true)
            .map_err(raw_err)?;
        db.copy_from(&src)?;
        Ok(db)
    }
    /// Open the database in `bytes`.
    pub(crate) fn from_image(bytes: &[u8]) -> Result<Self, Error> {
        let db = Self::load_image(bytes)?;
        Migrator::up(&db.connection)?;
        Ok(db)
    }
    fn copy_from(&self, src: &Connection) -> Result<(), Error> {
        let mut raw = self.raw.borrow_mut();
        let backup = Backup::new(src, &mut raw).map_err(raw_err)?;
        match backup.step(-1).map_err(raw_err)? {
            StepResult::Done => Ok(()),
            other => Err(Error::Database {
                details: format!("cannot copy the database: {other:?}"),
            }),
        }
    }
    /// Go back to `image`, but keep the current BDK data. Return whether BDK changed since the image.
    pub(crate) fn restore(&self, image: &[u8]) -> Result<bool, Error> {
        self.try_restore(image)
            .inspect_err(|_| self.broken.set(true))
    }
    fn try_restore(&self, image: &[u8]) -> Result<bool, Error> {
        if self.depth.get() > 0 {
            return Err(Error::Internal {
                details: "database restored in a transaction".to_owned(),
            });
        }
        let old = Self::load_image(image)?;
        let before = old.get_bdk_changeset()?;
        let current = self.get_bdk_changeset()?;
        let changed = before != current;
        if changed {
            let txn = old.begin()?;
            e::BdkTxout::delete_many().exec(&old.connection)?;
            e::BdkTx::delete_many().exec(&old.connection)?;
            e::BdkBlock::delete_many().exec(&old.connection)?;
            e::BdkDescriptorLastRevealed::delete_many().exec(&old.connection)?;
            e::BdkWalletLockedOutpoint::delete_many().exec(&old.connection)?;
            e::BdkWallet::delete_many().exec(&old.connection)?;
            old.update_bdk_changeset(&current)?;
            txn.commit()?;
        }
        self.copy_from(&old.raw.borrow())?;
        Ok(changed)
    }

    pub(crate) fn set_asset(&self, row: DbAssetActMod) -> Result<i32, Error> {
        Ok(e::Asset::insert(row).exec(&self.connection)?.last_insert_id)
    }

    pub(crate) fn set_asset_transfer(&self, row: DbAssetTransferActMod) -> Result<i32, Error> {
        Ok(e::AssetTransfer::insert(row)
            .exec(&self.connection)?
            .last_insert_id)
    }

    pub(crate) fn set_backup_info(&self, row: DbBackupInfoActMod) -> Result<i32, Error> {
        Ok(e::BackupInfo::insert(row)
            .exec(&self.connection)?
            .last_insert_id)
    }

    pub(crate) fn set_coloring(&self, row: DbColoringActMod) -> Result<i32, Error> {
        Ok(e::Coloring::insert(row)
            .exec(&self.connection)?
            .last_insert_id)
    }

    pub(crate) fn set_media(&self, row: DbMediaActMod) -> Result<i32, Error> {
        Ok(e::Media::insert(row).exec(&self.connection)?.last_insert_id)
    }

    pub(crate) fn set_token(&self, row: DbTokenActMod) -> Result<i32, Error> {
        Ok(e::Token::insert(row).exec(&self.connection)?.last_insert_id)
    }

    pub(crate) fn set_token_media(&self, row: DbTokenMediaActMod) -> Result<i32, Error> {
        Ok(e::TokenMedia::insert(row)
            .exec(&self.connection)?
            .last_insert_id)
    }

    pub(crate) fn set_invoice(&self, row: DbInvoiceActMod) -> Result<i32, Error> {
        Ok(e::Invoice::insert(row)
            .exec(&self.connection)?
            .last_insert_id)
    }

    pub(crate) fn set_transport_endpoint(
        &self,
        row: DbTransportEndpointActMod,
    ) -> Result<i32, Error> {
        Ok(e::TransportEndpoint::insert(row)
            .exec(&self.connection)?
            .last_insert_id)
    }

    pub(crate) fn set_transfer(&self, row: DbTransferActMod) -> Result<i32, Error> {
        Ok(e::Transfer::insert(row)
            .exec(&self.connection)?
            .last_insert_id)
    }

    pub(crate) fn set_transfer_transport_endpoint(
        &self,
        row: DbTransferTransportEndpointActMod,
    ) -> Result<i32, Error> {
        Ok(e::TransferTransportEndpoint::insert(row)
            .exec(&self.connection)?
            .last_insert_id)
    }

    pub(crate) fn set_batch_transfer(&self, mut row: DbBatchTransferActMod) -> Result<i32, Error> {
        if row.updated_at.is_not_set() {
            row.updated_at = row.created_at.clone();
        }
        Ok(e::BatchTransfer::insert(row)
            .exec(&self.connection)?
            .last_insert_id)
    }

    pub(crate) fn set_wallet_transaction(
        &self,
        row: DbWalletTransactionActMod,
    ) -> Result<i32, Error> {
        Ok(e::WalletTransaction::insert(row)
            .exec(&self.connection)?
            .last_insert_id)
    }

    /// Replace the backup record, or remove it with `None`.
    pub(crate) fn replace_backup_info(&self, b: Option<DbBackupInfo>) -> Result<(), Error> {
        let txn = self.begin()?;
        e::BackupInfo::delete_many().exec(&self.connection)?;
        if let Some(b) = b {
            self.set_backup_info(DbBackupInfoActMod::from(b).reset_all())?;
        }
        txn.commit()
    }

    /// Watch a witness receive script. Do nothing if it is already watched.
    pub(crate) fn set_pending_witness_script(
        &self,
        p: DbPendingWitnessScriptActMod,
    ) -> Result<(), Error> {
        e::PendingWitnessScript::insert(p)
            .on_conflict_do_nothing_on([pending_witness_script::Column::Script])
            .exec_without_returning(&self.connection)?;
        Ok(())
    }

    pub(crate) fn set_txo(&self, mut t: DbTxoActMod) -> Result<i32, Error> {
        let Some(existing) = self.get_txo(&Outpoint {
            txid: t.txid.clone().unwrap(),
            vout: t.vout.clone().unwrap(),
        })?
        else {
            return Ok(e::Txo::insert(t).exec(&self.connection)?.last_insert_id);
        };
        let idx = existing.idx;
        let mut txo: DbTxoActMod = existing.into();
        if t.exists.take() == Some(true) {
            txo.exists = ActiveValue::Set(true);
        }
        if let Some(amount) = t.btc_amount.take().filter(|a| a != "0") {
            txo.btc_amount = ActiveValue::Set(amount);
        }
        self.update_txo(txo)?;
        Ok(idx)
    }

    /// Reserve the TXOs. A TXO can have one reservation only: on a reserved one, write nothing.
    pub(crate) fn set_reserved_txos(
        &self,
        outpoints: Vec<Outpoint>,
        reserved_for_vanilla: Option<i32>,
        reserved_for_colored: Option<i32>,
    ) -> Result<(), Error> {
        let txn = self.begin()?;
        for Outpoint { txid, vout } in outpoints {
            e::ReservedTxo::insert(reserved_txo::ActiveModel {
                txid: ActiveValue::Set(txid),
                vout: ActiveValue::Set(vout),
                reserved_for_vanilla: ActiveValue::Set(reserved_for_vanilla),
                reserved_for_colored: ActiveValue::Set(reserved_for_colored),
                ..Default::default()
            })
            .exec(&self.connection)?;
        }
        txn.commit()
    }

    pub(crate) fn update_transfer(&self, row: &mut DbTransferActMod) -> Result<DbTransfer, Error> {
        Ok(row.clone().update(&self.connection)?)
    }

    pub(crate) fn update_asset(&self, row: &mut DbAssetActMod) -> Result<DbAsset, Error> {
        Ok(row.clone().update(&self.connection)?)
    }

    pub(crate) fn update_asset_transfer(
        &self,
        row: &mut DbAssetTransferActMod,
    ) -> Result<DbAssetTransfer, Error> {
        Ok(row.clone().update(&self.connection)?)
    }

    pub(crate) fn update_backup_info(
        &self,
        row: &mut DbBackupInfoActMod,
    ) -> Result<DbBackupInfo, Error> {
        Ok(row.clone().update(&self.connection)?)
    }

    pub(crate) fn update_batch_transfer(
        &self,
        row: &mut DbBatchTransferActMod,
    ) -> Result<DbBatchTransfer, Error> {
        row.updated_at = ActiveValue::Set(now().unix_timestamp());
        Ok(row.clone().update(&self.connection)?)
    }

    pub(crate) fn update_transfer_transport_endpoint(
        &self,
        row: &mut DbTransferTransportEndpointActMod,
    ) -> Result<DbTransferTransportEndpoint, Error> {
        Ok(row.clone().update(&self.connection)?)
    }

    pub(crate) fn update_txo(&self, t: DbTxoActMod) -> Result<(), Error> {
        t.update(&self.connection)?;
        Ok(())
    }

    /// Delete the batch transfer with its asset transfers, transfers and transfer endpoints.
    pub(crate) fn del_batch_transfer(&self, batch_transfer: &DbBatchTransfer) -> Result<(), Error> {
        e::BatchTransfer::delete_by_id(batch_transfer.idx).exec(&self.connection)?;
        Ok(())
    }

    /// The incoming colorings (receives, changes, issuances) of a TXO, for one asset or all if
    /// `None`. Failed transfers and the asset transfer `exclude_asset_transfer_idx` do not count.
    pub(crate) fn txo_incoming_colorings(
        &self,
        txo_idx: i32,
        asset_id: Option<&str>,
        exclude_asset_transfer_idx: i32,
    ) -> Result<Vec<DbColoring>, Error> {
        let mut query = e::Coloring::find()
            .join(
                sea_orm::JoinType::InnerJoin,
                sea_orm::RelationTrait::def(&coloring::Relation::AssetTransfer),
            )
            .join(
                sea_orm::JoinType::InnerJoin,
                sea_orm::RelationTrait::def(&asset_transfer::Relation::BatchTransfer),
            )
            .filter(coloring::Column::TxoIdx.eq(txo_idx))
            .filter(coloring::Column::AssetTransferIdx.ne(exclude_asset_transfer_idx))
            .filter(coloring::Column::Type.is_in(ColoringType::INCOMING))
            .filter(batch_transfer::Column::Status.ne(TransferStatus::Failed))
            .order_by_asc(coloring::Column::Idx);
        if let Some(id) = asset_id {
            query = query.filter(asset_transfer::Column::AssetId.eq(id));
        }
        Ok(query.all(&self.connection)?)
    }

    /// The number of unpaid blind invoices on the UTXO at `outpoint`, other than the one of the
    /// transfer with index `exclude_transfer_idx` (see `unpaid_invoices`).
    pub(crate) fn count_utxo_unpaid_invoices(
        &self,
        outpoint: &Outpoint,
        exclude_transfer_idx: i32,
    ) -> Result<usize, Error> {
        let data = self.get_db_data(false)?;
        Ok(unpaid_invoices(
            &data.transfers,
            &data.asset_transfers,
            &data.batch_transfers,
            &data.colorings,
        )
        .into_iter()
        .filter(|(t, utxo)| t.idx != exclude_transfer_idx && *utxo == outpoint)
        .count())
    }

    fn unpaid_mint_right_invoices(&self, asset_id: &str) -> Result<Vec<(i32, Outpoint)>, Error> {
        let data = self.get_db_data(false)?;
        Ok(unpaid_invoices(
            &data.transfers,
            &data.asset_transfers,
            &data.batch_transfers,
            &data.colorings,
        )
        .into_iter()
        .filter(|(t, _)| {
            t.requested_assignment == Some(Assignment::MintRight)
                && data.asset_transfers.iter().any(|at| {
                    at.idx == t.asset_transfer_idx && at.asset_id.as_deref() == Some(asset_id)
                })
        })
        .map(|(t, utxo)| (t.idx, utxo.clone()))
        .collect())
    }

    /// The UTXOs of the unpaid invoices that request a mint right of asset `asset_id`.
    pub(crate) fn get_mint_right_invoice_utxos(
        &self,
        asset_id: &str,
    ) -> Result<HashSet<Outpoint>, Error> {
        Ok(self
            .unpaid_mint_right_invoices(asset_id)?
            .into_iter()
            .map(|(_, utxo)| utxo)
            .collect())
    }

    pub(crate) fn count_utxo_unpaid_mint_right_invoices(
        &self,
        outpoint: &Outpoint,
        asset_id: &str,
        exclude_transfer_idx: i32,
    ) -> Result<usize, Error> {
        Ok(self
            .unpaid_mint_right_invoices(asset_id)?
            .into_iter()
            .filter(|(idx, utxo)| *idx != exclude_transfer_idx && utxo == outpoint)
            .count())
    }

    pub(crate) fn del_coloring(&self, asset_transfer_idx: i32) -> Result<(), Error> {
        e::Coloring::delete_many()
            .filter(coloring::Column::AssetTransferIdx.eq(asset_transfer_idx))
            .exec(&self.connection)?;
        Ok(())
    }

    pub(crate) fn del_pending_witness_script(&self, script: String) -> Result<(), Error> {
        e::PendingWitnessScript::delete_many()
            .filter(pending_witness_script::Column::Script.eq(script))
            .exec(&self.connection)?;
        Ok(())
    }

    pub(crate) fn del_wallet_transaction(&self, idx: i32) -> Result<(), Error> {
        e::WalletTransaction::delete_by_id(idx).exec(&self.connection)?;
        Ok(())
    }

    pub(crate) fn del_reserved_txos_for_wallet_transaction(
        &self,
        wallet_transaction_idx: i32,
    ) -> Result<(), Error> {
        e::ReservedTxo::delete_many()
            .filter(reserved_txo::Column::ReservedForVanilla.eq(wallet_transaction_idx))
            .exec(&self.connection)?;
        Ok(())
    }

    pub(crate) fn del_colored_reserved_txos_by_outpoints(
        &self,
        outpoints: &[Outpoint],
    ) -> Result<(), Error> {
        let txn = self.begin()?;
        // SQLite limits the depth of a condition
        for chunk in outpoints.chunks(OUTPOINT_CHUNK) {
            let any = chunk.iter().fold(Condition::any(), |any, o| {
                any.add(
                    reserved_txo::Column::Txid
                        .eq(&o.txid)
                        .and(reserved_txo::Column::Vout.eq(o.vout)),
                )
            });
            e::ReservedTxo::delete_many()
                .filter(reserved_txo::Column::ReservedForColored.is_not_null())
                .filter(any)
                .exec(&self.connection)?;
        }
        txn.commit()
    }

    pub(crate) fn del_reserved_txos_for_batch_transfer(
        &self,
        batch_transfer_idx: i32,
    ) -> Result<(), Error> {
        e::ReservedTxo::delete_many()
            .filter(reserved_txo::Column::ReservedForColored.eq(batch_transfer_idx))
            .exec(&self.connection)?;
        Ok(())
    }

    /// Delete the TXO with its colorings.
    pub(crate) fn del_txo(&self, idx: i32) -> Result<(), Error> {
        let txn = self.begin()?;
        e::Coloring::delete_many()
            .filter(coloring::Column::TxoIdx.eq(idx))
            .exec(&self.connection)?;
        e::Txo::delete_by_id(idx).exec(&self.connection)?;
        txn.commit()
    }

    pub(crate) fn get_asset(&self, asset_id: String) -> Result<Option<DbAsset>, Error> {
        Ok(e::Asset::find()
            .filter(asset::Column::Id.eq(asset_id))
            .one(&self.connection)?)
    }

    pub(crate) fn get_backup_info(&self) -> Result<Option<DbBackupInfo>, Error> {
        Ok(e::BackupInfo::find().one(&self.connection)?)
    }

    pub(crate) fn get_media(&self, media_idx: i32) -> Result<Option<DbMedia>, Error> {
        Ok(e::Media::find_by_id(media_idx).one(&self.connection)?)
    }

    pub(crate) fn get_media_by_digest(&self, digest: String) -> Result<Option<DbMedia>, Error> {
        Ok(e::Media::find()
            .filter(media::Column::Digest.eq(digest))
            .one(&self.connection)?)
    }

    pub(crate) fn get_transport_endpoint(
        &self,
        endpoint: String,
    ) -> Result<Option<DbTransportEndpoint>, Error> {
        Ok(e::TransportEndpoint::find()
            .filter(transport_endpoint::Column::Endpoint.eq(endpoint))
            .one(&self.connection)?)
    }

    pub(crate) fn get_txo(&self, outpoint: &Outpoint) -> Result<Option<DbTxo>, Error> {
        Ok(e::Txo::find()
            .filter(txo::Column::Txid.eq(&outpoint.txid))
            .filter(txo::Column::Vout.eq(outpoint.vout))
            .one(&self.connection)?)
    }

    pub(crate) fn get_transfer(&self, idx: i32) -> Result<Option<DbTransfer>, Error> {
        Ok(e::Transfer::find_by_id(idx).one(&self.connection)?)
    }

    pub(crate) fn iter_assets(&self) -> Result<Vec<DbAsset>, Error> {
        Ok(e::Asset::find()
            .order_by_asc(asset::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_asset_transfers(&self) -> Result<Vec<DbAssetTransfer>, Error> {
        Ok(e::AssetTransfer::find()
            .order_by_asc(asset_transfer::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_batch_transfers(&self) -> Result<Vec<DbBatchTransfer>, Error> {
        Ok(e::BatchTransfer::find()
            .order_by_asc(batch_transfer::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_colorings(&self) -> Result<Vec<DbColoring>, Error> {
        Ok(e::Coloring::find()
            .order_by_asc(coloring::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_media(&self) -> Result<Vec<DbMedia>, Error> {
        Ok(e::Media::find()
            .order_by_asc(media::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_tokens(&self) -> Result<Vec<DbToken>, Error> {
        Ok(e::Token::find()
            .order_by_asc(token::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_token_medias(&self) -> Result<Vec<DbTokenMedia>, Error> {
        Ok(e::TokenMedia::find()
            .order_by_asc(token_media::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_pending_witness_scripts(
        &self,
    ) -> Result<Vec<DbPendingWitnessScript>, Error> {
        Ok(e::PendingWitnessScript::find()
            .order_by_asc(pending_witness_script::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_transfers(&self) -> Result<Vec<DbTransfer>, Error> {
        fault_point("iter_transfers").map_err(|_| InternalError::Unexpected)?;
        Ok(e::Transfer::find()
            .order_by_asc(transfer::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_invoices(&self) -> Result<Vec<DbInvoice>, Error> {
        Ok(e::Invoice::find()
            .order_by_asc(invoice::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_txos(&self) -> Result<Vec<DbTxo>, Error> {
        Ok(e::Txo::find()
            .order_by_asc(txo::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_wallet_transactions(&self) -> Result<Vec<DbWalletTransaction>, Error> {
        Ok(e::WalletTransaction::find()
            .order_by_asc(wallet_transaction::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_reserved_txos(&self) -> Result<Vec<DbReservedTxo>, Error> {
        Ok(e::ReservedTxo::find()
            .order_by_asc(reserved_txo::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn iter_pending_witness_txos(&self) -> Result<Vec<DbTxo>, Error> {
        Ok(e::Txo::find()
            .filter(txo::Column::PendingWitness.eq(true))
            .order_by_asc(txo::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn get_wallet_transaction_by_txid(
        &self,
        txid: &str,
    ) -> Result<Option<DbWalletTransaction>, Error> {
        Ok(e::WalletTransaction::find()
            .filter(wallet_transaction::Column::Txid.eq(txid))
            .order_by_asc(wallet_transaction::Column::Idx)
            .one(&self.connection)?)
    }

    /// The first wallet transaction with the TXID, and the TXOs it reserves.
    pub(crate) fn get_wallet_transaction_with_reserved_txos_by_txid(
        &self,
        txid: &str,
    ) -> Result<Option<(DbWalletTransaction, Vec<DbReservedTxo>)>, Error> {
        let Some(wt) = self.get_wallet_transaction_by_txid(txid)? else {
            return Ok(None);
        };
        let rows = e::ReservedTxo::find()
            .filter(reserved_txo::Column::ReservedForVanilla.eq(wt.idx))
            .order_by_asc(reserved_txo::Column::Idx)
            .all(&self.connection)?;
        Ok(Some((wt, rows)))
    }

    pub(crate) fn get_transfer_transport_endpoints_data(
        &self,
        transfer_idx: i32,
    ) -> Result<Vec<(DbTransferTransportEndpoint, DbTransportEndpoint)>, Error> {
        e::TransferTransportEndpoint::find()
            .filter(transfer_transport_endpoint::Column::TransferIdx.eq(transfer_idx))
            .find_also_related(e::TransportEndpoint)
            .order_by_asc(transfer_transport_endpoint::Column::Idx)
            .all(&self.connection)?
            .into_iter()
            .map(|(tte, te)| Ok((tte, te.ok_or(InternalError::Unexpected)?)))
            .collect()
    }

    pub(crate) fn get_db_data(&self, empty_transfers: bool) -> Result<DbData, Error> {
        let batch_transfers = self.iter_batch_transfers()?;
        let asset_transfers = self.iter_asset_transfers()?;
        let colorings = self.iter_colorings()?;
        let transfers = if empty_transfers {
            vec![]
        } else {
            self.iter_transfers()?
        };
        let txos = self.iter_txos()?;
        Ok(DbData {
            batch_transfers,
            asset_transfers,
            transfers,
            colorings,
            txos,
        })
    }

    pub(crate) fn get_unspent_txos(&self, txos: Vec<DbTxo>) -> Result<Vec<DbTxo>, Error> {
        let txos = if txos.is_empty() {
            self.iter_txos()?
        } else {
            txos
        };
        Ok(txos.into_iter().filter(|t| !t.spent).collect())
    }

    pub(crate) fn get_asset_balance(
        &self,
        asset_id: String,
        transfers: Option<Vec<DbTransfer>>,
        asset_transfers: Option<Vec<DbAssetTransfer>>,
        batch_transfers: Option<Vec<DbBatchTransfer>>,
        colorings: Option<Vec<DbColoring>>,
        txos: Option<Vec<DbTxo>>,
    ) -> Result<Balance, Error> {
        let batch_transfers = batch_transfers.map_or_else(|| self.iter_batch_transfers(), Ok)?;
        let asset_transfers = asset_transfers.map_or_else(|| self.iter_asset_transfers(), Ok)?;
        let transfers = transfers.map_or_else(|| self.iter_transfers(), Ok)?;
        let colorings = colorings.map_or_else(|| self.iter_colorings(), Ok)?;
        let txos = txos.map_or_else(|| self.iter_txos(), Ok)?;

        let txos_allocations = self.get_rgb_allocations(
            txos,
            Some(colorings),
            Some(batch_transfers),
            Some(asset_transfers),
            Some(transfers),
        )?;

        let mut allocations: Vec<LocalRgbAllocation> = vec![];
        txos_allocations
            .iter()
            .for_each(|u| allocations.extend(u.rgb_allocations.clone()));
        let ass_allocations: Vec<LocalRgbAllocation> = allocations
            .into_iter()
            .filter(|a| a.asset_id == Some(asset_id.clone()))
            .collect();

        // Pending transfers can double-spend each other, and an asset with no fixed supply can
        // hold more than u64::MAX in total. So the sums use u128 and the balances cap at u64::MAX.
        let settled: u128 = ass_allocations
            .iter()
            .filter(|a| a.settled())
            .map(|a| u128::from(a.assignment.main_amount()))
            .sum();

        let ass_pending_incoming: u128 = ass_allocations
            .iter()
            .filter(|a| !a.txo_spent && a.incoming && a.status.pending())
            .map(|a| u128::from(a.assignment.main_amount()))
            .sum();
        let ass_pending_outgoing: u128 = ass_allocations
            .iter()
            .filter(|a| !a.incoming && a.status.pending())
            .map(|a| u128::from(a.assignment.main_amount()))
            .sum();

        let future = (settled + ass_pending_incoming)
            .checked_sub(ass_pending_outgoing)
            .expect("pending outgoing cannot exceed available balance");

        let unspendable: u128 = txos_allocations
            .iter()
            .filter(|u| {
                let unspent_with_pending = !u.utxo.spent
                    && (u.rgb_allocations.iter().any(|a| {
                        (!a.incoming && !a.status.failed()) || (a.incoming && a.status.pending())
                    }) || u.pending_blinded > 0);
                let spent_waiting = u.utxo.spent
                    && u.rgb_allocations
                        .iter()
                        .any(|a| !a.incoming && a.status.waiting_confirmations());
                unspent_with_pending || spent_waiting
            })
            .flat_map(|u| {
                u.rgb_allocations
                    .iter()
                    .filter(|a| a.asset_id == Some(asset_id.clone()) && a.settled())
                    .map(|a| u128::from(a.assignment.main_amount()))
            })
            .sum();

        let spendable = settled
            .checked_sub(unspendable)
            .expect("unspendable allocations are a subset of settled ones");

        let capped = |amount: u128| u64::try_from(amount).unwrap_or(u64::MAX);
        Ok(Balance {
            settled: capped(settled),
            future: capped(future),
            spendable: capped(spendable),
        })
    }

    pub(crate) fn get_asset_ids(&self) -> Result<Vec<String>, Error> {
        Ok(e::Asset::find()
            .select_only()
            .column(asset::Column::Id)
            .order_by_asc(asset::Column::Idx)
            .into_tuple()
            .all(&self.connection)?)
    }

    pub(crate) fn check_asset_exists(&self, asset_id: String) -> Result<DbAsset, Error> {
        match self.get_asset(asset_id.clone())? {
            Some(a) => Ok(a),
            None => Err(Error::AssetNotFound { asset_id }),
        }
    }

    pub(crate) fn get_batch_transfer_or_fail(
        &self,
        idx: i32,
        batch_transfers: &[DbBatchTransfer],
    ) -> Result<DbBatchTransfer, Error> {
        batch_transfers
            .iter()
            .find(|t| t.idx == idx)
            .cloned()
            .ok_or(Error::BatchTransferNotFound { idx })
    }

    /// The transfers of a batch transfer for an asset.
    pub(crate) fn get_transfers_for_asset(
        &self,
        batch_transfer_idx: i32,
        asset_id: &str,
    ) -> Result<Vec<DbTransfer>, Error> {
        let Some(asset_transfer) = e::AssetTransfer::find()
            .filter(asset_transfer::Column::BatchTransferIdx.eq(batch_transfer_idx))
            .filter(asset_transfer::Column::UserDriven.eq(true))
            .filter(asset_transfer::Column::AssetId.eq(asset_id))
            .order_by_asc(asset_transfer::Column::Idx)
            .one(&self.connection)?
        else {
            return Ok(vec![]);
        };
        Ok(e::Transfer::find()
            .filter(transfer::Column::AssetTransferIdx.eq(asset_transfer.idx))
            .order_by_asc(transfer::Column::Idx)
            .all(&self.connection)?)
    }

    pub(crate) fn get_incoming_transfer(
        &self,
        batch_transfer_data: &DbBatchTransferData,
    ) -> Result<(DbAssetTransfer, DbTransfer), Error> {
        let ad = batch_transfer_data
            .asset_transfers_data
            .first()
            .ok_or(Error::Internal {
                details: "batch transfer has no asset transfers".to_string(),
            })?;
        let transfer = ad.transfers.first().ok_or(Error::Internal {
            details: "asset transfer has no transfers".to_string(),
        })?;
        Ok((ad.asset_transfer.clone(), transfer.clone()))
    }

    fn _get_utxo_allocations(
        &self,
        utxo: &DbTxo,
        colorings: &[DbColoring],
        asset_transfers: &[DbAssetTransfer],
        batch_transfers: &[DbBatchTransfer],
    ) -> Result<Vec<LocalRgbAllocation>, Error> {
        let utxo_colorings: Vec<&DbColoring> =
            colorings.iter().filter(|c| c.txo_idx == utxo.idx).collect();

        let mut allocations = Vec::new();
        for c in utxo_colorings {
            let asset_transfer = asset_transfers
                .iter()
                .find(|t| t.idx == c.asset_transfer_idx)
                .expect("coloring should be connected to an asset transfer");
            let batch_transfer = batch_transfers
                .iter()
                .find(|t| asset_transfer.batch_transfer_idx == t.idx)
                .expect("asset transfer should be connected to a batch transfer");

            allocations.push(LocalRgbAllocation {
                asset_id: asset_transfer.asset_id.clone(),
                assignment: c.assignment.clone(),
                status: batch_transfer.status,
                incoming: c.incoming(),
                txo_spent: utxo.spent,
            });
        }
        Ok(allocations)
    }

    pub(crate) fn get_rgb_allocations(
        &self,
        utxos: Vec<DbTxo>,
        colorings: Option<Vec<DbColoring>>,
        batch_transfers: Option<Vec<DbBatchTransfer>>,
        asset_transfers: Option<Vec<DbAssetTransfer>>,
        transfers: Option<Vec<DbTransfer>>,
    ) -> Result<Vec<LocalUnspent>, Error> {
        let batch_transfers = batch_transfers.map_or_else(|| self.iter_batch_transfers(), Ok)?;
        let asset_transfers = asset_transfers.map_or_else(|| self.iter_asset_transfers(), Ok)?;
        let colorings = colorings.map_or_else(|| self.iter_colorings(), Ok)?;
        let transfers = transfers.map_or_else(|| self.iter_transfers(), Ok)?;

        let mut pending_blinded_utxos =
            unpaid_invoices(&transfers, &asset_transfers, &batch_transfers, &colorings)
                .into_iter()
                .fold(HashMap::new(), |mut acc, (_, utxo)| {
                    *acc.entry(utxo).or_insert(0) += 1;
                    acc
                });
        // A live blind invoice can still receive transfers on its UTXO.
        // Keep the UTXO, with room for those transfers.
        let now = now().unix_timestamp();
        for invoice in self.iter_invoices()?.iter().filter(|i| i.live(now)) {
            let Some(Some(RecipientTypeFull::Blind { unblinded_utxo })) = transfers
                .iter()
                .find(|t| t.invoice_idx == Some(invoice.idx))
                .map(|t| &t.recipient_type)
            else {
                continue;
            };
            let mut received = 0;
            for t in transfers
                .iter()
                .filter(|t| t.invoice_idx == Some(invoice.idx))
            {
                if !t
                    .related_transfers(&asset_transfers, &batch_transfers)?
                    .1
                    .failed()
                {
                    received += 1;
                }
            }
            *pending_blinded_utxos.entry(unblinded_utxo).or_insert(0) +=
                invoice.quota.saturating_sub(received);
        }

        utxos
            .iter()
            .map(|t| {
                Ok(LocalUnspent {
                    utxo: t.clone(),
                    rgb_allocations: self._get_utxo_allocations(
                        t,
                        &colorings,
                        &asset_transfers,
                        &batch_transfers,
                    )?,
                    pending_blinded: *pending_blinded_utxos.get(&t.outpoint()).unwrap_or(&0),
                })
            })
            .collect()
    }

    /// Every row of the wallet and RGB tables.
    #[cfg(test)]
    pub(crate) fn dump(&self) -> BTreeMap<String, Vec<String>> {
        let raw = self.raw.borrow();
        let rows = |table: &str| -> Vec<String> {
            let mut stmt = raw.prepare(&format!("SELECT * FROM {table}")).unwrap();
            let columns = stmt.column_count();
            stmt.query_map([], |r| {
                Ok((0..columns)
                    .map(|i| format!("{:?}", r.get_ref(i).unwrap()))
                    .collect::<Vec<_>>()
                    .join("|"))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
        };
        raw.prepare(
            "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%' \
             AND name NOT LIKE 'bdk_%' AND name != 'seaql_migrations'",
        )
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|table| table.map(|t| (t.clone(), rows(&t))).unwrap())
        .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::no_wallet::RgbEvmContractInfo;

    /// The rows of a query, with the columns joined by `|`.
    fn rows(db: &RgbLibDatabase, query: &str) -> Vec<String> {
        let raw = db.raw.borrow();
        let mut stmt = raw.prepare(query).unwrap();
        let columns = stmt.column_count();
        stmt.query_map([], |r| {
            (0..columns)
                .map(|i| Ok(r.get::<_, Option<String>>(i)?.unwrap_or_default()))
                .collect::<Result<Vec<_>, _>>()
        })
        .unwrap()
        .map(|r| r.unwrap().join("|"))
        .collect()
    }

    fn bdk_block(height: u32, present: bool) -> ChangeSet {
        let mut changeset = ChangeSet::default();
        let hash = BlockHash::from_byte_array([height as u8; 32]);
        let blocks = &mut changeset.local_chain.blocks;
        blocks.insert(height, present.then_some(hash));
        changeset
    }

    // the fixture comes from a wallet of native rgb-lib 96f4295e
    #[test]
    fn schema_equals_native() {
        let native = include_str!("../../tests/fixtures/storage/schema-96f4295e.txt");
        let db = make_db();
        let mut found = rows(
            &db,
            "SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY type, name",
        );
        found.extend(rows(
            &db,
            "SELECT 'version', version FROM seaql_migrations ORDER BY version",
        ));
        assert_eq!(found.join("\n"), native.trim_end());
    }

    #[test]
    fn migrator_refuses_unknown_version() {
        let db = make_db();
        db.connection
            .execute_unprepared("INSERT INTO seaql_migrations VALUES ('m3', 0)")
            .unwrap();
        let err = RgbLibDatabase::from_image(&db.image().unwrap()).err();
        assert!(
            matches!(&err, Some(Error::Database { details }) if details.contains("m3")),
            "{err:?}"
        );
    }

    #[test]
    fn transaction_rolls_back_on_drop() {
        let db = make_db();
        let batch = || {
            db.set_batch_transfer(make_batch_transfer_mod(TransferStatus::Settled))
                .unwrap()
        };
        let outer = db.begin().unwrap();
        let kept = batch();
        let inner = db.begin().unwrap();
        batch();
        // no copy of the database holds the rows of an open transaction
        assert!(matches!(db.image(), Err(Error::Internal { .. })));
        drop(inner);
        let batches = db.iter_batch_transfers().unwrap();
        assert_eq!(batches.iter().map(|b| b.idx).collect::<Vec<_>>(), [kept]);
        drop(outer);
        assert!(db.iter_batch_transfers().unwrap().is_empty());
        db.image().unwrap();
    }

    #[test]
    fn restore_keeps_bdk() {
        let db = Arc::new(make_db());
        db.update_bdk_changeset(&bdk_block(1, true)).unwrap();
        db.update_bdk_changeset(&bdk_block(2, true)).unwrap();
        let (image, saved) = (db.image().unwrap(), db.dump());

        add_asset_transfer(&db);
        AssetSchema::Nia
            .import_schema_definition(&mut RgbRuntime::new(db.clone()))
            .unwrap();
        db.update_bdk_changeset(&bdk_block(2, false)).unwrap();
        db.update_bdk_changeset(&bdk_block(3, true)).unwrap();
        let after = db.get_bdk_changeset().unwrap();
        assert!(!after.local_chain.blocks.contains_key(&2));
        assert_ne!(db.dump(), saved);

        assert!(db.restore(&image).unwrap());
        assert_eq!(db.get_bdk_changeset().unwrap(), after);
        assert_eq!(db.dump(), saved);
        db.image().unwrap();
    }

    #[test]
    fn failed_restore_changes_nothing_and_blocks_images() {
        for case in ["live copy refused", "short image", "invalid BDK row"] {
            let db = make_db();
            let mut image = db.image().unwrap();
            match case {
                "short image" => image.truncate(100),
                "invalid BDK row" => {
                    let bad = RgbLibDatabase::from_image(&image).unwrap();
                    bad.connection
                        .execute_unprepared(
                            "INSERT INTO bdk_block (block_height, block_hash) VALUES (1, 'x')",
                        )
                        .unwrap();
                    image = bad.image().unwrap();
                }
                _ => {}
            }
            add_asset_transfer(&db);
            db.update_bdk_changeset(&bdk_block(3, true)).unwrap();
            let (rows, bdk) = (db.dump(), db.get_bdk_changeset().unwrap());
            let refuse_copy = case == "live copy refused";
            if refuse_copy {
                db.connection.execute_unprepared("BEGIN IMMEDIATE").unwrap();
            }
            assert!(db.restore(&image).is_err(), "{case}");
            if refuse_copy {
                db.connection.execute_unprepared("COMMIT").unwrap();
            }
            assert_eq!(db.dump(), rows, "{case}");
            assert_eq!(db.get_bdk_changeset().unwrap(), bdk, "{case}");
            assert!(matches!(db.image(), Err(Error::Database { .. })), "{case}");
        }
    }

    // the columns keep the encoding of rgb-lib with the `camel_case` feature too
    #[test]
    fn js_shape_is_not_in_json_columns() {
        let evm = || RgbEvmContractInfo {
            chain_id: 31337,
            address: "0xab".to_string(),
        };
        let db = make_db();
        let bridge = Some(RgbBridgeLocationInfo::Evm(evm()));
        let rejects = [
            RgbRejectListInfo::Evm(evm()),
            RgbRejectListInfo::Url("https://a".to_string()),
        ];
        for (id, reject) in ["a", "b"].into_iter().zip(rejects) {
            db.set_asset(DbAssetActMod {
                bridge_location: ActiveValue::Set(bridge.clone()),
                reject_list: ActiveValue::Set(Some(reject.clone())),
                ..make_asset_mod(id)
            })
            .unwrap();
            let asset = db.get_asset(id.to_string()).unwrap().unwrap();
            assert_eq!(asset.bridge_location, bridge);
            assert_eq!(asset.reject_list, Some(reject));
        }
        let evm = r#"{"Evm":{"chain_id":31337,"address":"0xab"}}"#;
        assert_eq!(
            rows(&db, "SELECT bridge_location, reject_list FROM asset"),
            [
                format!("{evm}|{evm}"),
                format!(r#"{evm}|{{"Url":"https://a"}}"#)
            ]
        );
    }

    #[test]
    fn db_enums_have_no_default() {
        struct Probe<T>(std::marker::PhantomData<T>);
        trait NoDefault {
            fn has_default(&self) -> bool {
                false
            }
        }
        impl<T> NoDefault for Probe<T> {}
        impl<T: Default> Probe<T> {
            fn has_default(&self) -> bool {
                true
            }
        }
        macro_rules! no_default {
            ($($t:ty),*) => {$(
                assert!(!Probe::<$t>(std::marker::PhantomData).has_default());
            )*};
        }
        no_default!(
            AssetSchema,
            TransferStatus,
            ColoringType,
            TransportType,
            WalletTransactionType,
            Assignment
        );
        assert!(Probe::<u32>(std::marker::PhantomData).has_default());
    }

    #[test]
    fn invoice_table_round_trip() {
        let db = RgbLibDatabase::new().unwrap();
        let invoice = |deadline| DbInvoiceActMod {
            quota: ActiveValue::Set(2),
            deadline: ActiveValue::Set(deadline),
            ..Default::default()
        };
        assert_eq!(db.set_invoice(invoice(10)).unwrap(), 1);
        assert_eq!(db.set_invoice(invoice(20)).unwrap(), 2);
        let first = db.iter_invoices().unwrap()[0].clone();
        assert!(first.live(9));
        assert!(!first.live(10));
        let idx = db
            .set_transfer(DbTransferActMod {
                invoice_idx: ActiveValue::Set(Some(1)),
                ..make_transfer_mod(add_asset_transfer(&db))
            })
            .unwrap();
        let linked = db.get_transfer(idx).unwrap().unwrap();
        assert_eq!(linked.invoice_idx, Some(1));
        assert_eq!(db.get_transfer(999).unwrap(), None);

        let restored = RgbLibDatabase::from_image(&db.image().unwrap()).unwrap();
        assert_eq!(
            restored.iter_invoices().unwrap(),
            db.iter_invoices().unwrap()
        );
        assert_eq!(restored.get_transfer(idx).unwrap(), Some(linked));
        assert_eq!(restored.set_invoice(invoice(30)).unwrap(), 3);
    }

    fn make_db() -> RgbLibDatabase {
        RgbLibDatabase::new().unwrap()
    }

    fn db_with_assets<const N: usize>(ids: [&str; N]) -> RgbLibDatabase {
        let db = make_db();
        for id in ids {
            db.set_asset(make_asset_mod(id)).unwrap();
        }
        db
    }

    /// Add a settled batch transfer with one asset transfer.
    fn add_asset_transfer(db: &RgbLibDatabase) -> i32 {
        let bt = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::Settled))
            .unwrap();
        db.set_asset_transfer(make_asset_transfer_mod(bt, None))
            .unwrap()
    }

    fn make_asset_mod(id: &str) -> DbAssetActMod {
        DbAssetActMod {
            id: ActiveValue::Set(id.to_string()),
            schema: ActiveValue::Set(AssetSchema::Nia),
            added_at: ActiveValue::Set(1000),
            name: ActiveValue::Set("Test Asset".to_string()),
            precision: ActiveValue::Set(8),
            initial_supply: ActiveValue::Set("1000".to_string()),
            timestamp: ActiveValue::Set(1000),
            ..Default::default()
        }
    }

    fn make_batch_transfer_mod(status: TransferStatus) -> DbBatchTransferActMod {
        DbBatchTransferActMod {
            status: ActiveValue::Set(status),
            created_at: ActiveValue::Set(1000),
            updated_at: ActiveValue::Set(1000),
            min_confirmations: ActiveValue::Set(1),
            incoming: ActiveValue::Set(true),
            ..Default::default()
        }
    }

    fn make_txo_mod(txid: &str, vout: u32, amount: &str) -> DbTxoActMod {
        DbTxoActMod {
            txid: ActiveValue::Set(txid.to_string()),
            vout: ActiveValue::Set(vout),
            btc_amount: ActiveValue::Set(amount.to_string()),
            spent: ActiveValue::Set(false),
            exists: ActiveValue::Set(true),
            pending_witness: ActiveValue::Set(false),
            ..Default::default()
        }
    }

    fn make_asset_transfer_mod(batch_idx: i32, asset_id: Option<&str>) -> DbAssetTransferActMod {
        DbAssetTransferActMod {
            user_driven: ActiveValue::Set(true),
            batch_transfer_idx: ActiveValue::Set(batch_idx),
            asset_id: ActiveValue::Set(asset_id.map(|s| s.to_string())),
            ..Default::default()
        }
    }

    fn make_transfer_mod(asset_transfer_idx: i32) -> DbTransferActMod {
        DbTransferActMod {
            asset_transfer_idx: ActiveValue::Set(asset_transfer_idx),
            ..Default::default()
        }
    }

    fn make_coloring_mod(
        txo_idx: i32,
        asset_transfer_idx: i32,
        coloring_type: ColoringType,
        amount: u64,
    ) -> DbColoringActMod {
        DbColoringActMod {
            txo_idx: ActiveValue::Set(txo_idx),
            asset_transfer_idx: ActiveValue::Set(asset_transfer_idx),
            r#type: ActiveValue::Set(coloring_type),
            assignment: ActiveValue::Set(Assignment::Fungible(amount)),
            ..Default::default()
        }
    }

    // ── Asset ──────────────────────────────────────────────────────

    #[test]
    fn test_asset_set_and_get() {
        let db = make_db();
        let idx = db.set_asset(make_asset_mod("asset1")).unwrap();
        assert_eq!(idx, 1);

        let asset = db.get_asset("asset1".to_string()).unwrap().unwrap();
        assert_eq!(asset.idx, 1);
        assert_eq!(asset.id, "asset1");
        assert_eq!(asset.name, "Test Asset");
        assert_eq!(asset.precision, 8);
        assert_eq!(asset.schema, AssetSchema::Nia);
    }

    #[test]
    fn test_asset_get_nonexistent() {
        let db = make_db();
        let result = db.get_asset("nope".to_string()).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_asset_update() {
        let db = make_db();
        db.set_asset(make_asset_mod("asset1")).unwrap();

        let mut upd: DbAssetActMod = db.get_asset("asset1".to_string()).unwrap().unwrap().into();
        upd.name = ActiveValue::Set("Updated".to_string());
        upd.precision = ActiveValue::Set(2);
        let updated = db.update_asset(&mut upd).unwrap();

        assert_eq!(updated.name, "Updated");
        assert_eq!(updated.precision, 2);
        // unchanged fields preserved
        assert_eq!(updated.id, "asset1");
    }

    #[test]
    fn test_asset_iter_and_ids() {
        let db = make_db();
        db.set_asset(make_asset_mod("a1")).unwrap();
        db.set_asset(make_asset_mod("a2")).unwrap();

        let assets = db.iter_assets().unwrap();
        assert_eq!(assets.len(), 2);

        let ids = db.get_asset_ids().unwrap();
        assert!(ids.contains(&"a1".to_string()));
        assert!(ids.contains(&"a2".to_string()));
    }

    #[test]
    fn test_asset_check_exists() {
        let db = make_db();
        db.set_asset(make_asset_mod("a1")).unwrap();

        let asset = db.check_asset_exists("a1".to_string()).unwrap();
        assert_eq!(asset.id, "a1");

        let err = db.check_asset_exists("missing".to_string()).unwrap_err();
        assert!(matches!(err, Error::AssetNotFound { asset_id } if asset_id == "missing"));
    }

    #[test]
    fn test_asset_autoincrement_idx() {
        let db = make_db();
        let idx1 = db.set_asset(make_asset_mod("a1")).unwrap();
        let idx2 = db.set_asset(make_asset_mod("a2")).unwrap();
        assert_eq!(idx1, 1);
        assert_eq!(idx2, 2);
    }

    // ── BatchTransfer ──────────────────────────────────────────────

    #[test]
    fn test_batch_transfer_set_and_iter() {
        let db = make_db();
        let idx = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::Settled))
            .unwrap();
        assert_eq!(idx, 1);

        let items = db.iter_batch_transfers().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].status, TransferStatus::Settled);
    }

    #[test]
    fn test_batch_transfer_update() {
        let db = make_db();
        db.set_batch_transfer(make_batch_transfer_mod(TransferStatus::WaitingCounterparty))
            .unwrap();

        let bt = &db.iter_batch_transfers().unwrap()[0];
        let mut upd: DbBatchTransferActMod = bt.clone().into();
        upd.status = ActiveValue::Set(TransferStatus::Settled);
        upd.txid = ActiveValue::Set(Some("abc123".to_string()));
        let before = now().unix_timestamp();
        let updated = db.update_batch_transfer(&mut upd).unwrap();

        assert_eq!(updated.status, TransferStatus::Settled);
        assert_eq!(updated.txid, Some("abc123".to_string()));
        assert!(updated.updated_at >= before);
    }

    #[test]
    fn test_batch_transfer_del_cascades() {
        let db = db_with_assets(["asset1", "asset2"]);

        // Create two batch transfers so PKs diverge from child PKs
        let bt1_idx = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::Settled))
            .unwrap();
        let bt2_idx = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::WaitingCounterparty))
            .unwrap();

        // Create asset transfers for each batch
        let at1_idx = db
            .set_asset_transfer(make_asset_transfer_mod(bt1_idx, Some("asset1")))
            .unwrap();
        let at2_idx = db
            .set_asset_transfer(make_asset_transfer_mod(bt2_idx, Some("asset2")))
            .unwrap();

        // Create transfers for each asset_transfer
        let t1_idx = db.set_transfer(make_transfer_mod(at1_idx)).unwrap();
        let t2_idx = db.set_transfer(make_transfer_mod(at2_idx)).unwrap();

        // Create transport endpoints for the transfers
        let te_idx = db
            .set_transport_endpoint(DbTransportEndpointActMod {
                transport_type: ActiveValue::Set(TransportType::JsonRpc),
                endpoint: ActiveValue::Set("http://proxy:3000/json-rpc".to_string()),
                ..Default::default()
            })
            .unwrap();
        db.set_transfer_transport_endpoint(DbTransferTransportEndpointActMod {
            transfer_idx: ActiveValue::Set(t1_idx),
            transport_endpoint_idx: ActiveValue::Set(te_idx),
            ..Default::default()
        })
        .unwrap();
        db.set_transfer_transport_endpoint(DbTransferTransportEndpointActMod {
            transfer_idx: ActiveValue::Set(t2_idx),
            transport_endpoint_idx: ActiveValue::Set(te_idx),
            ..Default::default()
        })
        .unwrap();

        // Delete batch_transfer 1 — should cascade to at1, t1, and t1's TTEs
        let bt1 = db
            .iter_batch_transfers()
            .unwrap()
            .into_iter()
            .find(|b| b.idx == bt1_idx)
            .unwrap();
        db.del_batch_transfer(&bt1).unwrap();

        // bt1 gone, bt2 remains
        let bts = db.iter_batch_transfers().unwrap();
        assert_eq!(bts.len(), 1);
        assert_eq!(bts[0].idx, bt2_idx);

        // at1 gone, at2 remains
        let ats = db.iter_asset_transfers().unwrap();
        assert_eq!(ats.len(), 1);
        assert_eq!(ats[0].idx, at2_idx);

        // t1 gone, t2 remains
        let ts = db.iter_transfers().unwrap();
        assert_eq!(ts.len(), 1);
        assert_eq!(ts[0].idx, t2_idx);

        // Only t2's transport endpoint remains
        let t1_ttes = db.get_transfer_transport_endpoints_data(t1_idx).unwrap();
        assert!(t1_ttes.is_empty());
        let t2_ttes = db.get_transfer_transport_endpoints_data(t2_idx).unwrap();
        assert_eq!(t2_ttes.len(), 1);
    }

    // ── Txo ────────────────────────────────────────────────────────

    #[test]
    fn test_txo_set_and_get() {
        let db = make_db();
        let idx = db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();
        assert_eq!(idx, 1);

        let outpoint = Outpoint {
            txid: "tx1".to_string(),
            vout: 0,
        };
        let txo = db.get_txo(&outpoint).unwrap().unwrap();
        assert_eq!(txo.btc_amount, "50000");
        assert!(!txo.spent);
        assert!(txo.exists);
    }

    #[test]
    fn test_txo_upsert_same_outpoint() {
        let db = make_db();
        let idx1 = db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();

        // Second insert with same txid:vout should upsert, returning same idx
        let idx2 = db
            .set_txo(DbTxoActMod {
                txid: ActiveValue::Set("tx1".to_string()),
                vout: ActiveValue::Set(0),
                btc_amount: ActiveValue::Set("60000".to_string()),
                exists: ActiveValue::Set(true),
                ..Default::default()
            })
            .unwrap();

        assert_eq!(idx1, idx2);
        let txos = db.iter_txos().unwrap();
        assert_eq!(txos.len(), 1);
        // btc_amount should be updated because it's not "0"
        assert_eq!(txos[0].btc_amount, "60000");
    }

    #[test]
    fn test_txo_upsert_zero_amount_not_updated() {
        let db = make_db();
        db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();

        // Upsert with "0" amount should NOT update btc_amount
        db.set_txo(DbTxoActMod {
            txid: ActiveValue::Set("tx1".to_string()),
            vout: ActiveValue::Set(0),
            btc_amount: ActiveValue::Set("0".to_string()),
            exists: ActiveValue::Set(true),
            ..Default::default()
        })
        .unwrap();

        let txos = db.iter_txos().unwrap();
        assert_eq!(txos[0].btc_amount, "50000");
    }

    #[test]
    fn test_txo_update() {
        let db = make_db();
        db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();

        let txo = db.iter_txos().unwrap()[0].clone();
        let mut upd: DbTxoActMod = txo.into();
        upd.spent = ActiveValue::Set(true);
        db.update_txo(upd).unwrap();

        let txos = db.iter_txos().unwrap();
        assert!(txos[0].spent);
    }

    #[test]
    fn test_txo_get_nonexistent() {
        let db = make_db();
        let outpoint = Outpoint {
            txid: "nope".to_string(),
            vout: 0,
        };
        assert!(db.get_txo(&outpoint).unwrap().is_none());
    }

    #[test]
    fn test_txo_get_unspent() {
        let db = make_db();
        db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();
        db.set_txo(make_txo_mod("tx2", 0, "30000")).unwrap();

        // Mark first as spent
        let txo = db.iter_txos().unwrap()[0].clone();
        let mut upd: DbTxoActMod = txo.into();
        upd.spent = ActiveValue::Set(true);
        db.update_txo(upd).unwrap();

        let unspent = db.get_unspent_txos(vec![]).unwrap();
        assert_eq!(unspent.len(), 1);
        assert_eq!(unspent[0].btc_amount, "30000");
    }

    #[test]
    fn test_txo_del_cascades() {
        let db = make_db();
        // Create two TXOs so PKs are 1 and 2
        let txo1_idx = db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();
        let txo2_idx = db.set_txo(make_txo_mod("tx2", 0, "30000")).unwrap();

        // Create colorings: two for txo1, one for txo2
        // Use asset_transfer_idx values that differ from txo_idx to catch wrong-field bugs
        let [_, _, at1, at2, at3] = [(); 5].map(|()| add_asset_transfer(&db));
        db.set_coloring(make_coloring_mod(txo1_idx, at1, ColoringType::Receive, 100))
            .unwrap();
        db.set_coloring(make_coloring_mod(txo1_idx, at2, ColoringType::Change, 50))
            .unwrap();
        db.set_coloring(make_coloring_mod(txo2_idx, at3, ColoringType::Receive, 200))
            .unwrap();

        // Delete txo1 — should remove txo1 row and its 2 colorings
        db.del_txo(txo1_idx).unwrap();

        // txo1 gone, txo2 remains
        let txos = db.iter_txos().unwrap();
        assert_eq!(txos.len(), 1);
        assert_eq!(txos[0].idx, txo2_idx);

        // Only txo2's coloring remains
        let colorings = db.iter_colorings().unwrap();
        assert_eq!(colorings.len(), 1);
        assert_eq!(colorings[0].txo_idx, txo2_idx);
    }

    #[test]
    fn test_txo_iter() {
        let db = make_db();
        db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();
        db.set_txo(make_txo_mod("tx2", 1, "30000")).unwrap();

        let txos = db.iter_txos().unwrap();
        assert_eq!(txos.len(), 2);
    }

    // ── Transfer ───────────────────────────────────────────────────

    #[test]
    fn test_transfer_set_and_iter() {
        let db = make_db();
        let at = add_asset_transfer(&db);
        let idx = db.set_transfer(make_transfer_mod(at)).unwrap();
        assert_eq!(idx, 1);

        let transfers = db.iter_transfers().unwrap();
        assert_eq!(transfers.len(), 1);
        assert_eq!(transfers[0].asset_transfer_idx, at);
    }

    #[test]
    fn test_transfer_update() {
        let db = make_db();
        db.set_transfer(DbTransferActMod {
            receive_amount_policy: ActiveValue::Set(Some(ReceiveAmountPolicy::Whatever)),
            ..make_transfer_mod(add_asset_transfer(&db))
        })
        .unwrap();

        let t = &db.iter_transfers().unwrap()[0];
        let mut upd: DbTransferActMod = t.clone().into();
        assert!(matches!(
            upd.receive_amount_policy,
            ActiveValue::Unchanged(Some(ReceiveAmountPolicy::Whatever))
        ));
        upd.ack = ActiveValue::Set(Some(true));
        upd.recipient_id = ActiveValue::Set(Some("rid1".to_string()));
        upd.receive_amount_policy = ActiveValue::Set(Some(ReceiveAmountPolicy::Exact));
        let updated = db.update_transfer(&mut upd).unwrap();

        assert_eq!(updated.ack, Some(true));
        assert_eq!(updated.recipient_id, Some("rid1".to_string()));
        assert_eq!(
            updated.receive_amount_policy,
            Some(ReceiveAmountPolicy::Exact)
        );
        assert_eq!(updated.asset_transfer_idx, t.asset_transfer_idx); // unchanged
    }

    // ── AssetTransfer ──────────────────────────────────────────────

    #[test]
    fn test_asset_transfer_set_and_iter() {
        let db = db_with_assets(["a1"]);
        db.set_batch_transfer(make_batch_transfer_mod(TransferStatus::Settled))
            .unwrap();
        let idx = db
            .set_asset_transfer(make_asset_transfer_mod(1, Some("a1")))
            .unwrap();
        assert_eq!(idx, 1);

        let items = db.iter_asset_transfers().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].asset_id, Some("a1".to_string()));
    }

    #[test]
    fn test_asset_transfer_update() {
        let db = db_with_assets(["a1", "a2"]);
        db.set_batch_transfer(make_batch_transfer_mod(TransferStatus::Settled))
            .unwrap();
        db.set_asset_transfer(make_asset_transfer_mod(1, Some("a1")))
            .unwrap();

        let at = &db.iter_asset_transfers().unwrap()[0];
        let mut upd: DbAssetTransferActMod = at.clone().into();
        upd.asset_id = ActiveValue::Set(Some("a2".to_string()));
        let updated = db.update_asset_transfer(&mut upd).unwrap();

        assert_eq!(updated.asset_id, Some("a2".to_string()));
    }

    // ── Coloring ───────────────────────────────────────────────────

    #[test]
    fn test_coloring_set_and_iter() {
        let db = make_db();
        let at = add_asset_transfer(&db);
        db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();
        let idx = db
            .set_coloring(make_coloring_mod(1, at, ColoringType::Issue, 500))
            .unwrap();
        assert_eq!(idx, 1);

        let items = db.iter_colorings().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].r#type, ColoringType::Issue);
        assert_eq!(items[0].assignment, Assignment::Fungible(500));
    }

    #[test]
    fn test_count_txo_incoming_colorings() {
        let db = db_with_assets(["a", "b"]);
        let bt_ok = db
            .set_batch_transfer(make_batch_transfer_mod(
                TransferStatus::WaitingConfirmations,
            ))
            .unwrap();
        let bt_failed = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::Failed))
            .unwrap();
        let at = |bt, asset_id| {
            db.set_asset_transfer(make_asset_transfer_mod(bt, asset_id))
                .unwrap()
        };
        let at1 = at(bt_ok, Some("a"));
        let at2 = at(bt_failed, Some("a"));
        let at3 = at(bt_ok, Some("b"));
        let at4 = at(bt_ok, None);
        let txo1 = db.set_txo(make_txo_mod("t", 0, "1000")).unwrap();
        let txo2 = db.set_txo(make_txo_mod("t", 1, "1000")).unwrap();
        for (txo, at, ty) in [
            (txo1, at1, ColoringType::Receive),
            (txo1, at1, ColoringType::Change),
            (txo1, at1, ColoringType::Issue),
            (txo1, at1, ColoringType::Input),
            (txo1, at2, ColoringType::Receive),
            (txo1, at3, ColoringType::Receive),
            (txo1, at4, ColoringType::Receive),
            (txo2, at1, ColoringType::Receive),
        ] {
            db.set_coloring(make_coloring_mod(txo, at, ty, 1)).unwrap();
        }

        // inputs, failed transfers and other assets do not count
        let count = |txo, asset_id| db.txo_incoming_colorings(txo, asset_id, -1).unwrap().len();
        assert_eq!(count(txo1, Some("a")), 3);
        assert_eq!(count(txo2, Some("a")), 1);
        assert_eq!(count(txo1, Some("b")), 1);
        assert_eq!(count(txo1, Some("c")), 0);
        assert_eq!(count(txo1, None), 5);
    }

    #[test]
    fn test_count_utxo_unpaid_invoices() {
        let db = db_with_assets(["a1"]);
        let u_idx = db.set_txo(make_txo_mod("u", 0, "1000")).unwrap();
        db.set_txo(make_txo_mod("v", 0, "1000")).unwrap();
        let txos = db.iter_txos().unwrap();
        let (u, v) = (txos[0].outpoint(), txos[1].outpoint());
        let waiting = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::WaitingCounterparty))
            .unwrap();
        let failed = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::Failed))
            .unwrap();
        let outgoing = db
            .set_batch_transfer(DbBatchTransferActMod {
                incoming: ActiveValue::Set(false),
                ..make_batch_transfer_mod(TransferStatus::WaitingCounterparty)
            })
            .unwrap();
        let blind = |outpoint: &Outpoint, bt| {
            let at = db
                .set_asset_transfer(make_asset_transfer_mod(bt, Some("a1")))
                .unwrap();
            let t = db
                .set_transfer(DbTransferActMod {
                    recipient_type: ActiveValue::Set(Some(RecipientTypeFull::Blind {
                        unblinded_utxo: outpoint.clone(),
                    })),
                    ..make_transfer_mod(at)
                })
                .unwrap();
            (at, t)
        };
        let (_, t1) = blind(&u, waiting);
        blind(&u, waiting);
        let (at3, _) = blind(&u, waiting);
        db.set_coloring(make_coloring_mod(u_idx, at3, ColoringType::Receive, 1))
            .unwrap();
        blind(&u, failed);
        blind(&v, waiting);
        blind(&u, outgoing);

        // paid, failed and outgoing invoices do not count
        assert_eq!(db.count_utxo_unpaid_invoices(&u, -1).unwrap(), 2);
        assert_eq!(db.count_utxo_unpaid_invoices(&u, t1).unwrap(), 1);
        assert_eq!(db.count_utxo_unpaid_invoices(&v, -1).unwrap(), 1);
    }

    // ── Media ──────────────────────────────────────────────────────

    #[test]
    fn test_media_set_get_iter() {
        let db = make_db();
        let idx = db
            .set_media(DbMediaActMod {
                digest: ActiveValue::Set("sha256abc".to_string()),
                mime: ActiveValue::Set("image/png".to_string()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(idx, 1);

        let media = db.get_media(1).unwrap().unwrap();
        assert_eq!(media.digest, "sha256abc");
        assert_eq!(media.mime, "image/png");

        assert!(db.get_media(999).unwrap().is_none());

        let all = db.iter_media().unwrap();
        assert_eq!(all.len(), 1);
    }

    #[test]
    fn test_token_set_iter() {
        let db = RgbLibDatabase::new().unwrap();
        let media_idx = db
            .set_media(DbMediaActMod {
                digest: ActiveValue::Set("d1".to_string()),
                mime: ActiveValue::Set("text/plain".to_string()),
                ..Default::default()
            })
            .unwrap();
        let token = DbTokenActMod {
            asset_idx: ActiveValue::Set(db.set_asset(make_asset_mod("a1")).unwrap()),
            index: ActiveValue::Set(7),
            ticker: ActiveValue::Set(Some("TKN".to_string())),
            embedded_media: ActiveValue::Set(true),
            reserves: ActiveValue::Set(false),
            ..Default::default()
        };
        assert_eq!(db.set_token(token.clone()).unwrap(), 1);
        assert_eq!(db.set_token(token.clone()).unwrap(), 2);
        assert_eq!(db.iter_tokens().unwrap().len(), 2);
        let token_media = DbTokenMediaActMod {
            token_idx: ActiveValue::Set(1),
            media_idx: ActiveValue::Set(media_idx),
            attachment_id: ActiveValue::Set(Some(4)),
            ..Default::default()
        };
        assert_eq!(db.set_token_media(token_media.clone()).unwrap(), 1);
        assert_eq!(db.iter_token_medias().unwrap().len(), 1);

        let saved = db.image().unwrap();
        db.set_token(token.clone()).unwrap();
        db.set_token_media(token_media.clone()).unwrap();
        db.restore(&saved).unwrap();
        let tokens = db.iter_tokens().unwrap();
        assert_eq!(tokens.iter().map(|t| t.idx).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(tokens[0].index, 7);
        assert_eq!(db.iter_token_medias().unwrap()[0].attachment_id, Some(4));
        assert_eq!(db.iter_token_medias().unwrap().len(), 1);
        assert_eq!(db.set_token(token).unwrap(), 3);
        assert_eq!(db.set_token_media(token_media).unwrap(), 2);
    }

    #[test]
    fn test_media_get_by_digest() {
        let db = make_db();
        db.set_media(DbMediaActMod {
            digest: ActiveValue::Set("d1".to_string()),
            mime: ActiveValue::Set("text/plain".to_string()),
            ..Default::default()
        })
        .unwrap();

        let found = db.get_media_by_digest("d1".to_string()).unwrap().unwrap();
        assert_eq!(found.mime, "text/plain");

        assert!(
            db.get_media_by_digest("nope".to_string())
                .unwrap()
                .is_none()
        );
    }

    // ── TransportEndpoint ──────────────────────────────────────────

    #[test]
    fn test_transport_endpoint_set_and_get() {
        let db = make_db();
        let idx = db
            .set_transport_endpoint(DbTransportEndpointActMod {
                transport_type: ActiveValue::Set(TransportType::JsonRpc),
                endpoint: ActiveValue::Set("http://proxy.example.com".to_string()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(idx, 1);

        let te = db
            .get_transport_endpoint("http://proxy.example.com".to_string())
            .unwrap()
            .unwrap();
        assert_eq!(te.transport_type, TransportType::JsonRpc);

        assert!(
            db.get_transport_endpoint("nope".to_string())
                .unwrap()
                .is_none()
        );
    }

    // ── TransferTransportEndpoint ──────────────────────────────────

    #[test]
    fn test_transfer_transport_endpoint_set_update_get_data() {
        let db = make_db();
        let transfer = db
            .set_transfer(make_transfer_mod(add_asset_transfer(&db)))
            .unwrap();

        // a new transfer has no endpoints
        assert!(
            db.get_transfer_transport_endpoints_data(transfer)
                .unwrap()
                .is_empty()
        );

        // Set up a transport endpoint first
        let te_idx = db
            .set_transport_endpoint(DbTransportEndpointActMod {
                transport_type: ActiveValue::Set(TransportType::JsonRpc),
                endpoint: ActiveValue::Set("http://proxy.example.com".to_string()),
                ..Default::default()
            })
            .unwrap();

        let tte_idx = db
            .set_transfer_transport_endpoint(DbTransferTransportEndpointActMod {
                transfer_idx: ActiveValue::Set(transfer),
                transport_endpoint_idx: ActiveValue::Set(te_idx),
                used: ActiveValue::Set(false),
                ..Default::default()
            })
            .unwrap();

        // Update to mark as used
        let mut upd = DbTransferTransportEndpointActMod {
            idx: ActiveValue::Unchanged(tte_idx),
            used: ActiveValue::Set(true),
            ..Default::default()
        };
        let updated = db.update_transfer_transport_endpoint(&mut upd).unwrap();
        assert!(updated.used);

        // get_transfer_transport_endpoints_data
        let data = db.get_transfer_transport_endpoints_data(transfer).unwrap();
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].0.transfer_idx, transfer);
        assert_eq!(data[0].1.endpoint, "http://proxy.example.com");
    }

    #[test]
    fn orphaned_rows_are_refused() {
        let db = make_db();
        let transfer = db
            .set_transfer(make_transfer_mod(add_asset_transfer(&db)))
            .unwrap();
        let txo = db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();
        db.set_transfer_transport_endpoint(DbTransferTransportEndpointActMod {
            transfer_idx: ActiveValue::Set(transfer),
            transport_endpoint_idx: ActiveValue::Set(999),
            used: ActiveValue::Set(false),
            ..Default::default()
        })
        .unwrap_err();
        db.set_asset_transfer(make_asset_transfer_mod(999, None))
            .unwrap_err();
        db.set_coloring(make_coloring_mod(txo, 999, ColoringType::Receive, 100))
            .unwrap_err();
    }

    // ── PendingWitnessScript ───────────────────────────────────────

    #[test]
    fn test_pending_witness_script_set_del_iter() {
        let db = make_db();
        // A watched script is not added again.
        for script in ["script_a", "script_b", "script_a"] {
            db.set_pending_witness_script(DbPendingWitnessScriptActMod {
                script: ActiveValue::Set(script.to_string()),
                ..Default::default()
            })
            .unwrap();
        }

        assert_eq!(db.iter_pending_witness_scripts().unwrap().len(), 2);

        db.del_pending_witness_script("script_a".to_string())
            .unwrap();
        let remaining = db.iter_pending_witness_scripts().unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].script, "script_b");
    }

    // ── WalletTransaction ──────────────────────────────────────────

    #[test]
    fn colored_reservations_of_a_large_tx_are_deleted() {
        let db = make_db();
        let vanilla = db
            .set_wallet_transaction(DbWalletTransactionActMod {
                txid: ActiveValue::Set("wtx".to_string()),
                r#type: ActiveValue::Set(WalletTransactionType::Drain),
                ..Default::default()
            })
            .unwrap();
        let colored = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::Initiated))
            .unwrap();
        let inputs: Vec<Outpoint> = (0..1200)
            .map(|vout| Outpoint {
                txid: "in".to_string(),
                vout,
            })
            .collect();
        db.set_reserved_txos(inputs[1..1199].to_vec(), Some(vanilla), None)
            .unwrap();
        let reserved = db.iter_reserved_txos().unwrap();

        // a vanilla TX
        db.del_colored_reserved_txos_by_outpoints(&inputs).unwrap();
        assert_eq!(db.iter_reserved_txos().unwrap(), reserved);

        // colored reservations in the first and the last chunk
        db.set_reserved_txos(
            vec![inputs[0].clone(), inputs[1199].clone()],
            None,
            Some(colored),
        )
        .unwrap();
        db.del_colored_reserved_txos_by_outpoints(&inputs).unwrap();
        assert_eq!(db.iter_reserved_txos().unwrap(), reserved);
    }

    #[test]
    fn test_wallet_transaction_set_and_iter() {
        let db = make_db();
        let idx = db
            .set_wallet_transaction(DbWalletTransactionActMod {
                txid: ActiveValue::Set("wtx1".to_string()),
                r#type: ActiveValue::Set(WalletTransactionType::CreateUtxos),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(idx, 1);

        let idx = db
            .set_wallet_transaction(DbWalletTransactionActMod {
                txid: ActiveValue::Set("wtx2".to_string()),
                r#type: ActiveValue::Set(WalletTransactionType::Drain),
                ..Default::default()
            })
            .unwrap();

        let items = db.iter_wallet_transactions().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].r#type, WalletTransactionType::CreateUtxos);
        assert_eq!(items[1].r#type, WalletTransactionType::Drain);

        assert!(
            db.get_wallet_transaction_by_txid("other")
                .unwrap()
                .is_none()
        );
        let input = |vout| Outpoint {
            txid: "in".to_string(),
            vout,
        };
        db.set_reserved_txos(vec![input(1)], Some(idx), None)
            .unwrap();
        let reserved = db.iter_reserved_txos().unwrap();
        // a TXO has one reservation only
        let batch = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::Initiated))
            .unwrap();
        for inputs in [[input(2), input(1)], [input(2), input(2)]] {
            assert!(matches!(
                db.set_reserved_txos(inputs.to_vec(), None, Some(batch)),
                Err(Error::Database { details }) if details.contains("UNIQUE constraint failed")
            ));
            assert_eq!(db.iter_reserved_txos().unwrap(), reserved);
        }
        let (row, rows) = db
            .get_wallet_transaction_with_reserved_txos_by_txid("wtx2")
            .unwrap()
            .unwrap();
        assert_eq!(row.idx, idx);
        assert_eq!(row.r#type, WalletTransactionType::Drain);
        assert_eq!(rows, reserved);

        db.del_wallet_transaction(idx).unwrap();
        assert!(db.get_wallet_transaction_by_txid("wtx2").unwrap().is_none());
        assert!(db.iter_reserved_txos().unwrap().is_empty());
        assert!(db.get_wallet_transaction_by_txid("wtx1").unwrap().is_some());
    }

    // ── BackupInfo ─────────────────────────────────────────────────

    #[test]
    fn test_backup_info_set_get_update_del() {
        let db = make_db();

        // Initially empty
        assert!(db.get_backup_info().unwrap().is_none());

        // Set
        db.set_backup_info(DbBackupInfoActMod {
            last_backup_timestamp: ActiveValue::Set("2026-01-01".to_string()),
            last_operation_timestamp: ActiveValue::Set("2026-01-01".to_string()),
            ..Default::default()
        })
        .unwrap();

        let info = db.get_backup_info().unwrap().unwrap();
        assert_eq!(info.last_backup_timestamp, "2026-01-01");

        // Update
        let mut upd: DbBackupInfoActMod = info.into();
        upd.last_backup_timestamp = ActiveValue::Set("2026-02-01".to_string());
        let updated = db.update_backup_info(&mut upd).unwrap();
        assert_eq!(updated.last_backup_timestamp, "2026-02-01");
        // Unchanged field preserved
        assert_eq!(updated.last_operation_timestamp, "2026-01-01");
    }

    #[test]
    fn test_backup_info_update_when_empty_fails() {
        let db = make_db();
        let mut upd = DbBackupInfoActMod {
            last_backup_timestamp: ActiveValue::Set("x".to_string()),
            ..Default::default()
        };
        let result = db.update_backup_info(&mut upd);
        assert!(result.is_err());
    }

    // ── get_db_data ────────────────────────────────────────────────

    #[test]
    fn test_get_db_data_with_transfers() {
        let db = db_with_assets(["a1"]);
        db.set_batch_transfer(make_batch_transfer_mod(TransferStatus::Settled))
            .unwrap();
        db.set_asset_transfer(make_asset_transfer_mod(1, Some("a1")))
            .unwrap();
        db.set_transfer(make_transfer_mod(1)).unwrap();
        db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();
        db.set_coloring(make_coloring_mod(1, 1, ColoringType::Issue, 100))
            .unwrap();

        let data = db.get_db_data(false).unwrap();
        assert_eq!(data.batch_transfers.len(), 1);
        assert_eq!(data.asset_transfers.len(), 1);
        assert_eq!(data.transfers.len(), 1);
        assert_eq!(data.colorings.len(), 1);
        assert_eq!(data.txos.len(), 1);
    }

    #[test]
    fn test_get_db_data_empty_transfers_flag() {
        let db = make_db();
        db.set_transfer(make_transfer_mod(add_asset_transfer(&db)))
            .unwrap();

        let data = db.get_db_data(true).unwrap();
        assert!(data.transfers.is_empty());
    }

    // ── get_asset_balance ──────────────────────────────────────────

    #[test]
    fn test_get_asset_balance_settled_issuance() {
        let db = db_with_assets(["a1"]);

        // 1. Create a settled batch transfer
        let bt_idx = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::Settled))
            .unwrap();

        // 2. Asset transfer linked to asset
        let at_idx = db
            .set_asset_transfer(make_asset_transfer_mod(bt_idx, Some("a1")))
            .unwrap();

        // 3. Transfer (incoming)
        db.set_transfer(make_transfer_mod(at_idx)).unwrap();

        // 4. TXO (unspent)
        let txo_idx = db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();

        // 5. Coloring: Issue type (incoming), 1000 fungible
        db.set_coloring(make_coloring_mod(
            txo_idx,
            at_idx,
            ColoringType::Issue,
            1000,
        ))
        .unwrap();

        let balance = db
            .get_asset_balance("a1".to_string(), None, None, None, None, None)
            .unwrap();

        assert_eq!(balance.settled, 1000);
        assert_eq!(balance.future, 1000);
        assert_eq!(balance.spendable, 1000);

        // a failed table read
        crate::utils::FAULT.with(|f| f.set(Some("iter_transfers")));
        let res = db.get_asset_balance("a1".to_string(), None, None, None, None, None);
        assert!(res.is_err());
        let utxos = db.iter_txos().unwrap();
        crate::utils::FAULT.with(|f| f.set(Some("iter_transfers")));
        let res = db.get_rgb_allocations(utxos, None, None, None, None);
        assert!(res.is_err());
    }

    #[test]
    fn test_get_asset_balance_transfer_lifecycle() {
        let balance = |db: &RgbLibDatabase, id: &str| {
            let b = db
                .get_asset_balance(id.to_string(), None, None, None, None, None)
                .unwrap();
            (b.settled, b.future, b.spendable)
        };
        // Both assets are issued on TXO1, TXO2 and TXO3. A send spends TXO1 and puts the
        // change on TXO4.
        let sender = |status: TransferStatus, spent: bool| {
            let db = db_with_assets(["a1", "b1"]);
            let txos: Vec<i32> = (0..4)
                .map(|vout| {
                    db.set_txo(DbTxoActMod {
                        spent: ActiveValue::Set(vout == 0 && spent),
                        ..make_txo_mod("tx1", vout, "1000")
                    })
                    .unwrap()
                })
                .collect();
            let issue = db
                .set_batch_transfer(make_batch_transfer_mod(TransferStatus::Settled))
                .unwrap();
            let send = db
                .set_batch_transfer(DbBatchTransferActMod {
                    incoming: ActiveValue::Set(false),
                    ..make_batch_transfer_mod(status)
                })
                .unwrap();
            for (id, change) in [("a1", 934), ("b1", 1000)] {
                let at = db
                    .set_asset_transfer(make_asset_transfer_mod(issue, Some(id)))
                    .unwrap();
                db.set_transfer(make_transfer_mod(at)).unwrap();
                for txo in &txos[..3] {
                    db.set_coloring(make_coloring_mod(*txo, at, ColoringType::Issue, 1000))
                        .unwrap();
                }
                let at = db
                    .set_asset_transfer(make_asset_transfer_mod(send, Some(id)))
                    .unwrap();
                db.set_transfer(make_transfer_mod(at)).unwrap();
                db.set_coloring(make_coloring_mod(txos[0], at, ColoringType::Input, 1000))
                    .unwrap();
                db.set_coloring(make_coloring_mod(txos[3], at, ColoringType::Change, change))
                    .unwrap();
            }
            db
        };
        let cases = [
            (
                TransferStatus::WaitingCounterparty,
                false,
                (3000, 2934, 2000),
                (3000, 3000, 2000),
            ),
            (
                TransferStatus::WaitingConfirmations,
                true,
                (3000, 2934, 2000),
                (3000, 3000, 2000),
            ),
            (
                TransferStatus::Settled,
                true,
                (2934, 2934, 2934),
                (3000, 3000, 3000),
            ),
            (
                TransferStatus::Failed,
                false,
                (3000, 3000, 3000),
                (3000, 3000, 3000),
            ),
        ];
        for (status, spent, a, b) in cases {
            let db = sender(status, spent);
            assert_eq!(balance(&db, "a1"), a, "{status:?}");
            assert_eq!(balance(&db, "b1"), b, "{status:?}");
        }

        // a pending blind receive makes the settled allocation of its UTXO unspendable
        let db = set_balance_allocations(TransferStatus::Settled, ColoringType::Issue, 500);
        assert_eq!(balance(&db, "a1"), (1000, 1000, 1000));
        let txo = db.iter_txos().unwrap()[0].clone();
        let bt = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::WaitingCounterparty))
            .unwrap();
        let at = db
            .set_asset_transfer(make_asset_transfer_mod(bt, None))
            .unwrap();
        db.set_transfer(DbTransferActMod {
            recipient_type: ActiveValue::Set(Some(RecipientTypeFull::Blind {
                unblinded_utxo: txo.outpoint(),
            })),
            ..make_transfer_mod(at)
        })
        .unwrap();
        assert_eq!(balance(&db, "a1"), (1000, 1000, 500));
    }

    #[test]
    fn test_get_asset_balance_empty() {
        let db = make_db();
        let balance = db
            .get_asset_balance("nonexistent".to_string(), None, None, None, None, None)
            .unwrap();
        assert_eq!(balance.settled, 0);
        assert_eq!(balance.future, 0);
        assert_eq!(balance.spendable, 0);
    }

    fn set_balance_allocations(
        status: TransferStatus,
        coloring_type: ColoringType,
        amount: u64,
    ) -> RgbLibDatabase {
        let db = db_with_assets(["a1"]);
        for i in 1..=2 {
            let bt = db
                .set_batch_transfer(make_batch_transfer_mod(status))
                .unwrap();
            let at = db
                .set_asset_transfer(make_asset_transfer_mod(bt, Some("a1")))
                .unwrap();
            db.set_transfer(make_transfer_mod(at)).unwrap();
            let txo = db
                .set_txo(make_txo_mod(&format!("tx{i}"), 0, "1000"))
                .unwrap();
            db.set_coloring(make_coloring_mod(txo, at, coloring_type, amount))
                .unwrap();
        }
        db
    }

    #[test]
    fn test_get_asset_balance_pending_incoming_past_u64() {
        let db = set_balance_allocations(
            TransferStatus::WaitingConfirmations,
            ColoringType::Receive,
            u64::MAX - 1,
        );
        assert_eq!(
            db.get_asset_balance("a1".to_string(), None, None, None, None, None)
                .unwrap(),
            Balance {
                settled: 0,
                future: u64::MAX,
                spendable: 0
            }
        );
    }

    #[test]
    fn test_get_asset_balance_settled_past_u64() {
        let db = set_balance_allocations(TransferStatus::Settled, ColoringType::Issue, u64::MAX);
        assert_eq!(
            db.get_asset_balance("a1".to_string(), None, None, None, None, None)
                .unwrap(),
            Balance {
                settled: u64::MAX,
                future: u64::MAX,
                spendable: u64::MAX
            }
        );
    }

    // ── Update with missing idx fails ──────────────────────────────

    #[test]
    fn test_update_nonexistent_fails() {
        let db = make_db();
        let idx = ActiveValue::Set(999);
        let mut transfer = DbTransferActMod {
            idx: idx.clone(),
            ..Default::default()
        };
        assert!(db.update_transfer(&mut transfer).is_err(), "transfer");
        let mut asset = DbAssetActMod {
            idx: idx.clone(),
            ..Default::default()
        };
        assert!(db.update_asset(&mut asset).is_err(), "asset");
        let mut batch = DbBatchTransferActMod {
            idx: idx.clone(),
            ..Default::default()
        };
        assert!(db.update_batch_transfer(&mut batch).is_err(), "batch");
        let txo = DbTxoActMod {
            idx,
            ..Default::default()
        };
        assert!(db.update_txo(txo).is_err(), "txo");
    }

    // ── get_batch_transfer_or_fail ─────────────────────────────────

    #[test]
    fn test_get_batch_transfer_or_fail() {
        let db = make_db();
        let bt_idx = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::Settled))
            .unwrap();
        let batch_transfers = db.iter_batch_transfers().unwrap();

        let found = db
            .get_batch_transfer_or_fail(bt_idx, &batch_transfers)
            .unwrap();
        assert_eq!(found.idx, bt_idx);

        let err = db
            .get_batch_transfer_or_fail(999, &batch_transfers)
            .unwrap_err();
        assert!(matches!(err, Error::BatchTransferNotFound { idx: 999 }));
    }

    // ── get_unspent_txos with provided list ────────────────────────

    #[test]
    fn test_get_unspent_txos_with_provided_list() {
        let db = make_db();

        let txos = vec![
            DbTxo {
                idx: 1,
                txid: "tx1".to_string(),
                vout: 0,
                btc_amount: "1000".to_string(),
                spent: false,
                exists: true,
                pending_witness: false,
            },
            DbTxo {
                idx: 2,
                txid: "tx2".to_string(),
                vout: 0,
                btc_amount: "2000".to_string(),
                spent: true,
                exists: true,
                pending_witness: false,
            },
        ];

        let unspent = db.get_unspent_txos(txos).unwrap();
        assert_eq!(unspent.len(), 1);
        assert_eq!(unspent[0].txid, "tx1");
    }

    // ── Multiple entities interact correctly ───────────────────────

    #[test]
    fn test_multiple_colorings_per_txo() {
        let db = make_db();
        let (at1, at2) = (add_asset_transfer(&db), add_asset_transfer(&db));
        let txo_idx = db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();

        db.set_coloring(make_coloring_mod(txo_idx, at1, ColoringType::Issue, 500))
            .unwrap();
        db.set_coloring(make_coloring_mod(txo_idx, at2, ColoringType::Receive, 300))
            .unwrap();

        let colorings = db.iter_colorings().unwrap();
        assert_eq!(colorings.len(), 2);
        assert_eq!(colorings[0].txo_idx, txo_idx);
        assert_eq!(colorings[1].txo_idx, txo_idx);
    }

    #[test]
    fn test_del_coloring_only_removes_matching() {
        let db = make_db();
        let (at1, at2) = (add_asset_transfer(&db), add_asset_transfer(&db));
        db.set_txo(make_txo_mod("tx1", 0, "50000")).unwrap();
        db.set_coloring(make_coloring_mod(1, at1, ColoringType::Issue, 100))
            .unwrap();
        db.set_coloring(make_coloring_mod(1, at1, ColoringType::Receive, 200))
            .unwrap();
        db.set_coloring(make_coloring_mod(1, at2, ColoringType::Issue, 300))
            .unwrap();

        // Delete all colorings with the first asset transfer
        db.del_coloring(at1).unwrap();
        let remaining = db.iter_colorings().unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].asset_transfer_idx, at2);
    }

    #[test]
    fn test_empty_db_iters() {
        let db = make_db();
        assert!(db.iter_assets().unwrap().is_empty());
        assert!(db.iter_batch_transfers().unwrap().is_empty());
        assert!(db.iter_txos().unwrap().is_empty());
        assert!(db.iter_transfers().unwrap().is_empty());
        assert!(db.iter_asset_transfers().unwrap().is_empty());
        assert!(db.iter_colorings().unwrap().is_empty());
        assert!(db.iter_media().unwrap().is_empty());
        assert!(db.iter_tokens().unwrap().is_empty());
        assert!(db.iter_token_medias().unwrap().is_empty());
        assert!(db.iter_pending_witness_scripts().unwrap().is_empty());
        assert!(db.iter_wallet_transactions().unwrap().is_empty());
    }

    // ── Fix #18: orphaned FK handling ─────────────────────────────

    #[test]
    fn test_pending_blinded_skips_colored_invoices() {
        let db = db_with_assets(["a1"]);
        let txo_idx = db.set_txo(make_txo_mod("tx1", 0, "1000")).unwrap();
        let txo = db.iter_txos().unwrap()[0].clone();
        let bt = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::WaitingCounterparty))
            .unwrap();
        let blind = |bt| {
            let at = db
                .set_asset_transfer(make_asset_transfer_mod(bt, Some("a1")))
                .unwrap();
            db.set_transfer(DbTransferActMod {
                recipient_type: ActiveValue::Set(Some(RecipientTypeFull::Blind {
                    unblinded_utxo: txo.outpoint(),
                })),
                ..make_transfer_mod(at)
            })
            .unwrap();
            at
        };
        let at1 = blind(bt);
        blind(bt);
        db.set_coloring(make_coloring_mod(txo_idx, at1, ColoringType::Receive, 1))
            .unwrap();

        // the colored invoice counts through its coloring only
        let unspents = db
            .get_rgb_allocations(vec![txo], None, None, None, None)
            .unwrap();
        assert_eq!(unspents[0].pending_blinded, 1);
    }

    #[test]
    fn live_blind_invoice_reserves_slots() {
        let db = make_db();
        db.set_txo(make_txo_mod("tx1", 0, "1000")).unwrap();
        let txo = db.iter_txos().unwrap()[0].clone();
        let bt = db
            .set_batch_transfer(make_batch_transfer_mod(TransferStatus::WaitingCounterparty))
            .unwrap();
        let at = db
            .set_asset_transfer(make_asset_transfer_mod(bt, None))
            .unwrap();
        let transfer_idx = db
            .set_transfer(DbTransferActMod {
                recipient_type: ActiveValue::Set(Some(RecipientTypeFull::Blind {
                    unblinded_utxo: txo.outpoint(),
                })),
                ..make_transfer_mod(at)
            })
            .unwrap();
        let pending_blinded = || {
            db.get_rgb_allocations(vec![txo.clone()], None, None, None, None)
                .unwrap()[0]
                .pending_blinded
        };
        assert_eq!(pending_blinded(), 1);
        let link = |deadline| {
            let invoice_idx = db
                .set_invoice(DbInvoiceActMod {
                    quota: ActiveValue::Set(3),
                    deadline: ActiveValue::Set(deadline),
                    ..Default::default()
                })
                .unwrap();
            db.update_transfer(&mut DbTransferActMod {
                idx: ActiveValue::Set(transfer_idx),
                invoice_idx: ActiveValue::Set(Some(invoice_idx)),
                ..Default::default()
            })
            .unwrap();
        };
        link(now().unix_timestamp() + 100);
        assert_eq!(pending_blinded(), 3);
        db.update_batch_transfer(&mut DbBatchTransferActMod {
            idx: ActiveValue::Set(bt),
            status: ActiveValue::Set(TransferStatus::Failed),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(pending_blinded(), 3);
        link(now().unix_timestamp() - 1);
        assert_eq!(pending_blinded(), 0);
    }
}
