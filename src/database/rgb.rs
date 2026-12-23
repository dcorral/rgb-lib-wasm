//! Persistence of the RGB data ([`Stock`]) inside rgb-lib's own database.

use super::*;
use crate::database::db::RgbLibDatabase;
use crate::database::entities::prelude::*;
use crate::database::entities::{
    rgb_aluvm_lib::ActiveModel as DbAluvmLibActMod,
    rgb_assignment::{ActiveModel as DbAssignmentActMod, Model as DbAssignment},
    rgb_bundle::ActiveModel as DbBundleActMod,
    rgb_bundle_contract::ActiveModel as DbBundleContractActMod,
    rgb_bundle_witness::ActiveModel as DbBundleWitnessActMod,
    rgb_genesis::{ActiveModel as DbGenesisActMod, Model as DbGenesis},
    rgb_global_state::{ActiveModel as DbGlobalStateActMod, Model as DbGlobalState},
    rgb_invalid_op::ActiveModel as DbInvalidOpActMod,
    rgb_op_bundle::ActiveModel as DbOpBundleActMod,
    rgb_op_input::{ActiveModel as DbOpInputActMod, Model as DbOpInput},
    rgb_outpoint_opout::ActiveModel as DbOutpointOpoutActMod,
    rgb_schema::{ActiveModel as DbSchemaActMod, Model as DbSchema},
    rgb_schema_type_lib::ActiveModel as DbSchemaTypeLibActMod,
    rgb_secret_seal::ActiveModel as DbSecretSealActMod,
    rgb_secret_seal_opout::ActiveModel as DbSecretSealOpoutActMod,
    rgb_type_lib::ActiveModel as DbTypeLibActMod,
    rgb_witness::{ActiveModel as DbWitnessActMod, Model as DbWitness},
    rgb_witness_ord::{ActiveModel as DbWitnessOrdActMod, Model as DbWitnessOrd},
};
use rgbstd::{
    BundleId, RevealedData, Vout,
    containers::SealWitness,
    persistence::{
        AllocKind, AllocSeal, AllocationFilter, AllocationRow, AllocationWrite, GlobalStateRow,
        GlobalStateWrite, Lib, LibId, RgbStore, TxBegin, TxMode, Visibility, decode, encode,
    },
};
use sea_orm::JoinType;
use sea_orm::{
    ActiveValue, ColumnTrait, DatabaseConnection, EntityTrait, Iterable, QueryFilter, QuerySelect,
    sea_query::{Condition, Expr, OnConflict},
};
use std::cell::Cell;
use strict_encoding::{StrictDecode, StrictEncode};
use strict_types::{TypeLib, TypeLibId};
/// The RGB store on the wallet database.
#[derive(Debug)]
pub(crate) struct RgbDb {
    pub(crate) db: Arc<RgbLibDatabase>,
    /// The open transaction, `true` for a write one.
    pub(crate) tx: Cell<Option<bool>>,
}
impl RgbDb {
    fn inner(&self) -> &DatabaseConnection {
        &self.db.connection
    }
}

use crate::database::entities::{
    rgb_aluvm_lib, rgb_assignment, rgb_bundle, rgb_bundle_contract, rgb_bundle_witness,
    rgb_genesis, rgb_global_state, rgb_invalid_op, rgb_op_bundle, rgb_op_input, rgb_outpoint_opout,
    rgb_schema, rgb_schema_type_lib, rgb_secret_seal, rgb_secret_seal_opout, rgb_type_lib,
    rgb_witness, rgb_witness_ord,
};

/// Max number of values bound in a single query.
const QUERY_CHUNK: usize = 400;

/// Max number of outpoints matched in a single query, as each one binds 2 values.
pub(super) const OUTPOINT_CHUNK: usize = QUERY_CHUNK / 2;

// `witness_ords.status` values, mirroring the `WitnessOrd` strict-encoding tag order
const ORD_MINED: u8 = 0;
const ORD_TENTATIVE: u8 = 1;
const ORD_IGNORED: u8 = 2;
const ORD_ARCHIVED: u8 = 3;

type OrdColumns = (u8, Option<u32>, Option<i64>, Option<u8>);

fn enc(val: &impl StrictEncode) -> Result<Vec<u8>, Error> {
    encode(val).map_err(|e| Error::Internal {
        details: format!("cannot serialize RGB data: {e}"),
    })
}

fn dec<T: StrictDecode>(blob: &[u8]) -> Result<T, Error> {
    decode(blob).map_err(|e| Error::Internal {
        details: format!("corrupted RGB data: {e}"),
    })
}

fn collect_decoded<M, T>(
    rows: Result<Vec<M>, Error>,
    decode: impl Fn(M) -> Result<T, Error>,
) -> std::vec::IntoIter<Result<T, Error>> {
    match rows {
        Ok(rows) => rows.into_iter().map(decode).collect::<Vec<_>>().into_iter(),
        Err(e) => vec![Err(e)].into_iter(),
    }
}

fn alloc_kind_str(kind: AllocKind) -> &'static str {
    match kind {
        AllocKind::Fungible => "F",
        AllocKind::Structured => "S",
        AllocKind::Declarative => "R",
    }
}

fn alloc_kind_from_str(s: &str) -> Option<AllocKind> {
    match s {
        "F" => Some(AllocKind::Fungible),
        "S" => Some(AllocKind::Structured),
        "R" => Some(AllocKind::Declarative),
        _ => None,
    }
}

fn assignment_to_row(m: &DbAssignment) -> Result<AllocationRow, Error> {
    let kind = alloc_kind_from_str(&m.state_type).ok_or_else(|| Error::Internal {
        details: format!("corrupted RGB data: unknown state type {}", m.state_type),
    })?;
    let opid = dec::<OpId>(&m.opid)?;
    let opout = Opout::new(opid, AssignmentType::with(m.type_id), m.output_no);
    let seal = AllocSeal {
        txid: m.seal_txid.as_deref().map(dec::<RgbTxid>).transpose()?,
        vout: Vout::from_u32(m.seal_vout),
    };
    let bundle_id = m.bundle_id.as_deref().map(dec::<BundleId>).transpose()?;
    Ok(AllocationRow {
        kind,
        opout,
        seal,
        bundle_id,
        value: m.value_blob.clone(),
    })
}

fn global_state_to_row(m: &DbGlobalState) -> Result<GlobalStateRow, Error> {
    Ok(GlobalStateRow {
        opid: dec::<OpId>(&m.opid)?,
        index: m.out_index,
        nonce: m.nonce.parse().expect("DB should contain a valid nonce"),
        bundle_id: m.bundle_id.as_deref().map(dec::<BundleId>).transpose()?,
        transition_type: m.transition_type.map(TransitionType::with),
        value: dec::<RevealedData>(&m.value_blob)?,
    })
}

fn ord_columns(ord: WitnessOrd) -> OrdColumns {
    match ord {
        WitnessOrd::Mined(pos) => (
            ORD_MINED,
            Some(pos.height().get()),
            Some(pos.timestamp()),
            Some(match pos.layer1() {
                Layer1::Bitcoin => 0,
                Layer1::Liquid => 1,
            }),
        ),
        WitnessOrd::Tentative => (ORD_TENTATIVE, None, None, None),
        WitnessOrd::Ignored => (ORD_IGNORED, None, None, None),
        WitnessOrd::Archived => (ORD_ARCHIVED, None, None, None),
    }
}

fn ord_from_row(m: &DbWitnessOrd) -> Result<WitnessOrd, Error> {
    let corrupted = |what: &str| Error::Internal {
        details: format!("corrupted RGB data: {what}"),
    };
    match m.status {
        ORD_MINED => {
            let height = m
                .height
                .and_then(std::num::NonZeroU32::new)
                .ok_or_else(|| corrupted("mined WitnessOrd without a valid height"))?;
            let timestamp = m
                .timestamp
                .ok_or_else(|| corrupted("mined WitnessOrd without a timestamp"))?;
            let layer1 = match m.layer1 {
                Some(0) => Layer1::Bitcoin,
                Some(1) => Layer1::Liquid,
                _ => return Err(corrupted("mined WitnessOrd without a valid layer1")),
            };
            WitnessPos::with(layer1, height, timestamp)
                .map(WitnessOrd::Mined)
                .ok_or_else(|| corrupted("mined WitnessOrd with an invalid position"))
        }
        ORD_TENTATIVE => Ok(WitnessOrd::Tentative),
        ORD_IGNORED => Ok(WitnessOrd::Ignored),
        ORD_ARCHIVED => Ok(WitnessOrd::Archived),
        other => Err(corrupted(&format!("unknown WitnessOrd status {other}"))),
    }
}

fn outpoint_keys(outpoints: &BTreeSet<OutPoint>) -> Result<Vec<(Vec<u8>, u32)>, Error> {
    outpoints
        .iter()
        .map(|o| Ok((enc(&o.txid)?, o.vout)))
        .collect()
}

// match the wanted outpoints as `(txid = ? AND vout = ?) OR ...`, so that assignments sharing a
// TXID on other vouts are not returned by the query at all
fn outpoint_condition(
    txid_col: impl ColumnTrait,
    vout_col: impl ColumnTrait,
    keys: &[(Vec<u8>, u32)],
) -> Condition {
    keys.iter().fold(Condition::any(), |cond, (txid, vout)| {
        cond.add(
            Condition::all()
                .add(txid_col.eq(txid.clone()))
                .add(vout_col.eq(*vout)),
        )
    })
}

// private helpers for the `RgbStore` implementation below
impl RgbDb {
    fn get_genesis(&self, contract_id: &[u8]) -> Result<Option<DbGenesis>, Error> {
        Ok(RgbGenesis::find()
            .filter(rgb_genesis::Column::ContractId.eq(contract_id.to_vec()))
            .one(self.inner())?)
    }

    fn get_spend_edges_of(&self, opid: &[u8]) -> Result<Vec<DbOpInput>, Error> {
        Ok(RgbOpInput::find()
            .filter(rgb_op_input::Column::Opid.eq(opid.to_vec()))
            .all(self.inner())?)
    }

    fn get_schema(&self, schema_id: &[u8]) -> Result<Option<DbSchema>, Error> {
        Ok(RgbSchema::find()
            .filter(rgb_schema::Column::SchemaId.eq(schema_id.to_vec()))
            .one(self.inner())?)
    }

    fn get_witness(&self, txid: &[u8]) -> Result<Option<DbWitness>, Error> {
        Ok(RgbWitness::find()
            .filter(rgb_witness::Column::Txid.eq(txid.to_vec()))
            .one(self.inner())?)
    }

    fn assignments_at(
        &self,
        contract_id: Option<&[u8]>,
        outpoints: &BTreeSet<OutPoint>,
        visibility: Visibility,
    ) -> Result<Vec<DbAssignment>, Error> {
        let wanted = outpoint_keys(outpoints)?;
        let mut explicit = Vec::new();
        let mut on_witness = Vec::new();
        for chunk in wanted.chunks(OUTPOINT_CHUNK) {
            let mut query = RgbAssignment::find().filter(outpoint_condition(
                rgb_assignment::Column::SealTxid,
                rgb_assignment::Column::SealVout,
                chunk,
            ));
            if let Some(contract_id) = contract_id {
                query = query.filter(rgb_assignment::Column::ContractId.eq(contract_id.to_vec()));
            }
            explicit.extend(query.all(self.inner())?);

            let mut query = RgbAssignment::find()
                .select_only()
                .columns(
                    rgb_assignment::Column::iter()
                        .filter(|c| !matches!(c, rgb_assignment::Column::SealTxid)),
                )
                .column_as(rgb_bundle_witness::Column::Txid, "seal_txid")
                .join(
                    JoinType::InnerJoin,
                    rgb_assignment::Entity::belongs_to(rgb_bundle_witness::Entity)
                        .from(rgb_assignment::Column::BundleId)
                        .to(rgb_bundle_witness::Column::BundleId)
                        .into(),
                )
                .filter(rgb_assignment::Column::SealTxid.is_null())
                .filter(outpoint_condition(
                    rgb_bundle_witness::Column::Txid,
                    rgb_assignment::Column::SealVout,
                    chunk,
                ));
            if let Some(contract_id) = contract_id {
                query = query.filter(rgb_assignment::Column::ContractId.eq(contract_id.to_vec()));
            }
            if visibility == Visibility::Valid {
                query = query
                    .join(
                        JoinType::InnerJoin,
                        rgb_bundle_witness::Entity::belongs_to(rgb_witness_ord::Entity)
                            .from(rgb_bundle_witness::Column::Txid)
                            .to(rgb_witness_ord::Column::Txid)
                            .into(),
                    )
                    .filter(rgb_witness_ord::Column::Status.ne(ORD_ARCHIVED));
            }
            on_witness.extend(query.all(self.inner())?);
        }
        let mut out = self.visible_assignments(explicit, visibility)?;
        out.extend(self.assignments_of_valid_ops(on_witness, visibility)?);
        Ok(out)
    }

    /// The bundles, among the provided ones, having at least one witness that is not archived.
    fn valid_bundles(&self, bundle_ids: &BTreeSet<BundleId>) -> Result<BTreeSet<BundleId>, Error> {
        let keys: Vec<Vec<u8>> = bundle_ids.iter().map(enc).collect::<Result<_, Error>>()?;
        let mut out = BTreeSet::new();
        for chunk in keys.chunks(QUERY_CHUNK) {
            for bundle_id in RgbBundleWitness::find()
                .join(
                    JoinType::InnerJoin,
                    rgb_bundle_witness::Entity::belongs_to(rgb_witness_ord::Entity)
                        .from(rgb_bundle_witness::Column::Txid)
                        .to(rgb_witness_ord::Column::Txid)
                        .into(),
                )
                .filter(rgb_bundle_witness::Column::BundleId.is_in(chunk.to_vec()))
                .filter(rgb_witness_ord::Column::Status.ne(ORD_ARCHIVED))
                .select_only()
                .column(rgb_bundle_witness::Column::BundleId)
                .distinct()
                .into_tuple::<Vec<u8>>()
                .all(self.inner())?
            {
                out.insert(dec::<BundleId>(&bundle_id)?);
            }
        }
        Ok(out)
    }

    fn invalid_ops_among(&self, opids: &BTreeSet<OpId>) -> Result<BTreeSet<OpId>, Error> {
        let keys: Vec<Vec<u8>> = opids.iter().map(enc).collect::<Result<_, Error>>()?;
        let mut out = BTreeSet::new();
        for chunk in keys.chunks(QUERY_CHUNK) {
            for row in RgbInvalidOp::find()
                .filter(rgb_invalid_op::Column::Opid.is_in(chunk.to_vec()))
                .all(self.inner())?
            {
                out.insert(dec::<OpId>(&row.opid)?);
            }
        }
        Ok(out)
    }

    fn visible_assignments(
        &self,
        rows: Vec<DbAssignment>,
        visibility: Visibility,
    ) -> Result<Vec<DbAssignment>, Error> {
        if visibility == Visibility::All {
            return Ok(rows);
        }
        let mut bundles = BTreeSet::new();
        let mut opids = BTreeSet::new();
        for m in &rows {
            if let Some(b) = &m.bundle_id {
                bundles.insert(dec::<BundleId>(b)?);
            }
            opids.insert(dec::<OpId>(&m.opid)?);
        }
        let valid_bundles = self.valid_bundles(&bundles)?;
        let invalid_ops = self.invalid_ops_among(&opids)?;
        let mut out = Vec::with_capacity(rows.len());
        for m in rows {
            let bundle_ok = match &m.bundle_id {
                None => true,
                Some(b) => valid_bundles.contains(&dec::<BundleId>(b)?),
            };
            if bundle_ok && !invalid_ops.contains(&dec::<OpId>(&m.opid)?) {
                out.push(m);
            }
        }
        Ok(out)
    }

    /// [`Self::visible_assignments`] for the rows whose witness has already been checked by the
    /// query returning them, leaving only their operations to be.
    fn assignments_of_valid_ops(
        &self,
        rows: Vec<DbAssignment>,
        visibility: Visibility,
    ) -> Result<Vec<DbAssignment>, Error> {
        if visibility == Visibility::All {
            return Ok(rows);
        }
        let opids = rows
            .iter()
            .map(|m| dec::<OpId>(&m.opid))
            .collect::<Result<BTreeSet<_>, Error>>()?;
        let invalid_ops = self.invalid_ops_among(&opids)?;
        let mut out = Vec::with_capacity(rows.len());
        for m in rows {
            if !invalid_ops.contains(&dec::<OpId>(&m.opid)?) {
                out.push(m);
            }
        }
        Ok(out)
    }
}

impl RgbStore for RgbDb {
    type Error = Error;

    // ----- transaction control ------------------------------------------------
    // a write transaction is a savepoint of the wallet database

    fn begin(&self, mode: TxMode) -> Result<TxBegin, Error> {
        if self.tx.get().is_some() {
            return Ok(TxBegin::AlreadyOpen);
        }
        let write = matches!(mode, TxMode::Write);
        if write {
            self.db.open_savepoint()?;
        }
        self.tx.set(Some(write));
        Ok(TxBegin::Opened)
    }
    fn commit(&self) -> Result<(), Error> {
        if self.tx.take() == Some(true) {
            self.db.release_savepoint()?;
        }
        Ok(())
    }
    fn rollback(&self) {
        if self.tx.take() == Some(true) {
            self.db.rollback_savepoint();
        }
    }

    // ----- schema definitions --------------------------------------------------

    fn schema(&self, schema_id: SchemaId) -> Result<Option<Schema>, Error> {
        match self.get_schema(&enc(&schema_id)?)? {
            Some(row) => Ok(Some(dec(&row.schema_blob)?)),
            None => Ok(None),
        }
    }

    fn put_schema(&mut self, schema: &Schema) -> Result<(), Error> {
        RgbSchema::insert(DbSchemaActMod {
            schema_id: ActiveValue::Set(enc(&schema.schema_id())?),
            schema_blob: ActiveValue::Set(enc(schema)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(rgb_schema::Column::SchemaId)
                .do_nothing()
                .to_owned(),
        )
        .try_insert()
        .exec(self.inner())?;
        Ok(())
    }

    fn schemata(&self) -> impl Iterator<Item = Result<Schema, Error>> + '_ {
        collect_decoded(
            RgbSchema::find().all(self.inner()).map_err(Error::from),
            |m| dec(&m.schema_blob),
        )
    }

    // ----- type libraries / AluVM libraries -----------------------------------

    fn type_libs(&self, schema_id: SchemaId) -> Result<BTreeMap<TypeLibId, TypeLib>, Error> {
        let mut libs = BTreeMap::new();
        let schema_id = enc(&schema_id)?;
        let type_lib_ids: Vec<Vec<u8>> = RgbSchemaTypeLib::find()
            .filter(rgb_schema_type_lib::Column::SchemaId.eq(schema_id))
            .all(self.inner())?
            .into_iter()
            .map(|l| l.type_lib_id)
            .collect();
        if !type_lib_ids.is_empty() {
            for row in RgbTypeLib::find()
                .filter(rgb_type_lib::Column::TypeLibId.is_in(type_lib_ids))
                .all(self.inner())?
            {
                libs.insert(
                    dec::<TypeLibId>(&row.type_lib_id)?,
                    dec::<TypeLib>(&row.type_lib_blob)?,
                );
            }
        }
        Ok(libs)
    }

    fn put_type_lib(&mut self, schema_id: SchemaId, type_lib: &TypeLib) -> Result<(), Error> {
        let type_lib_id = enc(&type_lib.id())?;
        RgbTypeLib::insert(DbTypeLibActMod {
            type_lib_id: ActiveValue::Set(type_lib_id.clone()),
            type_lib_blob: ActiveValue::Set(enc(type_lib)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(rgb_type_lib::Column::TypeLibId)
                .do_nothing()
                .to_owned(),
        )
        .try_insert()
        .exec(self.inner())?;
        RgbSchemaTypeLib::insert(DbSchemaTypeLibActMod {
            schema_id: ActiveValue::Set(enc(&schema_id)?),
            type_lib_id: ActiveValue::Set(type_lib_id),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::columns([
                rgb_schema_type_lib::Column::SchemaId,
                rgb_schema_type_lib::Column::TypeLibId,
            ])
            .do_nothing()
            .to_owned(),
        )
        .try_insert()
        .exec(self.inner())?;
        Ok(())
    }

    fn aluvm_lib(&self, aluvm_lib_id: LibId) -> Result<Option<Lib>, Error> {
        match RgbAluvmLib::find()
            .filter(rgb_aluvm_lib::Column::AluvmLibId.eq(enc(&aluvm_lib_id)?))
            .one(self.inner())?
        {
            Some(row) => Ok(Some(dec(&row.aluvm_lib_blob)?)),
            None => Ok(None),
        }
    }

    fn put_aluvm_lib(&mut self, aluvm_lib: &Lib) -> Result<(), Error> {
        RgbAluvmLib::insert(DbAluvmLibActMod {
            aluvm_lib_id: ActiveValue::Set(enc(&aluvm_lib.id())?),
            aluvm_lib_blob: ActiveValue::Set(enc(aluvm_lib)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(rgb_aluvm_lib::Column::AluvmLibId)
                .do_nothing()
                .to_owned(),
        )
        .try_insert()
        .exec(self.inner())?;
        Ok(())
    }

    // ----- contracts (genesis) ------------------------------------------------

    fn genesis(&self, contract_id: ContractId) -> Result<Option<Genesis>, Error> {
        match self.get_genesis(&enc(&contract_id)?)? {
            Some(row) => Ok(Some(dec(&row.genesis_blob)?)),
            None => Ok(None),
        }
    }

    fn put_genesis(&mut self, genesis: &Genesis) -> Result<(), Error> {
        RgbGenesis::insert(DbGenesisActMod {
            contract_id: ActiveValue::Set(enc(&genesis.contract_id())?),
            schema_id: ActiveValue::Set(enc(&genesis.schema_id)?),
            genesis_blob: ActiveValue::Set(enc(genesis)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(rgb_genesis::Column::ContractId)
                .update_columns([
                    rgb_genesis::Column::SchemaId,
                    rgb_genesis::Column::GenesisBlob,
                ])
                .to_owned(),
        )
        .exec(self.inner())?;
        Ok(())
    }

    fn geneses(&self) -> impl Iterator<Item = Result<Genesis, Error>> + '_ {
        collect_decoded(
            RgbGenesis::find().all(self.inner()).map_err(Error::from),
            |m| dec(&m.genesis_blob),
        )
    }

    fn contract_schema(&self, contract_id: ContractId) -> Result<Option<Schema>, Error> {
        let Some(genesis) = self.get_genesis(&enc(&contract_id)?)? else {
            return Ok(None);
        };
        match self.get_schema(&genesis.schema_id)? {
            Some(row) => Ok(Some(dec(&row.schema_blob)?)),
            None => Ok(None),
        }
    }

    // ----- bundles / witnesses / secret seals ---------------------------------

    fn bundle(&self, bundle_id: BundleId) -> Result<Option<TransitionBundle>, Error> {
        match RgbBundle::find()
            .filter(rgb_bundle::Column::BundleId.eq(enc(&bundle_id)?))
            .one(self.inner())?
        {
            Some(row) => Ok(Some(dec(&row.bundle_blob)?)),
            None => Ok(None),
        }
    }

    fn put_bundle(&mut self, bundle: &TransitionBundle) -> Result<(), Error> {
        RgbBundle::insert(DbBundleActMod {
            bundle_id: ActiveValue::Set(enc(&bundle.bundle_id())?),
            bundle_blob: ActiveValue::Set(enc(bundle)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(rgb_bundle::Column::BundleId)
                .update_column(rgb_bundle::Column::BundleBlob)
                .to_owned(),
        )
        .exec(self.inner())?;
        Ok(())
    }

    fn witness(&self, txid: RgbTxid) -> Result<Option<SealWitness>, Error> {
        match self.get_witness(&enc(&txid)?)? {
            Some(row) => Ok(Some(SealWitness {
                tx: dec(&row.tx_blob)?,
                mpc_merkle_block: dec(&row.mpc_merkle_block_blob)?,
                dbc_proof: dec(&row.dbc_proof_blob)?,
                spv_proof: row.spv_proof_blob.as_deref().map(dec).transpose()?,
            })),
            None => Ok(None),
        }
    }

    fn put_witness(&mut self, witness: &SealWitness) -> Result<(), Error> {
        RgbWitness::insert(DbWitnessActMod {
            txid: ActiveValue::Set(enc(&witness.witness_id())?),
            tx_blob: ActiveValue::Set(enc(&witness.tx)?),
            mpc_merkle_block_blob: ActiveValue::Set(enc(&witness.mpc_merkle_block)?),
            dbc_proof_blob: ActiveValue::Set(enc(&witness.dbc_proof)?),
            spv_proof_blob: ActiveValue::Set(witness.spv_proof.as_ref().map(enc).transpose()?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(rgb_witness::Column::Txid)
                .update_columns([
                    rgb_witness::Column::TxBlob,
                    rgb_witness::Column::MpcMerkleBlockBlob,
                    rgb_witness::Column::DbcProofBlob,
                    rgb_witness::Column::SpvProofBlob,
                ])
                .to_owned(),
        )
        .exec(self.inner())?;
        Ok(())
    }

    fn witness_tx(&self, txid: RgbTxid) -> Result<Option<bdk_wallet::bitcoin::Transaction>, Error> {
        match self.get_witness(&enc(&txid)?)? {
            Some(row) => Ok(Some(dec(&row.tx_blob)?)),
            None => Ok(None),
        }
    }

    fn witness_spv_proof(&self, txid: RgbTxid) -> Result<Option<SpvProof>, Error> {
        match self.get_witness(&enc(&txid)?)? {
            Some(row) => row.spv_proof_blob.as_deref().map(dec).transpose(),
            None => Ok(None),
        }
    }

    fn set_witness_spv_proof(
        &mut self,
        txid: RgbTxid,
        spv_proof: Option<&SpvProof>,
    ) -> Result<bool, Error> {
        let txid = enc(&txid)?;
        let Some(row) = self.get_witness(&txid)? else {
            return Ok(false);
        };
        let spv_proof: Option<Vec<u8>> = spv_proof.map(enc).transpose()?;
        if row.spv_proof_blob == spv_proof {
            return Ok(false);
        }
        Ok(RgbWitness::update_many()
            .col_expr(rgb_witness::Column::SpvProofBlob, Expr::value(spv_proof))
            .filter(rgb_witness::Column::Txid.eq(txid))
            .exec(self.inner())?
            .rows_affected
            > 0)
    }

    fn seal_of_secret(&self, secret_seal: SecretSeal) -> Result<Option<GraphSeal>, Error> {
        match RgbSecretSeal::find()
            .filter(rgb_secret_seal::Column::SecretSeal.eq(enc(&secret_seal)?))
            .one(self.inner())?
        {
            Some(row) => Ok(Some(dec(&row.graph_seal_blob)?)),
            None => Ok(None),
        }
    }

    fn put_secret_seal(
        &mut self,
        graph_seal: &GraphSeal,
        secret_seal: SecretSeal,
    ) -> Result<(), Error> {
        RgbSecretSeal::insert(DbSecretSealActMod {
            secret_seal: ActiveValue::Set(enc(&secret_seal)?),
            graph_seal_blob: ActiveValue::Set(enc(graph_seal)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(rgb_secret_seal::Column::SecretSeal)
                .do_nothing()
                .to_owned(),
        )
        .try_insert()
        .exec(self.inner())?;
        Ok(())
    }

    // ----- global state -------------------------------------------------------

    fn globals(
        &self,
        contract_id: ContractId,
        type_id: GlobalStateType,
        visibility: Visibility,
    ) -> Result<Vec<GlobalStateRow>, Error> {
        let rows = RgbGlobalState::find()
            .filter(rgb_global_state::Column::ContractId.eq(enc(&contract_id)?))
            .filter(rgb_global_state::Column::TypeId.eq(type_id.into_inner()))
            .all(self.inner())?;
        let valid_bundles = match visibility {
            Visibility::All => None,
            Visibility::Valid => {
                let mut bundles = BTreeSet::new();
                for m in &rows {
                    if let Some(b) = &m.bundle_id {
                        bundles.insert(dec::<BundleId>(b)?);
                    }
                }
                Some(self.valid_bundles(&bundles)?)
            }
        };
        let mut out = Vec::with_capacity(rows.len());
        for m in &rows {
            let row = global_state_to_row(m)?;
            if let Some(valid) = &valid_bundles
                && let Some(bundle_id) = row.bundle_id
                && !valid.contains(&bundle_id)
            {
                continue;
            }
            out.push(row);
        }
        Ok(out)
    }

    fn put_global(&mut self, global_state: GlobalStateWrite<'_>) -> Result<(), Error> {
        RgbGlobalState::insert(DbGlobalStateActMod {
            contract_id: ActiveValue::Set(enc(&global_state.contract_id)?),
            type_id: ActiveValue::Set(global_state.type_id.into_inner()),
            opid: ActiveValue::Set(enc(&global_state.opid)?),
            out_index: ActiveValue::Set(global_state.index),
            nonce: ActiveValue::Set(global_state.nonce.to_string()),
            bundle_id: ActiveValue::Set(global_state.bundle_id.map(|b| enc(&b)).transpose()?),
            transition_type: ActiveValue::Set(global_state.transition_type.map(|t| t.into_inner())),
            value_blob: ActiveValue::Set(enc(global_state.value)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::columns([
                rgb_global_state::Column::ContractId,
                rgb_global_state::Column::TypeId,
                rgb_global_state::Column::Opid,
                rgb_global_state::Column::OutIndex,
            ])
            .do_nothing()
            .to_owned(),
        )
        .try_insert()
        .exec(self.inner())?;
        Ok(())
    }

    // ----- allocations (owned state) ------------------------------------------

    fn allocations(
        &self,
        contract_id: ContractId,
        filter: AllocationFilter<'_>,
    ) -> Result<Vec<AllocationRow>, Error> {
        let cid = enc(&contract_id)?;
        let rows = match filter.outpoints {
            None => {
                let mut query = RgbAssignment::find()
                    .filter(rgb_assignment::Column::ContractId.eq(cid.clone()));
                if let Some(state_type) = filter.kind.map(alloc_kind_str) {
                    query = query.filter(rgb_assignment::Column::StateType.eq(state_type));
                }
                if let Some(type_id) = filter.type_id {
                    query = query.filter(rgb_assignment::Column::TypeId.eq(type_id.into_inner()));
                }
                let rows = query.all(self.inner())?;
                self.visible_assignments(rows, filter.visibility)?
            }
            Some(outpoints) if outpoints.is_empty() => return Ok(vec![]),
            Some(outpoints) => self
                .assignments_at(Some(&cid), outpoints, filter.visibility)?
                .into_iter()
                .filter(|m| {
                    filter
                        .kind
                        .is_none_or(|k| m.state_type == alloc_kind_str(k))
                        && filter.type_id.is_none_or(|t| m.type_id == t.into_inner())
                })
                .collect(),
        };
        rows.iter().map(assignment_to_row).collect()
    }

    fn all_allocations_at_outpoints(
        &self,
        outpoints: &BTreeSet<OutPoint>,
        visibility: Visibility,
    ) -> Result<Vec<(ContractId, AllocationRow)>, Error> {
        if outpoints.is_empty() {
            return Ok(vec![]);
        }
        self.assignments_at(None, outpoints, visibility)?
            .iter()
            .map(|m| Ok((dec::<ContractId>(&m.contract_id)?, assignment_to_row(m)?)))
            .collect()
    }

    fn put_allocation(&mut self, allocation: AllocationWrite<'_>) -> Result<(), Error> {
        RgbAssignment::insert(DbAssignmentActMod {
            contract_id: ActiveValue::Set(enc(&allocation.contract_id)?),
            state_type: ActiveValue::Set(alloc_kind_str(allocation.kind).to_string()),
            type_id: ActiveValue::Set(allocation.opout.ty.into_inner()),
            opid: ActiveValue::Set(enc(&allocation.opout.op)?),
            output_no: ActiveValue::Set(allocation.opout.no),
            seal_txid: ActiveValue::Set(allocation.seal.txid.as_ref().map(enc).transpose()?),
            seal_vout: ActiveValue::Set(allocation.seal.vout.to_u32()),
            bundle_id: ActiveValue::Set(allocation.bundle_id.map(|b| enc(&b)).transpose()?),
            value_blob: ActiveValue::Set(allocation.value.to_vec()),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::columns([
                rgb_assignment::Column::ContractId,
                rgb_assignment::Column::Opid,
                rgb_assignment::Column::TypeId,
                rgb_assignment::Column::OutputNo,
            ])
            .do_nothing()
            .to_owned(),
        )
        .try_insert()
        .exec(self.inner())?;
        Ok(())
    }

    // ----- WitnessOrd / invalid ops -------------------------------------------

    fn witness_ord(&self, txid: RgbTxid) -> Result<Option<WitnessOrd>, Error> {
        Ok(self.witness_ords(&BTreeSet::from([txid]))?.remove(&txid))
    }

    fn witness_ords(
        &self,
        txids: &BTreeSet<RgbTxid>,
    ) -> Result<BTreeMap<RgbTxid, WitnessOrd>, Error> {
        let keys: Vec<Vec<u8>> = txids.iter().map(enc).collect::<Result<_, Error>>()?;
        let mut ords = BTreeMap::new();
        for chunk in keys.chunks(QUERY_CHUNK) {
            for row in RgbWitnessOrd::find()
                .filter(rgb_witness_ord::Column::Txid.is_in(chunk.to_vec()))
                .all(self.inner())?
            {
                ords.insert(dec::<RgbTxid>(&row.txid)?, ord_from_row(&row)?);
            }
        }
        Ok(ords)
    }

    fn witness_ords_to_refresh(
        &self,
        min_height: std::num::NonZeroU32,
    ) -> Result<BTreeSet<RgbTxid>, Error> {
        let mut out = BTreeSet::new();
        for row in RgbWitnessOrd::find()
            .filter(
                Condition::any()
                    .add(
                        Condition::all()
                            .add(rgb_witness_ord::Column::Status.eq(ORD_MINED))
                            .add(rgb_witness_ord::Column::Height.gte(min_height.get())),
                    )
                    .add(rgb_witness_ord::Column::Status.is_in(vec![ORD_TENTATIVE, ORD_ARCHIVED])),
            )
            .all(self.inner())?
        {
            out.insert(dec::<RgbTxid>(&row.txid)?);
        }
        Ok(out)
    }

    fn all_witness_ords(&self) -> Result<BTreeMap<RgbTxid, WitnessOrd>, Error> {
        let mut ords = BTreeMap::new();
        for row in RgbWitnessOrd::find().all(self.inner())? {
            ords.insert(dec::<RgbTxid>(&row.txid)?, ord_from_row(&row)?);
        }
        Ok(ords)
    }

    fn put_witness_ord(&mut self, txid: RgbTxid, ord: WitnessOrd) -> Result<(), Error> {
        let (status, height, timestamp, layer1) = ord_columns(ord);
        RgbWitnessOrd::insert(DbWitnessOrdActMod {
            txid: ActiveValue::Set(enc(&txid)?),
            status: ActiveValue::Set(status),
            height: ActiveValue::Set(height),
            timestamp: ActiveValue::Set(timestamp),
            layer1: ActiveValue::Set(layer1),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(rgb_witness_ord::Column::Txid)
                .update_columns([
                    rgb_witness_ord::Column::Status,
                    rgb_witness_ord::Column::Height,
                    rgb_witness_ord::Column::Timestamp,
                    rgb_witness_ord::Column::Layer1,
                ])
                .to_owned(),
        )
        .exec(self.inner())?;
        Ok(())
    }

    fn all_invalid_ops(&self) -> Result<BTreeSet<OpId>, Error> {
        let mut ids = BTreeSet::new();
        for row in RgbInvalidOp::find().all(self.inner())? {
            ids.insert(dec::<OpId>(&row.opid)?);
        }
        Ok(ids)
    }

    fn set_op_validity(&mut self, opid: OpId, valid: bool) -> Result<(), Error> {
        let key = enc(&opid)?;
        if valid {
            RgbInvalidOp::delete_many()
                .filter(rgb_invalid_op::Column::Opid.eq(key))
                .exec(self.inner())?;
            Ok(())
        } else {
            RgbInvalidOp::insert(DbInvalidOpActMod {
                opid: ActiveValue::Set(key),
                ..Default::default()
            })
            .on_conflict(
                OnConflict::column(rgb_invalid_op::Column::Opid)
                    .do_nothing()
                    .to_owned(),
            )
            .try_insert()
            .exec(self.inner())?;
            Ok(())
        }
    }

    // ----- index: contract / bundle / op graph --------------------------------

    fn contract_registered(&self, contract_id: ContractId) -> Result<bool, Error> {
        Ok(self.get_genesis(&enc(&contract_id)?)?.is_some())
    }

    fn bundle_contract(&self, bundle_id: BundleId) -> Result<Option<ContractId>, Error> {
        match RgbBundleContract::find()
            .filter(rgb_bundle_contract::Column::BundleId.eq(enc(&bundle_id)?))
            .one(self.inner())?
        {
            Some(row) => Ok(Some(dec(&row.contract_id)?)),
            None => Ok(None),
        }
    }

    fn put_bundle_contract(
        &mut self,
        bundle_id: BundleId,
        contract_id: ContractId,
    ) -> Result<(), Error> {
        RgbBundleContract::insert(DbBundleContractActMod {
            bundle_id: ActiveValue::Set(enc(&bundle_id)?),
            contract_id: ActiveValue::Set(enc(&contract_id)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(rgb_bundle_contract::Column::BundleId)
                .update_column(rgb_bundle_contract::Column::ContractId)
                .to_owned(),
        )
        .exec(self.inner())?;
        Ok(())
    }

    fn bundle_witnesses(&self, bundle_id: BundleId) -> Result<BTreeSet<RgbTxid>, Error> {
        Ok(self
            .witnesses_of_bundles(&BTreeSet::from([bundle_id]))?
            .remove(&bundle_id)
            .unwrap_or_default())
    }

    fn witnesses_of_bundles(
        &self,
        bundle_ids: &BTreeSet<BundleId>,
    ) -> Result<BTreeMap<BundleId, BTreeSet<RgbTxid>>, Error> {
        let keys: Vec<Vec<u8>> = bundle_ids.iter().map(enc).collect::<Result<_, Error>>()?;
        let mut out: BTreeMap<BundleId, BTreeSet<RgbTxid>> = BTreeMap::new();
        for chunk in keys.chunks(QUERY_CHUNK) {
            for row in RgbBundleWitness::find()
                .filter(rgb_bundle_witness::Column::BundleId.is_in(chunk.to_vec()))
                .all(self.inner())?
            {
                out.entry(dec::<BundleId>(&row.bundle_id)?)
                    .or_default()
                    .insert(dec::<RgbTxid>(&row.txid)?);
            }
        }
        Ok(out)
    }

    fn bundles_of_witness(&self, txid: RgbTxid) -> Result<BTreeSet<BundleId>, Error> {
        let mut out = BTreeSet::new();
        for row in RgbBundleWitness::find()
            .filter(rgb_bundle_witness::Column::Txid.eq(enc(&txid)?))
            .all(self.inner())?
        {
            out.insert(dec::<BundleId>(&row.bundle_id)?);
        }
        Ok(out)
    }

    fn put_bundle_witness(&mut self, bundle_id: BundleId, txid: RgbTxid) -> Result<(), Error> {
        RgbBundleWitness::insert(DbBundleWitnessActMod {
            bundle_id: ActiveValue::Set(enc(&bundle_id)?),
            txid: ActiveValue::Set(enc(&txid)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::columns([
                rgb_bundle_witness::Column::BundleId,
                rgb_bundle_witness::Column::Txid,
            ])
            .do_nothing()
            .to_owned(),
        )
        .try_insert()
        .exec(self.inner())?;
        Ok(())
    }

    fn bundle_of_op(&self, opid: OpId) -> Result<Option<BundleId>, Error> {
        match RgbOpBundle::find()
            .filter(rgb_op_bundle::Column::Opid.eq(enc(&opid)?))
            .one(self.inner())?
        {
            Some(row) => Ok(Some(dec(&row.bundle_id)?)),
            None => Ok(None),
        }
    }

    fn ops_in_bundle(&self, bundle_id: BundleId) -> Result<BTreeSet<OpId>, Error> {
        let mut out = BTreeSet::new();
        for row in RgbOpBundle::find()
            .filter(rgb_op_bundle::Column::BundleId.eq(enc(&bundle_id)?))
            .all(self.inner())?
        {
            out.insert(dec::<OpId>(&row.opid)?);
        }
        Ok(out)
    }

    fn put_op_bundle(&mut self, opid: OpId, bundle_id: BundleId) -> Result<(), Error> {
        RgbOpBundle::insert(DbOpBundleActMod {
            opid: ActiveValue::Set(enc(&opid)?),
            bundle_id: ActiveValue::Set(enc(&bundle_id)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::column(rgb_op_bundle::Column::Opid)
                .do_nothing()
                .to_owned(),
        )
        .try_insert()
        .exec(self.inner())?;
        Ok(())
    }

    fn child_bundles_of_op(&self, opid: OpId) -> Result<BTreeSet<BundleId>, Error> {
        let mut out = BTreeSet::new();
        for row in self.get_spend_edges_of(&enc(&opid)?)? {
            out.insert(dec::<BundleId>(&row.child_bundle_id)?);
        }
        Ok(out)
    }

    fn child_ops_of_op(&self, opid: OpId) -> Result<BTreeSet<(OpId, BundleId)>, Error> {
        let mut out = BTreeSet::new();
        for row in self.get_spend_edges_of(&enc(&opid)?)? {
            out.insert((
                dec::<OpId>(&row.child_opid)?,
                dec::<BundleId>(&row.child_bundle_id)?,
            ));
        }
        Ok(out)
    }

    fn input_opouts_for_op(&self, opid: OpId) -> Result<BTreeSet<Opout>, Error> {
        let mut out = BTreeSet::new();
        for row in RgbOpInput::find()
            .filter(rgb_op_input::Column::ChildOpid.eq(enc(&opid)?))
            .all(self.inner())?
        {
            let op = dec::<OpId>(&row.opid)?;
            out.insert(Opout::new(
                op,
                AssignmentType::with(row.type_id),
                row.output_no,
            ));
        }
        Ok(out)
    }

    fn put_op_input(
        &mut self,
        spent_opout: Opout,
        child_opid: OpId,
        child_bundle_id: BundleId,
    ) -> Result<(), Error> {
        RgbOpInput::insert(DbOpInputActMod {
            opid: ActiveValue::Set(enc(&spent_opout.op)?),
            type_id: ActiveValue::Set(spent_opout.ty.into_inner()),
            output_no: ActiveValue::Set(spent_opout.no),
            child_opid: ActiveValue::Set(enc(&child_opid)?),
            child_bundle_id: ActiveValue::Set(enc(&child_bundle_id)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::columns([
                rgb_op_input::Column::Opid,
                rgb_op_input::Column::TypeId,
                rgb_op_input::Column::OutputNo,
                rgb_op_input::Column::ChildOpid,
            ])
            .do_nothing()
            .to_owned(),
        )
        .try_insert()
        .exec(self.inner())?;
        Ok(())
    }

    // ----- index: outpoint->opout and secret-seal->opout ------------------------

    fn opouts_at(
        &self,
        contract_id: ContractId,
        outpoints: &BTreeSet<OutPoint>,
    ) -> Result<BTreeMap<OutPoint, BTreeSet<Opout>>, Error> {
        let mut out = BTreeMap::<OutPoint, BTreeSet<Opout>>::new();
        if outpoints.is_empty() {
            return Ok(out);
        }
        let wanted = outpoint_keys(outpoints)?;
        let cid = enc(&contract_id)?;
        for chunk in wanted.chunks(OUTPOINT_CHUNK) {
            for row in RgbOutpointOpout::find()
                .filter(rgb_outpoint_opout::Column::ContractId.eq(cid.clone()))
                .filter(outpoint_condition(
                    rgb_outpoint_opout::Column::Txid,
                    rgb_outpoint_opout::Column::Vout,
                    chunk,
                ))
                .all(self.inner())?
            {
                let outpoint = OutPoint::new(dec::<RgbTxid>(&row.txid)?, row.vout);
                out.entry(outpoint)
                    .or_default()
                    .insert(dec::<Opout>(&row.opout)?);
            }
        }
        Ok(out)
    }

    fn contracts_assigning(
        &self,
        outpoints: &BTreeSet<OutPoint>,
    ) -> Result<BTreeSet<ContractId>, Error> {
        let mut out = BTreeSet::new();
        if outpoints.is_empty() {
            return Ok(out);
        }
        let wanted = outpoint_keys(outpoints)?;
        for chunk in wanted.chunks(OUTPOINT_CHUNK) {
            for row in RgbOutpointOpout::find()
                .filter(outpoint_condition(
                    rgb_outpoint_opout::Column::Txid,
                    rgb_outpoint_opout::Column::Vout,
                    chunk,
                ))
                .all(self.inner())?
            {
                out.insert(dec::<ContractId>(&row.contract_id)?);
            }
        }
        Ok(out)
    }

    fn put_outpoint_opout(
        &mut self,
        contract_id: ContractId,
        outpoint: OutPoint,
        opout: Opout,
    ) -> Result<(), Error> {
        RgbOutpointOpout::insert(DbOutpointOpoutActMod {
            contract_id: ActiveValue::Set(enc(&contract_id)?),
            txid: ActiveValue::Set(enc(&outpoint.txid)?),
            vout: ActiveValue::Set(outpoint.vout),
            opout: ActiveValue::Set(enc(&opout)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::columns([
                rgb_outpoint_opout::Column::ContractId,
                rgb_outpoint_opout::Column::Txid,
                rgb_outpoint_opout::Column::Vout,
                rgb_outpoint_opout::Column::Opout,
            ])
            .do_nothing()
            .to_owned(),
        )
        .try_insert()
        .exec(self.inner())?;
        Ok(())
    }

    fn opouts_by_secrets(
        &self,
        contract_id: ContractId,
        secret_seals: &BTreeSet<SecretSeal>,
    ) -> Result<BTreeSet<Opout>, Error> {
        let mut out = BTreeSet::new();
        if secret_seals.is_empty() {
            return Ok(out);
        }
        let cid = enc(&contract_id)?;
        let keys: Vec<Vec<u8>> = secret_seals.iter().map(enc).collect::<Result<_, Error>>()?;
        for chunk in keys.chunks(QUERY_CHUNK) {
            for row in RgbSecretSealOpout::find()
                .filter(rgb_secret_seal_opout::Column::ContractId.eq(cid.clone()))
                .filter(rgb_secret_seal_opout::Column::SecretSeal.is_in(chunk.to_vec()))
                .all(self.inner())?
            {
                out.insert(dec::<Opout>(&row.opout)?);
            }
        }
        Ok(out)
    }

    fn put_secret_opout(
        &mut self,
        contract_id: ContractId,
        secret_seal: SecretSeal,
        opout: Opout,
    ) -> Result<(), Error> {
        RgbSecretSealOpout::insert(DbSecretSealOpoutActMod {
            contract_id: ActiveValue::Set(enc(&contract_id)?),
            secret_seal: ActiveValue::Set(enc(&secret_seal)?),
            opout: ActiveValue::Set(enc(&opout)?),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::columns([
                rgb_secret_seal_opout::Column::ContractId,
                rgb_secret_seal_opout::Column::SecretSeal,
                rgb_secret_seal_opout::Column::Opout,
            ])
            .do_nothing()
            .to_owned(),
        )
        .try_insert()
        .exec(self.inner())?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rgbstd::rgbcore::{bitcoin::hashes::Hash, vm::WitnessPos};
    use rgbstd::{Layer1, OutputSeal, txout::BlindSeal};

    use super::*;

    fn new_store() -> RgbDb {
        RgbDb {
            db: Arc::new(RgbLibDatabase::new().unwrap()),
            tx: Default::default(),
        }
    }

    fn op(n: u8) -> OpId {
        OpId::copy_from_slice([n; 32]).unwrap()
    }

    fn bundle(n: u8) -> BundleId {
        BundleId::from([n; 32])
    }

    fn contract() -> ContractId {
        ContractId::copy_from_slice([9; 32]).unwrap()
    }

    fn txid(n: u8) -> Txid {
        Txid::from_byte_array([n; 32])
    }

    #[test]
    fn debug_hides_seal_blinding() {
        let mut store = new_store();
        let blinding = 8_675_309_123_456_789u64;
        let seal = GraphSeal::from(BlindSeal::with_blinding(
            rgbstd::txout::TxPtr::Txid(txid(3)),
            1u32,
            blinding,
        ));
        store.put_secret_seal(&seal, seal.conceal()).unwrap();
        assert_eq!(store.begin(TxMode::Write), Ok(TxBegin::Opened));
        assert!(!format!("{store:?}").contains(&blinding.to_string()));
    }

    fn opout(n: u8) -> Opout {
        Opout::new(op(n), AssignmentType::with(4000), 0)
    }

    fn alloc(n: u8, seal: AllocSeal, bundle_id: Option<BundleId>) -> AllocationWrite<'static> {
        AllocationWrite {
            contract_id: contract(),
            kind: AllocKind::Fungible,
            opout: opout(n),
            seal,
            bundle_id,
            value: &[1, 2, 3],
        }
    }

    fn at(outpoint: OutPoint) -> BTreeSet<OutPoint> {
        BTreeSet::from([outpoint])
    }

    // An invalid op is revalidatable while a witness of its bundle is valid and no op it spends
    // from is invalid.
    #[test]
    fn revalidatable_ops_follow_witnesses_and_parents() {
        let mut store = new_store();
        // the parent in bundle 1, two children that spend it in bundles 2 and 3
        let (parent, child, archived) = (op(1), op(2), op(3));
        for (opid, n) in [(parent, 1), (child, 2), (archived, 3)] {
            store.put_op_bundle(opid, bundle(n)).unwrap();
            store.set_op_validity(opid, false).unwrap();
        }
        for opid in [child, archived] {
            let bundle_id = store.bundle_of_op(opid).unwrap().unwrap();
            store.put_op_input(opout(1), opid, bundle_id).unwrap();
        }
        // a valid op in the parent bundle, and an invalid op with no bundle
        store.put_op_bundle(op(4), bundle(1)).unwrap();
        store.set_op_validity(op(5), false).unwrap();
        assert!(store.revalidatable_ops().unwrap().is_empty());

        // witnesses with no ord, then archived, are not valid
        for (n, txid_n) in [(1, 1), (1, 4), (2, 2), (3, 3)] {
            store.put_bundle_witness(bundle(n), txid(txid_n)).unwrap();
        }
        assert!(store.revalidatable_ops().unwrap().is_empty());
        for n in 1..=4 {
            store
                .put_witness_ord(txid(n), WitnessOrd::Archived)
                .unwrap();
        }
        assert!(store.revalidatable_ops().unwrap().is_empty());

        // the second witness of the parent bundle is enough, and the children wait for the parent
        for n in [2, 4] {
            store
                .put_witness_ord(txid(n), WitnessOrd::Tentative)
                .unwrap();
        }
        assert_eq!(
            store.revalidatable_ops().unwrap(),
            BTreeMap::from([(parent, bundle(1))])
        );

        // with the parent valid, only the child with a valid witness is listed
        store.set_op_validity(parent, true).unwrap();
        assert_eq!(
            store.revalidatable_ops().unwrap(),
            BTreeMap::from([(child, bundle(2))])
        );
        store.set_op_validity(child, true).unwrap();
        assert!(store.revalidatable_ops().unwrap().is_empty());
    }

    #[test]
    fn rollback_restores_tables_and_nested_begin_is_refused() {
        let mut store = new_store();
        store
            .put_witness_ord(txid(1), WitnessOrd::Tentative)
            .unwrap();

        assert_eq!(store.begin(TxMode::Write), Ok(TxBegin::Opened));
        assert_eq!(store.begin(TxMode::Write), Ok(TxBegin::AlreadyOpen));
        store
            .put_witness_ord(txid(2), WitnessOrd::Tentative)
            .unwrap();
        store.rollback();
        assert_eq!(store.all_witness_ords().unwrap().len(), 1);

        assert_eq!(store.begin(TxMode::Write), Ok(TxBegin::Opened));
        store
            .put_witness_ord(txid(2), WitnessOrd::Tentative)
            .unwrap();
        store.commit().unwrap();
        store.rollback();
        assert_eq!(store.all_witness_ords().unwrap().len(), 2);
    }

    #[test]
    fn witness_seal_resolves_to_the_queried_outpoint_while_visible() {
        let mut store = new_store();
        let witness = txid(7);
        store
            .put_allocation(alloc(1, AllocSeal::witness_vout(1u32), Some(bundle(1))))
            .unwrap();
        let explicit = OutPoint::new(txid(8), 0);
        store
            .put_allocation(alloc(
                2,
                AllocSeal::explicit(OutputSeal::with(txid(8), 0u32)),
                Some(bundle(1)),
            ))
            .unwrap();
        let ty = GlobalStateType::with(2000);
        let value = RevealedData::default();
        store
            .put_global(GlobalStateWrite {
                contract_id: contract(),
                type_id: ty,
                opid: op(1),
                index: 0,
                nonce: 0,
                bundle_id: Some(bundle(1)),
                transition_type: Some(rgbstd::TransitionType::with(10000)),
                value: &value,
            })
            .unwrap();
        store.put_bundle_witness(bundle(1), witness).unwrap();
        let outpoint = OutPoint::new(witness, 1);
        let filter = AllocationFilter::all(Visibility::Valid);
        let outpoints = at(outpoint);
        let explicits = at(explicit);
        let globals = |store: &RgbDb, v| store.globals(contract(), ty, v).unwrap().len();

        // no witness ord yet: not visible
        let rows = store
            .allocations(contract(), filter.at(&outpoints))
            .unwrap();
        assert!(rows.is_empty());
        assert!(
            store
                .allocations(contract(), filter.at(&explicits))
                .unwrap()
                .is_empty()
        );
        assert!(store.allocations(contract(), filter).unwrap().is_empty());
        assert_eq!(globals(&store, Visibility::Valid), 0);
        assert_eq!(globals(&store, Visibility::All), 1);

        store
            .put_witness_ord(witness, WitnessOrd::Tentative)
            .unwrap();
        let rows = store
            .allocations(contract(), filter.at(&outpoints))
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].seal,
            AllocSeal::explicit(OutputSeal::with(witness, 1u32))
        );
        let all = store
            .all_allocations_at_outpoints(&outpoints, Visibility::Valid)
            .unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].0, contract());
        assert_eq!(store.allocations(contract(), filter).unwrap().len(), 2);
        let rows = store
            .allocations(contract(), filter.at(&explicits))
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].opout, opout(2));
        assert_eq!(globals(&store, Visibility::Valid), 1);

        // another vout of the witness holds nothing
        let other = at(OutPoint::new(witness, 0));
        assert!(
            store
                .allocations(contract(), filter.at(&other))
                .unwrap()
                .is_empty()
        );

        // an invalid op and an archived witness hide the row, with and without outpoints
        let hidden = AllocationFilter::all(Visibility::All);
        store.set_op_validity(op(1), false).unwrap();
        assert!(
            store
                .allocations(contract(), filter.at(&outpoints))
                .unwrap()
                .is_empty()
        );
        let rows = store.allocations(contract(), filter).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].opout, opout(2));
        assert_eq!(store.allocations(contract(), hidden).unwrap().len(), 2);
        // an invalid op does not hide its globals
        assert_eq!(globals(&store, Visibility::Valid), 1);
        store.set_op_validity(op(2), false).unwrap();
        assert!(
            store
                .allocations(contract(), filter.at(&explicits))
                .unwrap()
                .is_empty()
        );
        store.set_op_validity(op(1), true).unwrap();
        store.set_op_validity(op(2), true).unwrap();
        store
            .put_witness_ord(witness, WitnessOrd::Archived)
            .unwrap();
        assert!(
            store
                .allocations(contract(), filter.at(&outpoints))
                .unwrap()
                .is_empty()
        );
        assert!(store.allocations(contract(), filter).unwrap().is_empty());
        assert!(
            store
                .allocations(contract(), filter.at(&explicits))
                .unwrap()
                .is_empty()
        );
        assert_eq!(globals(&store, Visibility::Valid), 0);
        assert_eq!(globals(&store, Visibility::All), 1);
        assert_eq!(store.allocations(contract(), hidden).unwrap().len(), 2);
        assert_eq!(
            store
                .allocations(contract(), hidden.at(&explicits))
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            store
                .allocations(contract(), hidden.at(&outpoints))
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn rows_survive_encoding() {
        let mut store = new_store();
        let explicit = OutPoint::new(txid(3), 2);
        store
            .put_allocation(alloc(
                1,
                AllocSeal::explicit(OutputSeal::with(txid(3), 2u32)),
                None,
            ))
            .unwrap();
        store
            .put_allocation(alloc(2, AllocSeal::witness_vout(0u32), Some(bundle(1))))
            .unwrap();
        store.put_bundle_witness(bundle(1), txid(4)).unwrap();
        store.put_bundle_contract(bundle(1), contract()).unwrap();
        store.put_op_bundle(op(2), bundle(1)).unwrap();
        store.put_op_input(opout(1), op(2), bundle(1)).unwrap();
        store
            .put_outpoint_opout(contract(), explicit, opout(1))
            .unwrap();
        let pos = WitnessPos::with(Layer1::Bitcoin, NonZeroU32::new(10).unwrap(), 1_700_000_000);
        store
            .put_witness_ord(txid(4), WitnessOrd::Mined(pos.unwrap()))
            .unwrap();
        store.put_witness_ord(txid(5), WitnessOrd::Ignored).unwrap();
        store
            .put_witness_ord(txid(6), WitnessOrd::Tentative)
            .unwrap();
        store
            .put_witness_ord(txid(7), WitnessOrd::Archived)
            .unwrap();
        let below = WitnessPos::with(Layer1::Bitcoin, NonZeroU32::new(9).unwrap(), 1_700_000_000);
        store
            .put_witness_ord(txid(8), WitnessOrd::Mined(below.unwrap()))
            .unwrap();
        store.set_op_validity(op(9), false).unwrap();
        let graph_seal = GraphSeal::from(BlindSeal::with_blinding(
            rgbstd::txout::TxPtr::WitnessTx,
            0u32,
            42,
        ));
        store
            .put_secret_seal(&graph_seal, graph_seal.conceal())
            .unwrap();
        store
            .put_secret_opout(contract(), graph_seal.conceal(), opout(2))
            .unwrap();

        let bytes = store.db.image().unwrap();
        let restored = RgbDb {
            db: Arc::new(RgbLibDatabase::from_image(&bytes).unwrap()),
            tx: Default::default(),
        };
        assert_eq!(restored.db.dump(), store.db.dump());

        assert_eq!(
            restored.all_witness_ords().unwrap(),
            store.all_witness_ords().unwrap()
        );
        assert_eq!(
            restored
                .witness_ords_to_refresh(NonZeroU32::new(10).unwrap())
                .unwrap(),
            BTreeSet::from([txid(4), txid(6), txid(7)])
        );
        assert_eq!(restored.all_invalid_ops().unwrap(), BTreeSet::from([op(9)]));
        assert_eq!(
            restored.bundle_witnesses(bundle(1)).unwrap(),
            BTreeSet::from([txid(4)])
        );
        assert_eq!(
            restored.bundle_contract(bundle(1)).unwrap(),
            Some(contract())
        );
        assert_eq!(restored.bundle_of_op(op(2)).unwrap(), Some(bundle(1)));
        assert_eq!(
            restored.child_ops_of_op(op(1)).unwrap(),
            BTreeSet::from([(op(2), bundle(1))])
        );
        assert_eq!(
            restored.opouts_at(contract(), &at(explicit)).unwrap()[&explicit],
            BTreeSet::from([opout(1)])
        );
        assert_eq!(
            restored.seal_of_secret(graph_seal.conceal()).unwrap(),
            Some(graph_seal)
        );
        assert_eq!(
            restored
                .opouts_by_secrets(contract(), &BTreeSet::from([graph_seal.conceal()]))
                .unwrap(),
            BTreeSet::from([opout(2)])
        );
        let filter = AllocationFilter::all(Visibility::All);
        let mut rows = restored.allocations(contract(), filter).unwrap();
        rows.sort_by_key(|r| r.opout);
        assert_eq!(rows, {
            let mut rows = store.allocations(contract(), filter).unwrap();
            rows.sort_by_key(|r| r.opout);
            rows
        });
        assert_eq!(rows.len(), 2);
    }
}
