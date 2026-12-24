//! IndexedDB persistence for WASM wallet snapshots.

use serde::{Deserialize, Serialize};
use wasm_bindgen::{JsCast, JsValue, prelude::wasm_bindgen};

use std::collections::{BTreeSet, HashMap};

use crate::Error;

const DB_NAME: &str = "rgb_lib_wallet";
const DB_VERSION: u32 = 1;
const STORE_NAME: &str = "snapshots";
/// Fields of the stored record.
const STATE: &str = "state";
const DATABASE: &str = "database";

/// A serializable snapshot of wallet state for IndexedDB persistence.
#[derive(Serialize, Deserialize)]
pub(crate) struct WalletSnapshot {
    /// Random id of the wallet object that wrote this snapshot.
    pub writer: u64,
    /// Monotonic wallet-local snapshot sequence used to reject stale writes.
    pub sequence: u64,
    /// Bytes of the wallet database. The record keeps them beside the JSON.
    #[serde(skip)]
    pub database: Vec<u8>,
    /// Artifacts of RGB operations, and the consignments of ended ones, keyed by TXID.
    pub(crate) transfer_artifacts: HashMap<String, crate::wallet::TransferArtifacts>,
    /// Details of outgoing RGB operations, keyed by TXID.
    pub(crate) operation_details: HashMap<String, super::OperationDetails>,
    /// Received consignment bytes keyed by receive dir of the transfer.
    #[serde(default)]
    pub received_consignments: HashMap<String, Vec<u8>>,
    /// Proxy data of each received consignment keyed by receive dir of the transfer.
    pub(crate) received_consignment_meta: HashMap<String, super::ReceivedConsignmentMeta>,
    /// History TXs that must reach the safe height, keyed by receive dir of the transfer.
    pub(crate) received_unsafe_txids: HashMap<String, BTreeSet<String>>,
    /// Signed TXs released by the sender proxy keyed by receive dir of the transfer.
    pub received_signed_txs: HashMap<String, Vec<u8>>,
    /// Received mints keyed by receive dir of the transfer.
    pub(crate) received_mints: HashMap<String, super::ReceivedMint>,
    /// Mint locks a received consignment waits for, keyed by receive dir of the transfer.
    pub(crate) pending_mint_locks: HashMap<String, super::PendingMintLocks>,
    /// Media bytes keyed by hex digest.
    pub(crate) media: HashMap<String, Vec<u8>>,
    /// Settings and public keys of the wallet.
    pub(crate) manifest: super::WalletManifest,
    /// Version that the wallet last wrote or restored, per store label.
    pub(crate) backup_versions: HashMap<String, i64>,
}

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_name = IDBDatabase)]
    type Db;

    #[wasm_bindgen(catch, method, structural, js_name = transaction)]
    fn transaction_with_options(
        this: &Db,
        store: &str,
        mode: &str,
        options: &js_sys::Object,
    ) -> Result<web_sys::IdbTransaction, JsValue>;
}

async fn open_db() -> Result<idb::Database, String> {
    idb::Database::builder(DB_NAME)
        .version(DB_VERSION)
        .add_object_store(idb::ObjectStore::builder(STORE_NAME))
        .build()
        .await
        .map_err(|e| format!("IndexedDB open error: {e:?}"))
}

/// Return the JSON state of a stored record. Refuse the record of an earlier version.
fn record_state(record: &JsValue) -> Result<String, String> {
    if record.is_string() {
        return Err(
            "this wallet was saved as JSON by an earlier version of rgb-lib-wasm, which this \
             version cannot read; the saved data is unchanged"
                .to_string(),
        );
    }
    js_sys::Reflect::get(record, &STATE.into())
        .ok()
        .and_then(|state| state.as_string())
        .ok_or_else(|| "IndexedDB record has no state".to_string())
}

#[derive(Deserialize)]
struct SnapshotTurn {
    writer: u64,
    sequence: u64,
}

/// Save a wallet snapshot to IndexedDB under the given key.
///
/// `loaded` is the writer and sequence of the snapshot this wallet loaded from IndexedDB.
/// Fail when nothing is written: the stored snapshot is not from this wallet, or it is not older.
pub(crate) async fn save_snapshot(
    key: &str,
    snapshot: &WalletSnapshot,
    loaded: Option<(u64, u64)>,
) -> Result<(), String> {
    let db = web_sys::IdbDatabase::from(open_db().await?);
    let options = js_sys::Object::new();
    js_sys::Reflect::set(&options, &"durability".into(), &"strict".into())
        .map_err(|e| format!("IndexedDB transaction error: {e:?}"))?;
    let tx = idb::Transaction::from(
        db.unchecked_ref::<Db>()
            .transaction_with_options(STORE_NAME, "readwrite", &options)
            .map_err(|e| format!("IndexedDB transaction error: {e:?}"))?,
    );
    let store = tx
        .object_store(STORE_NAME)
        .map_err(|e| format!("IndexedDB store error: {e:?}"))?;

    let json_str = serde_json::to_string(snapshot).map_err(|e| format!("Serialize error: {e}"))?;
    let record = js_sys::Object::new();
    for (field, value) in [
        (STATE, JsValue::from_str(&json_str)),
        (
            DATABASE,
            js_sys::Uint8Array::from(&snapshot.database[..]).into(),
        ),
    ] {
        js_sys::Reflect::set(&record, &field.into(), &value)
            .map_err(|e| format!("Serialize error: {e:?}"))?;
    }
    let js_key = JsValue::from_str(key);
    if let Some(existing) = store
        .get(js_key.clone())
        .map_err(|e| format!("IndexedDB get error: {e:?}"))?
        .await
        .map_err(|e| format!("IndexedDB get error: {e:?}"))?
    {
        let existing: SnapshotTurn = serde_json::from_str(&record_state(&existing)?)
            .map_err(|e| format!("Deserialize error: {e}"))?;
        if (existing.writer != snapshot.writer
            && Some((existing.writer, existing.sequence)) != loaded)
            || existing.sequence >= snapshot.sequence
        {
            tx.await
                .map_err(|e| format!("IndexedDB commit error: {e:?}"))?;
            return Err(format!(
                "IndexedDB keeps snapshot {} of writer {}",
                existing.sequence, existing.writer
            ));
        }
    }
    store
        .put(&record, Some(&js_key))
        .map_err(|e| format!("IndexedDB put error: {e:?}"))?
        .await
        .map_err(|e| format!("IndexedDB put error: {e:?}"))?;
    let res = tx
        .await
        .map_err(|e| format!("IndexedDB commit error: {e:?}"))?;
    if !res.is_committed() {
        return Err("IndexedDB aborted the save".to_string());
    }
    Ok(())
}

/// Ask the browser to keep this origin's storage. A refusal is logged, not returned.
pub(crate) fn request_persistent_storage() {
    use web_sys::console;

    if cfg!(not(target_arch = "wasm32")) {
        return;
    }

    let promise = match js_sys::Reflect::get(&js_sys::global(), &"navigator".into())
        .and_then(|navigator| js_sys::Reflect::get(&navigator, &"storage".into()))
        .and_then(|storage| storage.dyn_into::<web_sys::StorageManager>())
        .and_then(|storage| storage.persist())
    {
        Ok(promise) => promise,
        Err(e) => {
            console::warn_1(&format!("persistent storage is not available: {e:?}").into());
            return;
        }
    };
    wasm_bindgen_futures::spawn_local(async move {
        match wasm_bindgen_futures::JsFuture::from(promise).await {
            Ok(granted) => console::log_1(
                &format!("persistent storage granted: {}", granted.is_truthy()).into(),
            ),
            Err(e) => console::warn_1(&format!("persistent storage request failed: {e:?}").into()),
        }
    });
}

/// Writes the snapshots of one wallet to IndexedDB in turn.
#[derive(Default)]
pub(crate) struct SaveQueue {
    turn: tokio::sync::Mutex<()>,
    /// The newest snapshot not yet committed. It holds the state of the older ones, which are
    /// dropped: each one holds a copy of the database.
    next: std::cell::RefCell<Option<std::rc::Rc<WalletSnapshot>>>,
    /// Newest sequence written.
    written: std::cell::Cell<u64>,
    /// Error of the last write, until a write commits.
    failed: std::cell::RefCell<Option<String>>,
}

/// Puts the older snapshot back in line on drop, unless the newer one left the line.
struct PutBack<'a> {
    queue: &'a SaveQueue,
    sequence: u64,
    older: Option<std::rc::Rc<WalletSnapshot>>,
}

impl Drop for PutBack<'_> {
    fn drop(&mut self) {
        let mut next = self.queue.next.borrow_mut();
        if next.as_ref().is_some_and(|n| n.sequence == self.sequence) {
            *next = self.older.take();
        }
    }
}

impl SaveQueue {
    /// Put the snapshot in line, in place of an older one. Return its sequence.
    pub(crate) fn push(&self, snapshot: WalletSnapshot) -> u64 {
        let sequence = snapshot.sequence;
        *self.next.borrow_mut() = Some(snapshot.into());
        sequence
    }

    /// Put the snapshot in line and write it. When it is not written, the older one is in line
    /// again: the caller undoes the change, and a waiting write must not store it.
    pub(crate) async fn push_and_write(
        &self,
        key: &str,
        snapshot: WalletSnapshot,
        loaded: Option<(u64, u64)>,
    ) -> Result<(), String> {
        let sequence = snapshot.sequence;
        let _put_back = PutBack {
            queue: self,
            sequence,
            older: self.next.replace(Some(snapshot.into())),
        };
        self.write(key, sequence, loaded).await
    }

    /// Write the newest snapshot after the writes before it.
    /// Do nothing when the snapshot `sequence`, or a newer one, is written.
    pub(crate) async fn write(
        &self,
        key: &str,
        sequence: u64,
        loaded: Option<(u64, u64)>,
    ) -> Result<(), String> {
        let _turn = self.turn.lock().await;
        if sequence <= self.written.get() {
            return Ok(());
        }
        // it stays in line until it commits, so a dropped or failed write loses nothing
        let Some(snapshot) = self.next.borrow().clone() else {
            return Err("no snapshot to write".to_string());
        };
        let res = save_snapshot(key, &snapshot, loaded).await;
        if res.is_ok() {
            self.written.set(snapshot.sequence);
            self.next
                .borrow_mut()
                .take_if(|next| next.sequence == snapshot.sequence);
        }
        *self.failed.borrow_mut() = res.clone().err();
        res
    }

    /// Error of a write that no later write has fixed.
    pub(crate) fn failed(&self) -> Option<String> {
        self.failed.borrow().clone()
    }
}

async fn load_value(key: &str) -> Result<Option<JsValue>, String> {
    let db = open_db().await?;
    let tx = db
        .transaction(&[STORE_NAME], idb::TransactionMode::ReadOnly)
        .map_err(|e| format!("IndexedDB transaction error: {e:?}"))?;
    let store = tx
        .object_store(STORE_NAME)
        .map_err(|e| format!("IndexedDB store error: {e:?}"))?;

    let js_key = JsValue::from_str(key);
    store
        .get(js_key)
        .map_err(|e| format!("IndexedDB get error: {e:?}"))?
        .await
        .map_err(|e| format!("IndexedDB get error: {e:?}"))
}

#[derive(Deserialize)]
struct ManifestVersion {
    version: u8,
}

#[derive(Deserialize)]
struct SnapshotVersion {
    manifest: ManifestVersion,
}

/// Decode a snapshot. Check the manifest version first, as rgb-lib does.
pub(crate) fn decode_snapshot(json: &str) -> Result<WalletSnapshot, Error> {
    let decode_err = |e: serde_json::Error| Error::Database {
        details: format!("Deserialize error: {e}"),
    };
    let version = serde_json::from_str::<SnapshotVersion>(json)
        .map_err(decode_err)?
        .manifest
        .version;
    if version != super::offline::WALLET_MANIFEST_VERSION {
        return Err(Error::UnsupportedWalletManifestVersion {
            version: version.to_string(),
        });
    }
    serde_json::from_str(json).map_err(decode_err)
}

/// Load a wallet snapshot from IndexedDB for the given key.
pub(crate) async fn load_snapshot(key: &str) -> Result<Option<WalletSnapshot>, Error> {
    match load_value(key)
        .await
        .map_err(|details| Error::Database { details })?
    {
        Some(js_val) => {
            let json = record_state(&js_val).map_err(|details| Error::Database { details })?;
            let mut snapshot = decode_snapshot(&json)?;
            snapshot.database = js_sys::Reflect::get(&js_val, &DATABASE.into())
                .ok()
                .and_then(|bytes| bytes.dyn_into::<js_sys::Uint8Array>().ok())
                .ok_or_else(|| Error::Database {
                    details: "IndexedDB record has no database".to_string(),
                })?
                .to_vec();
            Ok(Some(snapshot))
        }
        None => Ok(None),
    }
}

/// Return true when the key holds a value. It does not decode the value.
pub(crate) async fn snapshot_exists(key: &str) -> Result<bool, String> {
    Ok(load_value(key).await?.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BTreeSet;
    use crate::wallet::backup_store::store_label;
    use rgbstd::containers::ConsignmentExt;
    use rgbstd::contract::IssuerWrapper;
    use schemata::NonInflatableAsset;

    #[test]
    fn decode_snapshot_checks_version_first() {
        assert!(matches!(
            decode_snapshot(r#"{"manifest":{"version":2}}"#),
            Err(Error::UnsupportedWalletManifestVersion { ref version }) if version == "2"
        ));
        assert!(matches!(
            decode_snapshot(r#"{"manifest":{"version":1}}"#),
            Err(Error::Database { .. })
        ));
        assert!(matches!(decode_snapshot("x"), Err(Error::Database { .. })));
    }

    #[test]
    fn stock_serialize_round_trip_with_contract() {
        use crate::{AssetSpec, ContractTerms, DumbResolver, Precision, RicardianContract};
        use rgbstd::contract::ContractBuilder;
        use rgbstd::txout::BlindSeal;
        use rgbstd::{Amount, ChainNet, Identity, Txid as RgbTxid};

        let w = crate::wallet::offline::test_wallet::make_test_wallet();
        let mut stock = w.rgb_runtime().stock;
        stock
            .import_schema_definition(NonInflatableAsset::schema_definition())
            .expect("import schema");

        let spec = AssetSpec {
            ticker: crate::Ticker::try_from("TEST".to_string()).unwrap(),
            name: crate::Name::try_from("Test Token".to_string()).unwrap(),
            details: None,
            precision: Precision::try_from(0u8).unwrap(),
        };
        let terms = ContractTerms {
            text: RicardianContract::default(),
            media: None,
        };

        // Dummy seal for the asset assignment
        let dummy_txid = "0000000000000000000000000000000000000000000000000000000000000000"
            .parse::<RgbTxid>()
            .unwrap();
        let seal = BlindSeal::new_random(dummy_txid, 0);

        let builder = ContractBuilder::with(
            Identity::default(),
            NonInflatableAsset::schema_rules(),
            ChainNet::from(crate::BitcoinNetwork::Regtest),
        )
        .add_global_state("spec", spec)
        .expect("invalid spec")
        .add_global_state("terms", terms)
        .expect("invalid terms")
        .add_global_state("issuedSupply", Amount::from(1000u64))
        .expect("invalid issuedSupply")
        .add_fungible_state("assetOwner", seal, 1000u64)
        .expect("invalid assignment");

        let contract = builder.issue_contract().expect("issue contract");
        let contract_id = contract.contract_id();

        stock
            .import_contract(contract, &DumbResolver)
            .expect("import contract");

        // Verify contract exists before serialization
        assert!(
            stock
                .contracts()
                .any(|c| c.is_ok_and(|c| c.id == contract_id))
        );

        let mut transfer_artifact = crate::wallet::TransferArtifacts::default();
        transfer_artifact
            .consignment_bytes
            .get_mut()
            .insert("asset-id".to_owned(), vec![1, 2, 3, 4]);
        transfer_artifact.signed_tx = Some(vec![9]);
        transfer_artifact.fascia = Some(vec![7, 8]);
        let pml = crate::wallet::offline::test_wallet::pending_mint_locks();
        let snapshot = WalletSnapshot {
            writer: 1,
            sequence: 1,
            database: w.database.image().unwrap(),
            operation_details: HashMap::from([(
                "funding-txid".to_owned(),
                super::super::OperationDetails {
                    unsigned_psbt: Some(vec![8]),
                    burn_reason: Some("ab".to_owned()),
                },
            )]),
            transfer_artifacts: HashMap::from([("funding-txid".to_owned(), transfer_artifact)]),
            received_consignments: HashMap::from([("rid".to_owned(), vec![5])]),
            received_consignment_meta: HashMap::from([(
                "rid".to_owned(),
                super::super::ReceivedConsignmentMeta {
                    proxy_url: Some("proxy".to_owned()),
                    transfer_id: Some("tid".to_owned()),
                    sender_transport_endpoint: "rpc://proxy".to_owned(),
                    sender_pubkey: "pk".to_owned(),
                    consignment_hash: "hash".to_owned(),
                    batch: true,
                },
            )]),
            received_unsafe_txids: HashMap::from([(
                "rid".to_owned(),
                BTreeSet::from(["txid".to_owned()]),
            )]),
            received_signed_txs: HashMap::from([("rid".to_owned(), vec![6])]),
            received_mints: HashMap::from([(
                "rid".to_owned(),
                super::super::ReceivedMint {
                    opid: "opid".to_owned(),
                    lock_id: "lock".to_owned(),
                    amount: 1,
                    before_block: 2,
                    evm_chain_id: 3,
                    bridge_contract: "bridge".to_owned(),
                },
            )]),
            pending_mint_locks: HashMap::from([("rid".to_owned(), pml)]),
            media: HashMap::from([("digest".to_owned(), vec![10])]),
            manifest: super::super::WalletManifest::new(&w.wallet_data, &w.keys),
            backup_versions: HashMap::from([(store_label("vss", &["x", "y", "z"]), 7)]),
        };

        // JSON round-trip (what IndexedDB does)
        let json = serde_json::to_string(&snapshot).expect("serialize snapshot to JSON");
        let restored_snapshot: WalletSnapshot =
            serde_json::from_str(&json).expect("deserialize snapshot from JSON");
        let restored_artifact = restored_snapshot
            .transfer_artifacts
            .get("funding-txid")
            .expect("restore pending transfer artifact");
        assert_eq!(
            restored_artifact.consignment_bytes.borrow().get("asset-id"),
            Some(&vec![1, 2, 3, 4])
        );
        assert_eq!(restored_artifact.signed_tx, Some(vec![9]));
        assert_eq!(restored_artifact.fascia, Some(vec![7, 8]));

        assert_eq!(
            restored_snapshot.received_consignments,
            snapshot.received_consignments
        );
        assert_eq!(
            restored_snapshot.received_consignment_meta,
            snapshot.received_consignment_meta
        );
        assert_eq!(
            restored_snapshot.received_unsafe_txids,
            snapshot.received_unsafe_txids
        );
        assert_eq!(
            restored_snapshot.received_signed_txs,
            snapshot.received_signed_txs
        );
        assert_eq!(restored_snapshot.backup_versions, snapshot.backup_versions);
        assert_eq!(restored_snapshot.received_mints, snapshot.received_mints);
        assert_eq!(
            restored_snapshot.pending_mint_locks,
            snapshot.pending_mint_locks
        );
        assert_eq!(restored_snapshot.media, snapshot.media);
        assert_eq!(
            serde_json::to_string(&restored_snapshot.manifest).unwrap(),
            serde_json::to_string(&snapshot.manifest).unwrap()
        );

        assert_eq!(
            restored_snapshot.operation_details,
            snapshot.operation_details
        );
        assert!(!json.contains("\"database\""));

        let database = crate::RgbLibDatabase::from_image(&snapshot.database).unwrap();
        assert_eq!(database.dump(), w.database.dump());
        let restored = crate::RgbRuntime::new(std::sync::Arc::new(database)).stock;

        // Contract must survive the round-trip
        assert!(
            restored
                .contracts()
                .any(|c| c.is_ok_and(|c| c.id == contract_id)),
            "Contract should exist after snapshot round-trip"
        );
    }
}
