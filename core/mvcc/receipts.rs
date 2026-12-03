use super::database::{Row, RowID, RowKey, MVCC_META_TABLE_NAME};
use crate::namespace::NamespaceId;
use crate::security::permission::Action;
use crate::sync::atomic::Ordering;
use crate::sync::Arc;
use crate::translate::emitter::TransactionMode;
use crate::types::ImmutableRecord;
use crate::{Connection, LimboError, Result, Value, MAIN_DB_ID};

pub(crate) const RECEIPT_KEY: &str = "commit_receipt";

impl Connection {
    pub fn stage_mvcc_commit_receipt(self: &Arc<Self>, revision: u64, id: [u8; 16]) -> Result<()> {
        if self.get_auto_commit()
            || self.is_closed()
            || self.is_readonly(MAIN_DB_ID)
            || self.is_query_only()
        {
            return Err(LimboError::InvalidArgument(
                "a commit receipt requires an explicit write transaction".into(),
            ));
        }
        if self.n_active_writes.load(Ordering::SeqCst) > 0 {
            return Err(LimboError::StatementsInProgress(
                "cannot stage a receipt while a write statement is active",
            ));
        }
        self.require_mvcc_replication_role(Action::Write)?;
        let rowid = receipt_rowid(revision)?;
        if self.mvcc_commit_receipt(revision)?.is_some() {
            return Err(LimboError::InvalidArgument(
                "commit receipt revision already exists".into(),
            ));
        }
        let store = self.mv_store();
        let store = store.as_ref().ok_or_else(|| {
            LimboError::InvalidArgument("commit receipts require MVCC journaling".into())
        })?;
        let (tx_id, mode) = self.get_mv_tx().ok_or_else(|| {
            LimboError::InvalidArgument(
                "a commit receipt requires an active MVCC transaction".into(),
            )
        })?;
        if matches!(mode, TransactionMode::Read | TransactionMode::None) {
            crate::vdbe::execute::upgrade_mv_tx_to_exclusive(
                self,
                &self.get_pager(),
                store,
                MAIN_DB_ID,
                tx_id,
            )?;
            self.set_tx_state(crate::connection::TransactionState::Write {
                schema_did_change: false,
            });
        }
        let table = self
            .schema
            .read()
            .get_btree_table(NamespaceId::ROOT, MVCC_META_TABLE_NAME)
            .ok_or_else(|| {
                LimboError::InvalidArgument(
                    "commit receipts require persistent MVCC metadata".into(),
                )
            })?;
        let table_id = store
            .try_get_table_id_from_root_page_at(table.root_page, store.read_snapshot_ts(tx_id))
            .ok_or(LimboError::SchemaUpdated)?;
        let record = ImmutableRecord::from_values(
            &[Value::build_text(RECEIPT_KEY), Value::from_slice(&id)?],
            2,
        )?;
        let row = Row::new_table_row_in(
            RowID::new(table_id, RowKey::Int(rowid)),
            record.get_payload(),
            store.allocator(),
        )?;
        store.insert(tx_id, row)
    }

    pub fn mvcc_commit_receipt(self: &Arc<Self>, revision: u64) -> Result<Option<[u8; 16]>> {
        self.require_mvcc_replication_role(Action::Read)?;
        if revision == 0 {
            return Ok(None);
        }
        let mut stmt = self.prepare_engine_metadata_read(&format!(
            "SELECT v FROM main.{MVCC_META_TABLE_NAME} WHERE rowid = ?1 AND k = '{RECEIPT_KEY}'"
        ))?;
        stmt.bind_at(
            std::num::NonZeroUsize::MIN,
            Value::from_i64(receipt_rowid(revision)?),
        )?;
        let mut receipt = None;
        stmt.run_with_row_callback(|row| {
            receipt = Some(receipt_id(row.get(0)?)?);
            Ok(())
        })?;
        Ok(receipt)
    }

    pub fn latest_mvcc_commit_receipt(self: &Arc<Self>) -> Result<Option<(u64, [u8; 16])>> {
        self.require_mvcc_replication_role(Action::Read)?;
        let mut stmt = self.prepare_engine_metadata_read(&format!(
            "SELECT rowid, v FROM main.{MVCC_META_TABLE_NAME} WHERE k = '{RECEIPT_KEY}' ORDER BY rowid DESC LIMIT 1"
        ))?;
        let mut receipt = None;
        stmt.run_with_row_callback(|row| {
            let rowid = row.get::<i64>(0)?;
            receipt = Some((receipt_revision(rowid)?, receipt_id(row.get(1)?)?));
            Ok(())
        })?;
        Ok(receipt)
    }
}

fn receipt_id(value: &Value) -> Result<[u8; 16]> {
    if let Value::Blob(id) = value {
        if let Ok(id) = id.as_slice().try_into() {
            return Ok(id);
        }
    }
    Err(LimboError::Corrupt(
        "invalid commit receipt identifier".into(),
    ))
}

// Keep revision order in SQLite's signed rowids. Row 1 stores the checkpoint timestamp.
fn receipt_rowid(revision: u64) -> Result<i64> {
    let index = revision.checked_sub(1).ok_or_else(|| {
        LimboError::InvalidArgument("commit receipt revisions start at one".into())
    })?;
    let rowid = (index ^ (1 << 63)) as i64;
    Ok(if rowid >= 1 { rowid + 1 } else { rowid })
}

fn receipt_revision(rowid: i64) -> Result<u64> {
    if rowid == 1 {
        return Err(LimboError::Corrupt(
            "commit receipt occupies checkpoint metadata row".into(),
        ));
    }
    let slot = if rowid > 1 { rowid - 1 } else { rowid };
    Ok(((slot as u64) ^ (1 << 63)) + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mvcc_commit_receipt_rowid_order_covers_all_nonzero_revisions() {
        let revisions = [
            1,
            2,
            i64::MAX as u64,
            1 << 63,
            (1 << 63) + 1,
            (1 << 63) + 2,
            u64::MAX,
        ];
        let rows = revisions.map(|revision| receipt_rowid(revision).unwrap());
        assert!(rows.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(
            rows.map(|rowid| receipt_revision(rowid).unwrap()),
            revisions
        );
        assert!(receipt_rowid(0).is_err());
        assert!(receipt_revision(1).is_err());
    }
}
