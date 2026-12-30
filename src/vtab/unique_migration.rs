//! (Re)building the persistent UNIQUE index of a table whose index does not match its UNIQUE
//! definition: a table that is declared with UNIQUE columns over rows stored without them (or
//! with other collations or affinities), for example when a new schema file attaches existing
//! data.
//!
//! The migration runs in `xBegin`, before the engine transaction of the triggering statement
//! starts, never at connect and never in `xUpdate`. It works in chunks, each under one hold of
//! the engine lock: the rows are read and their entries reconciled in the same hold, so no entry
//! is ever derived from a value that another connection could have replaced meanwhile. Between
//! chunks the lock is free. A writer keeps maintaining its own entries; the migration is
//! idempotent and resumes from a key cursor.
//!
//! A hold lasts for one chunk of buffered writes. None of them waits for the device: the only
//! synchronous write is the completion marker, once, after the last chunk, and the WAL prefix
//! rule makes every earlier chunk durable no later than the marker.

use std::io;
use std::sync::RwLock;

use crate::engine::{ReadView, StorageEngine, WriteDurability};
use crate::pal::PlatformFs;

use super::unique_key::UniqueDef;

/// Rows read and reconciled under one hold of the engine lock.
pub(crate) const CHUNK_ROWS: usize = 512;

/// Rows one `xBegin` migrates at most (eight chunks). A table larger than that is migrated by
/// the following transactions, so the first write after an upgrade waits for a bounded amount of
/// work, a few tens of milliseconds, instead of for the whole table. Until the marker exists the
/// check uses the scan, which is correct at any stage.
pub(crate) const ROWS_PER_BEGIN: usize = 8 * CHUNK_ROWS;

pub(crate) struct Params<'a> {
    pub table_id: u16,
    /// Optional live holder check `(reg_token, conn_id)`; stops migration if the vtab was dropped
    /// or replaced between chunk locks.
    pub vtab_token: Option<(u64, usize)>,
    /// Durability of the completion marker. Chunks are always buffered.
    pub durability: WriteDurability,
    pub def: &'a UniqueDef,
    pub chunk_rows: usize,
    /// Rows to process before returning `Incomplete`.
    pub budget_rows: usize,
}

#[derive(Debug)]
pub(crate) enum Outcome {
    /// The marker for the current definition is committed, carrying the committed
    /// `unique_marker_gen()` captured under the same engine write lock that verified the marker
    /// (or `0` if latching is disallowed).
    Complete(u64),
    /// The budget ran out; call again with the same cursor.
    Incomplete,
    /// A transaction is open (this connection's or another's); nothing was changed for it.
    Skipped,
    /// A row or the engine failed. No marker was written.
    Failed(io::Error),
}

#[inline]
fn committed_marker_gen_for_latch<FS: PlatformFs>(eng: &StorageEngine<FS>) -> u64 {
    if !eng.in_active_transaction() && !eng.unique_marker_modified_in_tx() {
        eng.unique_marker_gen()
    } else {
        0
    }
}

/// Persistent resume cursor and invalidation watermarks carried across chunked `xBegin` calls.
#[derive(Debug, Default)]
pub(crate) struct MigrationCursor {
    pub(crate) last_pk: Option<Vec<u8>>,
    pub(crate) expected_marker_gen: Option<u64>,
    pub(crate) expected_def_gen: Option<u64>,
}

/// Runs the migration until the budget is spent. `cursor` is the last primary key done.
#[cfg(test)]
pub(crate) fn migrate<FS: PlatformFs>(
    engine: &RwLock<StorageEngine<FS>>,
    p: &Params<'_>,
    cursor: &mut Option<Vec<u8>>,
) -> Outcome {
    let mut state = MigrationCursor {
        last_pk: cursor.take(),
        expected_marker_gen: None,
        expected_def_gen: None,
    };
    let out = migrate_with_cursor(engine, p, &mut state);
    *cursor = state.last_pk;
    out
}

/// Runs the migration until the budget is spent, preserving invalidation watermarks across
/// `Outcome::Incomplete` calls so concurrent marker changes or mismatched-schema writes between
/// `xBegin` invocations always reset `cursor.last_pk` to `None`.
pub(crate) fn migrate_with_cursor<FS: PlatformFs>(
    engine: &RwLock<StorageEngine<FS>>,
    p: &Params<'_>,
    cursor: &mut MigrationCursor,
) -> Outcome {
    let empty_def = p.def.is_empty();
    let want = (!empty_def).then(|| p.def.marker_value());
    let mut done = 0usize;
    loop {
        let Ok(mut eng) = engine.write() else {
            return Outcome::Failed(io::Error::other("engine lock poisoned"));
        };
        // Never join a transaction, and never make one wait: with any transaction open the
        // migration stands aside.
        if eng.in_active_transaction() {
            return Outcome::Skipped;
        }
        if let Some((reg_token, conn_id)) = p.vtab_token {
            if !eng.is_vtab_token_active(p.table_id, reg_token, conn_id) {
                return Outcome::Skipped;
            }
        }
        if let Err(e) = eng.drain_group_for_autocommit() {
            return Outcome::Failed(e);
        }
        if empty_def {
            return match eng.unique_marker_view(ReadView::Committed, p.table_id) {
                Ok(None) => Outcome::Complete(committed_marker_gen_for_latch(&eng)),
                Ok(Some(_)) => match eng.remove_unique_marker(p.table_id, p.durability) {
                    Ok(()) => Outcome::Complete(committed_marker_gen_for_latch(&eng)),
                    Err(e) => Outcome::Failed(e),
                },
                Err(e) => Outcome::Failed(e),
            };
        }
        let want = want.as_ref().expect("non-empty unique def has a marker");
        // If another connection wrote/cleared a marker or mutated `table_id` using a different
        // UNIQUE definition (including raw `put_row` or a non-UNIQUE connection while the marker
        // was already `None`), restart from the beginning rather than skipping earlier keys.
        let cur_marker_gen = eng.unique_marker_gen();
        let cur_def_gen = eng.observe_unique_migration_def_gen(p.table_id, want);
        if cursor.last_pk.is_some()
            && (cursor
                .expected_marker_gen
                .is_some_and(|exp| exp != cur_marker_gen)
                || cursor
                    .expected_def_gen
                    .is_some_and(|exp| exp != cur_def_gen))
        {
            cursor.last_pk = None;
        }
        cursor.expected_marker_gen = Some(cur_marker_gen);
        cursor.expected_def_gen = Some(cur_def_gen);
        match eng.unique_marker_view(ReadView::Committed, p.table_id) {
            Ok(Some(found)) if found == *want => {
                cursor.last_pk = None;
                return Outcome::Complete(committed_marker_gen_for_latch(&eng));
            }
            Ok(Some(_)) => {
                // Built for another definition: stop trusting it before touching the entries.
                if let Err(e) = eng.remove_unique_marker(p.table_id, WriteDurability::BufferedFast)
                {
                    return Outcome::Failed(e);
                }
                cursor.expected_marker_gen = Some(eng.unique_marker_gen());
                cursor.last_pk = None;
            }
            Ok(None) => {}
            Err(e) => return Outcome::Failed(e),
        }
        if done >= p.budget_rows {
            return Outcome::Incomplete;
        }
        if let Err(e) = eng.drain_corrupt_evictions() {
            return Outcome::Failed(e);
        }
        let batch = eng.scan_table_batch(
            p.table_id,
            cursor.last_pk.as_deref().map(|pk| (pk, false)),
            None,
            p.chunk_rows,
        );
        let (rows, next) = match batch {
            Ok(batch) => batch,
            Err(e) => return Outcome::Failed(e),
        };
        let mut batch_rows = Vec::with_capacity(rows.len());
        for (pk, row) in rows {
            let desired = match p.def.entries(&row) {
                Ok(desired) => desired,
                Err(e) => return Outcome::Failed(e),
            };
            batch_rows.push((pk, row.len(), desired));
        }
        if let Err(e) =
            eng.reconcile_unique_keys_batch(p.table_id, &batch_rows, WriteDurability::BufferedFast)
        {
            return Outcome::Failed(e);
        }
        done += p.chunk_rows;
        match next {
            Some(pk) => cursor.last_pk = Some(pk),
            None => {
                cursor.last_pk = None;
                if let Err(e) = eng.write_unique_marker(p.table_id, want.clone(), p.durability) {
                    return Outcome::Failed(e);
                }
                return match eng.unique_marker_view(ReadView::Committed, p.table_id) {
                    Ok(Some(found)) if found == *want => {
                        Outcome::Complete(committed_marker_gen_for_latch(&eng))
                    }
                    Ok(_) => Outcome::Failed(io::Error::other("UNIQUE index marker not visible")),
                    Err(e) => Outcome::Failed(e),
                };
            }
        }
        // The lock is released here, at the end of the iteration.
    }
}
