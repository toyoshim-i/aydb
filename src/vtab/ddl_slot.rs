//! Per-connection DDL and commit-hook state machine (`ConnDdlSlot`).
//!
//! Tracks staged autocommit DDL (`CREATE` / `DROP` / `ALTER TABLE ... RENAME`) and explicit
//! transaction commit/rename hooks under a single leaf mutex so SQLite commit/rollback hooks
//! stay atomic with the storage engine.

use core::ffi::c_int;
use std::io;
#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, RwLock};

use crate::engine::{StorageEngine, WriteDurability};
use crate::pal::OsFs;
use crate::vtab::catalog_probe::schema_has_aydb_table_exact;
use crate::vtab::ffi::sqlite3;
use crate::vtab::tx_callbacks::complete_commit_step_for_engine;

pub(in crate::vtab) struct TxCommitHook {
    pub(in crate::vtab) engine: Arc<RwLock<StorageEngine<OsFs>>>,
    pub(in crate::vtab) conn_id: usize,
    pub(in crate::vtab) durability: WriteDurability,
}

pub(in crate::vtab) enum AutocommitDdl {
    Create(TxCommitHook),
    Drop {
        commit: TxCommitHook,
        destroyed_token: (u16, u64),
    },
    Rename {
        commit: TxCommitHook,
        table_name: Arc<std::sync::Mutex<String>>,
        old_name: String,
    },
}

pub(in crate::vtab) struct InTxRename {
    pub(in crate::vtab) engine: Arc<RwLock<StorageEngine<OsFs>>>,
    pub(in crate::vtab) conn_id: usize,
    pub(in crate::vtab) table_id: u16,
    pub(in crate::vtab) db_name: String,
    pub(in crate::vtab) old_name: String,
    pub(in crate::vtab) new_name: String,
    pub(in crate::vtab) table_name: Arc<std::sync::Mutex<String>>,
    pub(in crate::vtab) durability: WriteDurability,
}

enum ConnDdlPhase {
    Idle,
    StagedAutocommit(AutocommitDdl),
    ExplicitTx {
        commit_hooks: Vec<TxCommitHook>,
        renames: Vec<InTxRename>,
        /// `(engine_ptr, table_id, table_name)` scoped by `Arc::as_ptr(&engine) as usize` so
        /// multiple engines on one connection sharing `table_id` never cross-contaminate names.
        renamed_handles: Vec<(usize, u16, Arc<std::sync::Mutex<String>>)>,
    },
}

struct ConnDdlInner {
    phase: ConnDdlPhase,
    last_error: Option<String>,
}

enum PendingCommit {
    Autocommit(AutocommitDdl),
    ExplicitTx(Vec<TxCommitHook>),
}

/// Per-connection DDL and commit-hook state protected by a single leaf mutex.
///
/// Lock-ordering invariant: `self.inner` MUST remain a leaf lock and is NEVER held across
/// `engine.write()`, `table_name.lock()`, or SQLite C API calls.
pub(in crate::vtab) struct ConnDdlSlot {
    inner: std::sync::Mutex<ConnDdlInner>,
}

impl ConnDdlSlot {
    pub(in crate::vtab) fn new() -> Self {
        Self {
            inner: std::sync::Mutex::new(ConnDdlInner {
                phase: ConnDdlPhase::Idle,
                last_error: None,
            }),
        }
    }

    pub(in crate::vtab) fn stage_autocommit(&self, ddl: AutocommitDdl) -> bool {
        let Ok(mut inner) = self.inner.lock() else {
            return false;
        };
        inner.last_error = None;
        if !matches!(inner.phase, ConnDdlPhase::Idle) {
            return false;
        }
        inner.phase = ConnDdlPhase::StagedAutocommit(ddl);
        true
    }

    pub(in crate::vtab) fn arm_tx_commit(&self, hook: TxCommitHook) -> bool {
        let Ok(mut inner) = self.inner.lock() else {
            return false;
        };
        inner.last_error = None;
        match &mut inner.phase {
            ConnDdlPhase::Idle => {
                inner.phase = ConnDdlPhase::ExplicitTx {
                    commit_hooks: vec![hook],
                    renames: Vec::new(),
                    renamed_handles: Vec::new(),
                };
                true
            }
            ConnDdlPhase::ExplicitTx { commit_hooks, .. } => {
                if let Some(existing) = commit_hooks
                    .iter_mut()
                    .find(|h| Arc::ptr_eq(&h.engine, &hook.engine))
                {
                    *existing = hook;
                } else {
                    commit_hooks.push(hook);
                }
                true
            }
            // SQLite invokes `xSync` on a newly created virtual table before `sqlite3_commit_hook`
            // for autocommit `CREATE VIRTUAL TABLE`. Allow refreshing the staged `Create` hook for
            // the same connection while still rejecting staged `Drop` and `Rename`.
            ConnDdlPhase::StagedAutocommit(AutocommitDdl::Create(existing))
                if existing.conn_id == hook.conn_id =>
            {
                *existing = hook;
                true
            }
            ConnDdlPhase::StagedAutocommit(_) => false,
        }
    }

    pub(in crate::vtab) fn disarm_tx_commit_for_engine(
        &self,
        engine: &Arc<RwLock<StorageEngine<OsFs>>>,
    ) {
        if let Ok(mut inner) = self.inner.lock() {
            if let ConnDdlPhase::ExplicitTx {
                commit_hooks,
                renames,
                renamed_handles,
            } = &mut inner.phase
            {
                commit_hooks.retain(|h| !Arc::ptr_eq(&h.engine, engine));
                if commit_hooks.is_empty() && renames.is_empty() && renamed_handles.is_empty() {
                    inner.phase = ConnDdlPhase::Idle;
                }
            }
        }
    }

    pub(in crate::vtab) fn record_in_tx_rename(&self, item: InTxRename) -> bool {
        let Ok(mut inner) = self.inner.lock() else {
            return false;
        };
        let eng_key = Arc::as_ptr(&item.engine) as usize;
        let handle_entry = (eng_key, item.table_id, Arc::clone(&item.table_name));
        match &mut inner.phase {
            ConnDdlPhase::Idle => {
                inner.phase = ConnDdlPhase::ExplicitTx {
                    commit_hooks: Vec::new(),
                    renames: vec![item],
                    renamed_handles: vec![handle_entry],
                };
                true
            }
            ConnDdlPhase::ExplicitTx {
                renames,
                renamed_handles,
                ..
            } => {
                if !renamed_handles.iter().any(|(ek, tid, h)| {
                    *ek == handle_entry.0
                        && *tid == handle_entry.1
                        && Arc::ptr_eq(h, &handle_entry.2)
                }) {
                    renamed_handles.push(handle_entry);
                }
                renames.push(item);
                true
            }
            ConnDdlPhase::StagedAutocommit(_) => false,
        }
    }

    pub(in crate::vtab) fn clear_explicit_tx(&self) {
        if let Ok(mut inner) = self.inner.lock() {
            if matches!(inner.phase, ConnDdlPhase::ExplicitTx { .. }) {
                inner.phase = ConnDdlPhase::Idle;
            }
        }
    }

    pub(in crate::vtab) fn clear_explicit_tx_for_engine(
        &self,
        engine: &Arc<RwLock<StorageEngine<OsFs>>>,
    ) {
        let eng_key = Arc::as_ptr(engine) as usize;
        if let Ok(mut inner) = self.inner.lock() {
            if let ConnDdlPhase::ExplicitTx {
                commit_hooks,
                renames,
                renamed_handles,
            } = &mut inner.phase
            {
                commit_hooks.retain(|h| !Arc::ptr_eq(&h.engine, engine));
                renames.retain(|r| !Arc::ptr_eq(&r.engine, engine));
                renamed_handles.retain(|(ek, _, _)| *ek != eng_key);
                if commit_hooks.is_empty() && renames.is_empty() && renamed_handles.is_empty() {
                    inner.phase = ConnDdlPhase::Idle;
                }
            }
        }
    }

    fn apply_renamed_handles(
        eng_key: usize,
        eng: &StorageEngine<OsFs>,
        handles: &[(usize, u16, Arc<std::sync::Mutex<String>>)],
    ) {
        for (ek, tid, handle) in handles {
            if *ek != eng_key {
                continue;
            }
            if let Some(actual) = eng.active_vtab_name(*tid) {
                if let Ok(mut name) = handle.lock() {
                    *name = actual;
                }
            }
        }
    }

    pub(in crate::vtab) fn sync_tx_renamed_handles(
        &self,
        engine: &Arc<RwLock<StorageEngine<OsFs>>>,
        eng: &StorageEngine<OsFs>,
    ) {
        let eng_key = Arc::as_ptr(engine) as usize;
        let handles = {
            let Ok(inner) = self.inner.lock() else {
                return;
            };
            let ConnDdlPhase::ExplicitTx {
                renamed_handles, ..
            } = &inner.phase
            else {
                return;
            };
            renamed_handles.clone()
        };
        Self::apply_renamed_handles(eng_key, eng, &handles);
    }

    /// Reconciles in-transaction `ALTER TABLE ... RENAME TO` operations whose schema change SQLite
    /// silently rolled back via its statement journal (for instance because a view or trigger was
    /// invalid), where SQLite invokes neither `xRollback` nor `xRollbackTo`.
    pub(in crate::vtab) unsafe fn reconcile_in_tx_renames(
        &self,
        db: *mut sqlite3,
    ) -> io::Result<()> {
        let items: Vec<InTxRename> = {
            let Ok(mut inner) = self.inner.lock() else {
                return Err(io::Error::other(
                    "pending DDL rename queue mutex poisoned during reconcile",
                ));
            };
            let ConnDdlPhase::ExplicitTx { renames, .. } = &mut inner.phase else {
                return Ok(());
            };
            if renames.is_empty() {
                return Ok(());
            }
            core::mem::take(renames)
        };
        let mut retry = Vec::new();
        let mut first_err: Option<io::Error> = None;
        for item in items.into_iter().rev() {
            let has_new = unsafe { schema_has_aydb_table_exact(db, &item.db_name, &item.new_name) };
            let has_old = unsafe { schema_has_aydb_table_exact(db, &item.db_name, &item.old_name) };
            match (has_new, has_old) {
                (Some(false), Some(true)) => {
                    let revert_res = {
                        match item.engine.write() {
                            Ok(mut eng) => {
                                let new_norm = crate::engine::normalize_vtab_ident(&item.new_name);
                                if eng.conn_has_open_transaction(item.conn_id)
                                    && eng.active_vtab_name(item.table_id).as_deref()
                                        == Some(new_norm.as_str())
                                {
                                    eng.revert_in_tx_rename_vtab(
                                        item.table_id,
                                        &item.new_name,
                                        &item.old_name,
                                        item.durability,
                                    )
                                } else {
                                    Ok(())
                                }
                            }
                            Err(_) => Err(io::Error::other(
                                "engine lock poisoned while reverting in-transaction table rename",
                            )),
                        }
                    };
                    match revert_res {
                        Ok(()) => {
                            if let Ok(mut name) = item.table_name.lock() {
                                *name = item.old_name;
                            }
                        }
                        Err(e) => {
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                            retry.push(item);
                        }
                    }
                }
                (None, _) | (_, None) => {
                    if first_err.is_none() {
                        first_err = Some(io::Error::other(
                            "unable to query sqlite_schema while reconciling in-transaction rename",
                        ));
                    }
                    retry.push(item);
                }
                _ => {}
            }
        }
        if !retry.is_empty() {
            retry.reverse();
            if let Ok(mut inner) = self.inner.lock() {
                if let ConnDdlPhase::ExplicitTx { renames, .. } = &mut inner.phase {
                    retry.append(renames);
                    *renames = retry;
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    pub(in crate::vtab) fn is_occupied(&self) -> bool {
        self.inner
            .lock()
            .map_or(true, |inner| !matches!(inner.phase, ConnDdlPhase::Idle))
    }

    pub(in crate::vtab) fn clear_error(&self) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.last_error = None;
        }
    }

    fn set_error(&self, msg: String) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.last_error = Some(msg);
        }
    }

    pub(in crate::vtab) fn take_error(&self) -> Option<String> {
        self.inner
            .lock()
            .ok()
            .and_then(|mut inner| inner.last_error.take())
    }

    fn cleanup_aborted_autocommit(ddl: AutocommitDdl, rollback: bool) {
        match ddl {
            AutocommitDdl::Create(commit) => {
                if rollback {
                    if let Ok(mut eng) = commit.engine.write() {
                        if eng.conn_has_open_transaction(commit.conn_id) {
                            let _ = eng.rollback_transaction_for_conn(commit.conn_id);
                        }
                    }
                }
            }
            AutocommitDdl::Drop {
                commit,
                destroyed_token: (tid, tok),
            } => {
                if let Ok(mut eng) = commit.engine.write() {
                    if rollback && eng.conn_has_open_transaction(commit.conn_id) {
                        let _ = eng.rollback_transaction_for_conn(commit.conn_id);
                    }
                    eng.unregister_vtab_token(tid, tok);
                }
            }
            AutocommitDdl::Rename {
                commit,
                table_name,
                old_name,
            } => {
                if rollback {
                    if let Ok(mut eng) = commit.engine.write() {
                        if eng.conn_has_open_transaction(commit.conn_id) {
                            let _ = eng.rollback_transaction_for_conn(commit.conn_id);
                        }
                    }
                }
                if let Ok(mut name) = table_name.lock() {
                    *name = old_name;
                }
            }
        }
    }

    pub(in crate::vtab) fn commit_pending(&self) -> c_int {
        let pending = {
            let Ok(mut inner) = self.inner.lock() else {
                return 1;
            };
            inner.last_error = None;
            match &mut inner.phase {
                ConnDdlPhase::Idle => return 0,
                ConnDdlPhase::StagedAutocommit(_) => {
                    let prev = core::mem::replace(&mut inner.phase, ConnDdlPhase::Idle);
                    let ConnDdlPhase::StagedAutocommit(ddl) = prev else {
                        unreachable!();
                    };
                    PendingCommit::Autocommit(ddl)
                }
                ConnDdlPhase::ExplicitTx { commit_hooks, .. } => {
                    if commit_hooks.is_empty() {
                        return 0;
                    }
                    PendingCommit::ExplicitTx(core::mem::take(commit_hooks))
                }
            }
        };
        let is_explicit = matches!(pending, PendingCommit::ExplicitTx(_));
        match pending {
            PendingCommit::Autocommit(ddl) => {
                let h = match &ddl {
                    AutocommitDdl::Create(h)
                    | AutocommitDdl::Drop { commit: h, .. }
                    | AutocommitDdl::Rename { commit: h, .. } => h,
                };
                if let Err(msg) = Self::commit_one_hook(h) {
                    let rollback = msg != "engine lock poisoned";
                    Self::cleanup_aborted_autocommit(ddl, rollback);
                    self.set_error(msg);
                    return 1;
                }
            }
            PendingCommit::ExplicitTx(hooks) => {
                // Phase 1: prepare every participating engine BEFORE committing any of them so a
                // prepare-stage failure (or poisoned lock/engine) rolls back all healthy engines
                // without leaving an earlier engine permanently committed.
                if hooks.len() > 1 {
                    for (idx, h) in hooks.iter().enumerate() {
                        if let Err(msg) = Self::prepare_one_hook(h) {
                            let poisoned_self = msg == "engine lock poisoned";
                            for (j, rem) in hooks.iter().enumerate() {
                                if poisoned_self && j == idx {
                                    continue;
                                }
                                if let Ok(mut eng) = rem.engine.write() {
                                    if eng.conn_has_open_transaction(rem.conn_id) {
                                        let _ = eng.rollback_transaction_for_conn(rem.conn_id);
                                    }
                                }
                            }
                            self.set_error(msg);
                            return 1;
                        }
                    }
                }
                // Phase 2: append, sync, and publish each engine; on failure, roll back every
                // remaining healthy engine (skipping only a hook whose own RwLock is poisoned).
                for (idx, h) in hooks.iter().enumerate() {
                    if let Err(msg) = Self::commit_one_hook(h) {
                        let start = if msg == "engine lock poisoned" {
                            idx + 1
                        } else {
                            idx
                        };
                        for rem in &hooks[start..] {
                            if let Ok(mut eng) = rem.engine.write() {
                                if eng.conn_has_open_transaction(rem.conn_id) {
                                    let _ = eng.rollback_transaction_for_conn(rem.conn_id);
                                }
                            }
                        }
                        self.set_error(msg);
                        return 1;
                    }
                }
            }
        }
        if is_explicit {
            self.clear_explicit_tx();
        }
        0
    }

    fn prepare_one_hook(h: &TxCommitHook) -> Result<(), String> {
        let mut eng = h
            .engine
            .write()
            .map_err(|_| "engine lock poisoned".to_string())?;
        if eng.is_poisoned() {
            return Err("engine is poisoned and must be reopened".to_string());
        }
        if !eng.conn_has_open_transaction(h.conn_id) {
            return Ok(());
        }
        eng.prepare_commit_transaction(h.durability)
            .map_err(|e| e.to_string())
    }

    fn commit_one_hook(h: &TxCommitHook) -> Result<(), String> {
        #[cfg(test)]
        let fail_sync: Option<Arc<AtomicBool>>;
        let step = {
            let mut eng = h
                .engine
                .write()
                .map_err(|_| "engine lock poisoned".to_string())?;
            if eng.is_poisoned() {
                return Err("engine is poisoned and must be reopened".to_string());
            }
            if !eng.conn_has_open_transaction(h.conn_id) {
                return Ok(());
            }
            if let Err(e) = eng.prepare_commit_transaction(h.durability) {
                return Err(e.to_string());
            }
            #[cfg(test)]
            {
                fail_sync = Some(eng.debug_fail_wal_sync_flag());
            }
            eng.begin_commit_for_conn(h.conn_id)
        };
        complete_commit_step_for_engine(
            &h.engine,
            step,
            #[cfg(test)]
            fail_sync,
        )
        .map_err(|e| e.to_string())
    }

    pub(in crate::vtab) fn rollback_pending(&self) {
        let prev = match self.inner.lock() {
            Ok(mut inner) => core::mem::replace(&mut inner.phase, ConnDdlPhase::Idle),
            Err(_) => return,
        };
        match prev {
            ConnDdlPhase::Idle => {}
            ConnDdlPhase::StagedAutocommit(ddl) => Self::cleanup_aborted_autocommit(ddl, true),
            ConnDdlPhase::ExplicitTx {
                commit_hooks,
                renamed_handles,
                ..
            } => {
                for hook in commit_hooks {
                    let eng_key = Arc::as_ptr(&hook.engine) as usize;
                    if let Ok(mut eng) = hook.engine.write() {
                        if eng.conn_has_open_transaction(hook.conn_id) {
                            let _ = eng.rollback_transaction_for_conn(hook.conn_id);
                        }
                        Self::apply_renamed_handles(eng_key, &eng, &renamed_handles);
                    }
                }
            }
        }
    }
}
