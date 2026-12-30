//! Building the UNIQUE index for rows that were written before it existed.
//!
//! Legacy rows are written straight into the engine the way the previous version did: with their
//! declared-index entries, but without UNIQUE entries.

use super::rowid_tests::sync_counting::CountFs;
use super::unique_index_tests::{Engine, Fx, assert_index, connect, fixture, open_engine, rows_of};
use super::unique_key::UniqueDef;
use super::unique_migration::{self, Outcome, Params};
use super::*;
use crate::engine::{EngineConfig, ReadView};
use crate::index::{NS_ROW_META, encode_row_meta_key, encode_secondary_index_key};
use crate::util::test_util::TempTestDir;
use std::sync::atomic::AtomicU64;

fn std_def() -> UniqueDef {
    UniqueDef::new(vec![
        (1, ColCollation::Binary, ColumnAffinity::Text),
        (2, ColCollation::Binary, ColumnAffinity::Integer),
        (3, ColCollation::NoCase, ColumnAffinity::Text),
    ])
}

/// A legacy row with its declared-index entry and `'t'` record but no UNIQUE entries.
fn put_indexed_legacy_row(fx: &Fx, k: &str, a: &str, b: i64, n: &str, c: &str) {
    let row = encode_row(&[
        SqlValue::Text(k.into()),
        SqlValue::Text(a.into()),
        SqlValue::Integer(b),
        SqlValue::Text(n.into()),
        SqlValue::Text(c.into()),
    ]);
    let pk = SqlValue::Text(k.into()).to_key_bytes();
    let declared = [(1u16, SqlValue::Text(c.into()).to_key_bytes())];
    let mut eng = fx.engine.write().unwrap();
    eng.put_row(1, &pk, &row, &declared, WriteDurability::BufferedFast)
        .unwrap();
    rowid_map::assign_synthetic_rowid(&mut eng, 1, &pk, WriteDurability::BufferedFast, false)
        .unwrap();
}

fn legacy_table(fx: &Fx, rows: usize) {
    for i in 0..rows {
        put_indexed_legacy_row(
            fx,
            &format!("k{i:05}"),
            &format!("a{i}"),
            i as i64,
            &format!("N{i}"),
            "c",
        );
    }
}

fn marker(fx: &Fx) -> Option<Vec<u8>> {
    marker_of(&fx.engine, 1)
}

fn marker_of(engine: &Engine, table_id: u16) -> Option<Vec<u8>> {
    engine
        .read()
        .unwrap()
        .unique_marker_view(ReadView::Committed, table_id)
        .unwrap()
}

fn with_disabled_migration<R>(f: impl FnOnce() -> R) -> R {
    let prev = UNIQUE_MIGRATION_DISABLED.with(|flag| flag.replace(true));
    let res = f();
    UNIQUE_MIGRATION_DISABLED.with(|flag| flag.set(prev));
    res
}

fn legacy_fixture(name: &str, extra: &str) -> Fx {
    with_disabled_migration(|| fixture(name, extra))
}

/// Runs write statements that change nothing until the migration is complete. Returns how many
/// transactions it took.
fn drive(fx: &Fx) -> usize {
    for i in 1..=50 {
        fx.conn
            .execute_batch("DELETE FROM t WHERE k='-no-such-row-'")
            .unwrap();
        if marker(fx).is_some() {
            return i;
        }
    }
    panic!("the migration did not finish");
}

#[test]
fn migration_builds_the_index_for_tables_of_every_size_and_durability() {
    for (rows, extra, expected_begins) in [
        (0, "durability='sync', ", 1),
        (1, "durability='sync', ", 1),
        (10_000, "durability='sync', ", 3),
        (10_000, "", 3),
    ] {
        let fx = legacy_fixture(&format!("unique_mig_size{rows}"), extra);
        legacy_table(&fx, rows);
        assert!(marker(&fx).is_none());
        // The work is bounded per transaction: 4096 rows each.
        assert_eq!(drive(&fx), expected_begins, "{rows} rows");
        assert_eq!(marker(&fx).unwrap(), std_def().marker_value());
        assert_index(&fx, &format!("{rows} rows {extra}"));
        // Nothing is left to do: further writes do not touch the marker again.
        fx.conn
            .execute_batch("INSERT INTO t VALUES('zz','zza',99999,'zzn','c')")
            .unwrap();
        assert_index(&fx, "after the first write");
    }
}

#[test]
fn a_synchronous_migration_syncs_once_regardless_of_row_count() {
    fn syncs(name: &str, rows: usize, durability: WriteDurability) -> u64 {
        let dir = TempTestDir::new(name);
        let counter = Arc::new(AtomicU64::new(0));
        let fs = Arc::new(CountFs {
            inner: OsFs::open(&dir.path, true).unwrap(),
            syncs: Arc::clone(&counter),
        });
        let mut engine = StorageEngine::open(fs, EngineConfig::default()).unwrap();
        for i in 0..rows {
            let key = SqlValue::Text(format!("key{i:05}"));
            let row = encode_row(&[key.clone(), SqlValue::Text(format!("v{i}"))]);
            engine
                .put_row(
                    1,
                    &key.to_key_bytes(),
                    &row,
                    &[],
                    WriteDurability::BufferedFast,
                )
                .unwrap();
        }
        engine.checkpoint().unwrap();
        let engine = RwLock::new(engine);
        let def = UniqueDef::new(vec![(1, ColCollation::Binary, ColumnAffinity::Text)]);
        let before = counter.load(Ordering::SeqCst);
        let params = Params {
            table_id: 1,
            vtab_token: None,
            durability,
            def: &def,
            chunk_rows: 8,
            budget_rows: usize::MAX,
        };
        let outcome = unique_migration::migrate(&engine, &params, &mut None);
        assert!(
            matches!(outcome, Outcome::Complete(g) if g != 0),
            "{outcome:?}"
        );
        counter.load(Ordering::SeqCst) - before
    }
    let sync = WriteDurability::SyncTransactional;
    let one = syncs("unique_mig_sync_one", 1, sync);
    let many = syncs("unique_mig_sync_many", 300, sync);
    assert!(one > 0, "a synchronous migration must reach the device");
    assert_eq!(many, one, "syncs must not grow with the number of rows");
    // A buffered table never waits for the device for its rows or its marker.
    let buffered_one = syncs(
        "unique_mig_sync_buffered1",
        1,
        WriteDurability::BufferedFast,
    );
    let buffered_many = syncs(
        "unique_mig_sync_buffered",
        300,
        WriteDurability::BufferedFast,
    );
    assert_eq!(buffered_many, buffered_one);
    assert!(buffered_many < one, "{buffered_many} vs {one}");
}

#[test]
fn a_transaction_already_open_skips_the_migration_and_keeps_the_scan() {
    let fx = legacy_fixture("unique_mig_open_tx", "");
    with_disabled_migration(|| {
        fx.conn
            .execute_batch(
                "CREATE VIRTUAL TABLE u USING aydb(table_id=2, \
                 columns='k TEXT PRIMARY KEY, a TEXT UNIQUE')",
            )
            .unwrap();
    });
    legacy_table(&fx, 3);
    let row = encode_row(&[SqlValue::Text("u1".into()), SqlValue::Text("ua".into())]);
    {
        let mut eng = fx.engine.write().unwrap();
        let pk = SqlValue::Text("u1".into()).to_key_bytes();
        eng.put_row(2, &pk, &row, &[], WriteDurability::BufferedFast)
            .unwrap();
        rowid_map::assign_synthetic_rowid(&mut eng, 2, &pk, WriteDurability::BufferedFast, false)
            .unwrap();
    }
    // The first write of the transaction migrates `t`; the engine transaction then covers `u`.
    fx.conn
        .execute_batch(
            "BEGIN; INSERT INTO t VALUES('n1','na',500,'nn','c'); \
             INSERT INTO u VALUES('u2','ub');",
        )
        .unwrap();
    assert!(marker(&fx).is_some());
    assert!(
        marker_of(&fx.engine, 2).is_none(),
        "skipped inside a transaction"
    );
    // The conflict check still works through the scan.
    assert!(
        fx.conn
            .execute_batch("INSERT INTO u VALUES('u3','ua')")
            .is_err()
    );
    fx.conn.execute_batch("COMMIT").unwrap();
    assert!(
        marker_of(&fx.engine, 2).is_none(),
        "commit does not migrate"
    );
    fx.conn
        .execute_batch("INSERT INTO u VALUES('u4','uc')")
        .unwrap();
    assert!(
        marker_of(&fx.engine, 2).is_some(),
        "the next transaction does"
    );
    let eng = fx.engine.read().unwrap();
    assert_eq!(
        eng.lookup_by_secondary_index(2, 0x8001, &[0x20, b'u', b'a'])
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn a_connection_with_a_read_snapshot_is_not_made_stale_by_the_migration() {
    let fx = legacy_fixture("unique_mig_snapshot", "");
    legacy_table(&fx, 4);
    fx.conn
        .execute_batch("BEGIN; SELECT count(*) FROM t;")
        .unwrap();
    // The write upgrades the open read; a migration commit before it would make it stale.
    fx.conn
        .execute_batch("INSERT INTO t VALUES('n1','na',500,'nn','c')")
        .unwrap();
    fx.conn.execute_batch("COMMIT").unwrap();
    drive(&fx);
    assert_index(&fx, "after the snapshot transaction");
}

#[test]
fn rolling_back_the_triggering_transaction_keeps_the_marker_and_the_index() {
    let fx = legacy_fixture("unique_mig_rollback", "");
    legacy_table(&fx, 5);
    fx.conn
        .execute_batch("BEGIN; INSERT INTO t VALUES('n1','na',500,'nn','c'); ROLLBACK;")
        .unwrap();
    assert!(marker(&fx).is_some());
    assert_eq!(rows_of(&fx.conn).len(), 5);
    assert_index(&fx, "after rollback");
}

#[test]
fn legacy_duplicates_get_an_entry_for_each_row() {
    let fx = legacy_fixture("unique_mig_duplicates", "");
    put_indexed_legacy_row(&fx, "k1", "dup", 1, "n1", "c");
    put_indexed_legacy_row(&fx, "k2", "dup", 2, "n2", "c");
    put_indexed_legacy_row(&fx, "k3", "other", 3, "n3", "c");
    drive(&fx);
    assert_index(&fx, "duplicates");
    let eng = fx.engine.read().unwrap();
    let mut pks = eng
        .lookup_by_secondary_index(1, 0x8001, &[0x20, b'd', b'u', b'p'])
        .unwrap();
    pks.sort();
    assert_eq!(pks.len(), 2);
}

fn corrupt_big_row_fixture(name: &str, policy: &str) -> (Fx, usize) {
    let dir = TempTestDir::new(name);
    {
        let engine = open_engine(&dir);
        let conn = with_disabled_migration(|| connect(&engine, 1, ""));
        let fx = Fx {
            dir: TempTestDir::new(&format!("{name}_unused")),
            engine: engine.clone(),
            conn,
            table_id: 1,
            capped: false,
        };
        for i in 0..5 {
            let a = if i == 2 {
                "x".repeat(8000)
            } else {
                format!("a{i}")
            };
            put_indexed_legacy_row(&fx, &format!("k{i}"), &a, i, &format!("n{i}"), "c");
        }
        engine.write().unwrap().checkpoint().unwrap();
        drop(fx);
    }
    // Damage the out-of-line value of the big row.
    let blob = std::fs::read_dir(&dir.path)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("blob_std_"))
        })
        .expect("the big row is stored out of line");
    let mut bytes = std::fs::read(&blob).unwrap();
    let mid = bytes.len() / 2;
    for b in &mut bytes[mid..mid + 64] {
        *b ^= 0xFF;
    }
    std::fs::write(&blob, bytes).unwrap();

    let engine = open_engine(&dir);
    let conn = connect(&engine, 1, policy);
    (
        Fx {
            dir,
            engine,
            conn,
            table_id: 1,
            capped: false,
        },
        5,
    )
}

#[test]
fn an_unreadable_row_stops_the_migration_without_failing_the_statement() {
    let (fx, _) = corrupt_big_row_fixture("unique_mig_corrupt_error", "on_corrupt=error, ");
    let before = fx.engine.read().unwrap().maintenance_failures();
    fx.conn
        .execute_batch("DELETE FROM t WHERE k='-no-such-row-'")
        .unwrap();
    assert!(marker(&fx).is_none(), "no marker over an unreadable row");
    {
        let eng = fx.engine.read().unwrap();
        assert_eq!(eng.maintenance_failures(), before + 1);
        assert!(eng.last_maintenance_error().is_some());
    }
    // The statement works (through the scan, which skips what it cannot conflict with) and the
    // table is not read again at every transaction.
    for _ in 0..3 {
        fx.conn
            .execute_batch("DELETE FROM t WHERE k='-no-such-row-'")
            .unwrap();
    }
    assert_eq!(
        fx.engine.read().unwrap().maintenance_failures(),
        before + 1,
        "one attempt per connection"
    );
    // A reconnect tries again.
    let again = connect(&fx.engine, 1, "on_corrupt=error, ");
    again
        .execute_batch("DELETE FROM t WHERE k='-no-such-row-'")
        .unwrap();
    assert_eq!(fx.engine.read().unwrap().maintenance_failures(), before + 2);
}

#[test]
fn an_unreadable_row_under_evict_is_skipped_and_the_rest_is_indexed() {
    let (fx, _) = corrupt_big_row_fixture("unique_mig_corrupt_evict", "on_corrupt=evict, ");
    drive(&fx);
    assert!(marker(&fx).is_some());
    // The corrupt row is evicted as soon as it is noticed; everything else is exact.
    fx.conn
        .execute_batch("DELETE FROM t WHERE k='-no-such-row-'")
        .unwrap();
    let rows = rows_of(&fx.conn);
    assert!(rows.len() >= 4);
    assert_index(&fx, "after evict");
}

#[test]
fn a_changed_definition_rebuilds_the_index_and_removes_the_stale_entries() {
    let dir = TempTestDir::new("unique_mig_definition");
    let engine = open_engine(&dir);
    let connect_u = |columns: &str| {
        let conn = SqliteConnection::open_in_memory().unwrap();
        conn.register_aydb_module_with_options(engine.clone(), false)
            .unwrap();
        conn.execute_batch(&format!(
            "CREATE VIRTUAL TABLE u USING aydb(table_id=2, columns='{columns}')"
        ))
        .unwrap();
        conn
    };
    let first = connect_u("k TEXT PRIMARY KEY, a TEXT UNIQUE, b TEXT");
    first
        .execute_batch("INSERT INTO u VALUES('k1','Ab','B1'); INSERT INTO u VALUES('k2','cd','B2')")
        .unwrap();
    let entry = |col: u16, key: &[u8]| {
        engine
            .read()
            .unwrap()
            .lookup_by_secondary_index(2, 0x8000 | col, key)
            .unwrap()
            .len()
    };
    assert_eq!(entry(1, &[0x20, b'A', b'b']), 1);
    let old_marker = marker_of(&engine, 2).unwrap();

    // Same column, different collation: the keys change.
    let nocase = connect_u("k TEXT PRIMARY KEY, a TEXT UNIQUE COLLATE NOCASE, b TEXT");
    nocase
        .execute_batch("DELETE FROM u WHERE k='-no-such-row-'")
        .unwrap();
    assert_ne!(marker_of(&engine, 2).unwrap(), old_marker);
    assert_eq!(entry(1, &[0x20, b'A', b'b']), 0, "stale entry removed");
    assert_eq!(entry(1, &[0x20, b'a', b'b']), 1);
    assert_eq!(entry(1, &[0x20, b'c', b'd']), 1);

    // Another column becomes the UNIQUE one: the old column's entries go away.
    let other = connect_u("k TEXT PRIMARY KEY, a TEXT, b TEXT UNIQUE");
    other
        .execute_batch("DELETE FROM u WHERE k='-no-such-row-'")
        .unwrap();
    assert_eq!(entry(1, &[0x20, b'a', b'b']), 0);
    assert_eq!(entry(2, &[0x20, b'B', b'1']), 1);
    let keys: Vec<Vec<u8>> = engine.read().unwrap().test_live_entry_keys(2).unwrap();
    assert_eq!(keys.len(), 2, "only the two entries of the new definition");
    let mut eng = engine.write().unwrap();
    let meta = eng
        .test_row_meta(2, &SqlValue::Text("k1".into()).to_key_bytes())
        .unwrap()
        .unwrap();
    assert_eq!(meta.secondary_keys.len(), 1);
    assert_eq!(meta.secondary_keys[0].0, 0x8002);
}

/// Index state of the small `u(k, a UNIQUE)` table used below.
fn assert_u_index(engine: &Engine, conn: &SqliteConnection, what: &str) {
    let rows = conn.query_all("SELECT k, a FROM u", &[]).unwrap();
    let mut want = std::collections::BTreeSet::new();
    let mut want_meta = std::collections::BTreeSet::new();
    for row in &rows {
        let pk = row[0].to_key_bytes();
        if row[1] != SqlValue::Null {
            want.insert(encode_secondary_index_key(
                2,
                0x8001,
                &row[1].to_key_bytes(),
                &pk,
            ));
            want_meta.insert(encode_row_meta_key(2, &pk));
        }
    }
    let eng = engine.read().unwrap();
    let got: std::collections::BTreeSet<Vec<u8>> =
        eng.test_live_entry_keys(2).unwrap().into_iter().collect();
    assert_eq!(got, want, "{what}: entries");
    let got_meta: std::collections::BTreeSet<Vec<u8>> = eng
        .test_live_keys(2, NS_ROW_META)
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(got_meta, want_meta, "{what}: 't' records");
}

#[test]
fn writers_between_chunks_keep_the_index_exact() {
    for seed in 0..30u64 {
        let dir = TempTestDir::new(&format!("unique_mig_interleave{seed}"));
        let engine = open_engine(&dir);
        let conn = SqliteConnection::open_in_memory().unwrap();
        conn.register_aydb_module_with_options(engine.clone(), false)
            .unwrap();
        with_disabled_migration(|| {
            conn.execute_batch(
                "CREATE VIRTUAL TABLE u USING aydb(table_id=2, \
                 columns='k TEXT PRIMARY KEY, a TEXT UNIQUE')",
            )
            .unwrap();
        });
        for i in 0..40 {
            let row = encode_row(&[
                SqlValue::Text(format!("k{i:02}")),
                SqlValue::Text(format!("a{i}")),
            ]);
            let mut eng = engine.write().unwrap();
            let pk = SqlValue::Text(format!("k{i:02}")).to_key_bytes();
            eng.put_row(2, &pk, &row, &[], WriteDurability::BufferedFast)
                .unwrap();
            rowid_map::assign_synthetic_rowid(
                &mut eng,
                2,
                &pk,
                WriteDurability::BufferedFast,
                false,
            )
            .unwrap();
        }
        let def = UniqueDef::new(vec![(1, ColCollation::Binary, ColumnAffinity::Text)]);
        let params = Params {
            table_id: 2,
            vtab_token: None,
            durability: WriteDurability::BufferedFast,
            def: &def,
            chunk_rows: 4,
            budget_rows: 4,
        };
        // Keeps `xBegin` from migrating on its own: this test is the only migrator.
        UNIQUE_MIGRATION_DISABLED.with(|flag| flag.set(true));
        let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut next = move |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };
        let mut cursor = None;
        let mut chunks = 0;
        loop {
            match unique_migration::migrate(&engine, &params, &mut cursor) {
                Outcome::Complete(_) => break,
                Outcome::Incomplete => {}
                other => panic!("{other:?}"),
            }
            chunks += 1;
            // Writers run while the lock is free: rows ahead of and behind the cursor change
            // value, disappear, appear and replace each other.
            for _ in 0..3 {
                let k = format!("k{:02}", next(44));
                let v = format!("a{}", next(50));
                let sql = match next(5) {
                    0 => format!("UPDATE u SET a='{v}' WHERE k='{k}'"),
                    1 => format!("DELETE FROM u WHERE k='{k}'"),
                    2 => format!("INSERT OR REPLACE INTO u VALUES('{k}','{v}')"),
                    3 => format!("UPDATE u SET a=NULL WHERE k='{k}'"),
                    _ => format!("INSERT OR IGNORE INTO u VALUES('{k}','{v}')"),
                };
                let _ = conn.execute_batch(&sql);
            }
        }
        UNIQUE_MIGRATION_DISABLED.with(|flag| flag.set(false));
        assert!(chunks >= 8, "the migration really ran in chunks");
        assert_u_index(&engine, &conn, &format!("seed {seed}"));
        // Idempotent: another full run changes nothing.
        let outcome = unique_migration::migrate(&engine, &params, &mut None);
        assert!(matches!(outcome, Outcome::Complete(g) if g != 0));
        assert_u_index(&engine, &conn, &format!("seed {seed} rerun"));
    }
}

#[test]
fn another_connections_transaction_makes_the_migration_stand_aside() {
    let fx = legacy_fixture("unique_mig_other_tx", "");
    legacy_table(&fx, 20);
    let other = connect(&fx.engine, 1, "");
    let def = std_def();
    let params = Params {
        table_id: 1,
        vtab_token: None,
        durability: WriteDurability::BufferedFast,
        def: &def,
        chunk_rows: 5,
        budget_rows: 5,
    };
    UNIQUE_MIGRATION_DISABLED.with(|flag| flag.set(true));
    let mut cursor = None;
    assert!(matches!(
        unique_migration::migrate(&fx.engine, &params, &mut cursor),
        Outcome::Incomplete
    ));
    other
        .execute_batch("BEGIN; INSERT INTO t VALUES('n1','na',500,'nn','c')")
        .unwrap();
    assert!(matches!(
        unique_migration::migrate(&fx.engine, &params, &mut cursor),
        Outcome::Skipped
    ));
    // The writer was not made to wait or fail for the migration's sake.
    other.execute_batch("COMMIT").unwrap();
    loop {
        match unique_migration::migrate(&fx.engine, &params, &mut cursor) {
            Outcome::Complete(_) => break,
            Outcome::Incomplete => {}
            o => panic!("{o:?}"),
        }
    }
    UNIQUE_MIGRATION_DISABLED.with(|flag| flag.set(false));
    assert_index(&fx, "after the other transaction");
}

#[test]
fn the_latch_stops_all_further_work() {
    use crate::index::encode_secondary_index_prefix;

    let fx = legacy_fixture("unique_mig_latch", "");
    legacy_table(&fx, 3);
    drive(&fx);

    // Part A: While `unique_marker_gen` is unchanged, `fx.conn`'s latch stops repeated scans/work
    // on subsequent writes. Inject an unindexed raw legacy row without changing `unique_marker_gen`
    // and verify a write on `fx.conn` does not re-scan/index it.
    put_indexed_legacy_row(&fx, "k_unindexed", "a_unindexed", 999, "n_unindexed", "c");
    fx.conn
        .execute_batch("DELETE FROM t WHERE k='-no-such-row-'")
        .unwrap();
    let prefix_b = encode_secondary_index_prefix(1, 0x8002);
    let pk_unindexed = SqlValue::Text("k_unindexed".into()).to_key_bytes();
    assert!(
        !fx.engine
            .write()
            .unwrap()
            .test_live_entry_keys(1)
            .unwrap()
            .iter()
            .any(|k| k.starts_with(&prefix_b) && k.ends_with(&pk_unindexed)),
        "unchanged unique_marker_gen must keep unique_ready_gen latched and skip re-migration"
    );

    // Part B (R3-H3): Removing the marker behind the connection's back bumps `unique_marker_gen`,
    // so `fx.conn` detects the stale generation on its next write, invalidates its latch, and
    // rebuilds the index including the unindexed row.
    fx.engine
        .write()
        .unwrap()
        .remove_unique_marker(1, WriteDurability::BufferedFast)
        .unwrap();
    fx.conn
        .execute_batch("DELETE FROM t WHERE k='-no-such-row-'")
        .unwrap();
    assert!(marker(&fx).is_some());
    assert_index(&fx, "rebuilt after marker removal");
}

#[test]
fn a_table_without_unique_columns_never_gets_a_marker() {
    let dir = TempTestDir::new("unique_mig_none");
    let engine = open_engine(&dir);
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(engine.clone(), false)
        .unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE p USING aydb(table_id=3, columns='k TEXT PRIMARY KEY, v TEXT')",
    )
    .unwrap();
    conn.execute_batch("INSERT INTO p VALUES('a','1')").unwrap();
    assert!(marker_of(&engine, 3).is_none());
}

#[test]
fn migrate_after_pending_group_commit_preserves_new_unique_entry() {
    use crate::engine::CommitStep;
    use crate::vtab::unique_key::UniqueDef;
    use crate::vtab::unique_migration::{Outcome, Params, migrate};

    let dir = TempTestDir::new("unique_mig_pending_group");
    let engine = open_engine(&dir);
    let pk = SqlValue::Integer(1).to_key_bytes();
    let def = UniqueDef::new(vec![(1, ColCollation::Binary, ColumnAffinity::Text)]);
    let row_old = encode_row(&[SqlValue::Integer(1), SqlValue::Text("old".into())]);
    let row_new = encode_row(&[SqlValue::Integer(1), SqlValue::Text("new".into())]);
    let old_keys = def.entries(&row_old).unwrap();
    let new_keys = def.entries(&row_new).unwrap();

    {
        let mut eng = engine.write().unwrap();
        eng.put_row(
            1,
            &pk,
            &row_old,
            &old_keys,
            WriteDurability::SyncTransactional,
        )
        .unwrap();

        eng.begin_transaction_for_conn(1).unwrap();
        eng.put_row(
            1,
            &pk,
            &row_new,
            &new_keys,
            WriteDurability::SyncTransactional,
        )
        .unwrap();
        eng.prepare_commit_transaction(WriteDurability::SyncTransactional)
            .unwrap();
        assert!(matches!(
            eng.begin_commit_for_conn(1).unwrap(),
            CommitStep::AwaitingGroup { .. }
        ));
        assert_eq!(
            eng.get_row(1, &pk).unwrap().as_deref(),
            Some(row_old.as_slice())
        );
    }

    let params = Params {
        table_id: 1,
        vtab_token: None,
        durability: WriteDurability::SyncTransactional,
        def: &def,
        chunk_rows: 16,
        budget_rows: 100,
    };
    let mut cursor = None;
    assert!(matches!(
        migrate(&engine, &params, &mut cursor),
        Outcome::Complete(g) if g != 0
    ));

    let eng = engine.read().unwrap();
    assert_eq!(
        eng.lookup_by_secondary_index(1, 0x8001, &SqlValue::Text("new".into()).to_key_bytes())
            .unwrap(),
        vec![pk.clone()]
    );
    assert!(
        eng.lookup_by_secondary_index(1, 0x8001, &SqlValue::Text("old".into()).to_key_bytes())
            .unwrap()
            .is_empty()
    );
    assert!(
        eng.unique_marker_view(ReadView::Committed, 1)
            .unwrap()
            .is_some()
    );
}

#[test]
fn new_empty_unique_table_writes_marker_atomically_on_create_and_avoids_scan_in_transaction() {
    use crate::engine::TABLE_SCAN_ENTRIES_COPIED;

    let fx = fixture("unique_atomic_create", "");
    assert_eq!(marker(&fx), Some(std_def().marker_value()));

    // 1. Creating a brand-new UNIQUE table inside BEGIN and bulk-inserting avoids O(N^2) scans.
    fx.conn
        .execute_batch(
            "BEGIN;
             CREATE VIRTUAL TABLE t1 USING aydb(table_id=2,
                 columns='k TEXT PRIMARY KEY, a TEXT UNIQUE');",
        )
        .unwrap();
    assert_eq!(
        fx.engine
            .read()
            .unwrap()
            .unique_marker_view(ReadView::Owner, 2)
            .unwrap(),
        Some(UniqueDef::new(vec![(1, ColCollation::Binary, ColumnAffinity::Text)]).marker_value())
    );
    TABLE_SCAN_ENTRIES_COPIED.with(|c| c.set(0));
    for i in 0..200 {
        fx.conn
            .execute_batch(&format!("INSERT INTO t1 VALUES('k{i:03}','a{i:03}')"))
            .unwrap();
    }
    assert!(
        fx.conn
            .execute_batch("INSERT INTO t1 VALUES('dup','a050')")
            .is_err()
    );
    assert_eq!(TABLE_SCAN_ENTRIES_COPIED.with(|c| c.get()), 0);
    fx.conn.execute_batch("COMMIT").unwrap();
    assert!(marker_of(&fx.engine, 2).is_some());

    // 2. Same when another write opened the transaction BEFORE CREATE VIRTUAL TABLE, plus ROLLBACK.
    fx.conn
        .execute_batch(
            "BEGIN;
             INSERT INTO t VALUES('seed','sa',1,'sn','c');
             CREATE VIRTUAL TABLE t2 USING aydb(table_id=3,
                 columns='k TEXT PRIMARY KEY, a TEXT UNIQUE');",
        )
        .unwrap();
    TABLE_SCAN_ENTRIES_COPIED.with(|c| c.set(0));
    for i in 0..200 {
        fx.conn
            .execute_batch(&format!("INSERT INTO t2 VALUES('k{i:03}','b{i:03}')"))
            .unwrap();
    }
    assert_eq!(TABLE_SCAN_ENTRIES_COPIED.with(|c| c.get()), 0);
    fx.conn.execute_batch("COMMIT").unwrap();
    assert!(marker_of(&fx.engine, 3).is_some());

    fx.conn
        .execute_batch(
            "BEGIN;
             INSERT INTO t VALUES('seed2','sa2',2,'sn2','c');
             CREATE VIRTUAL TABLE t3 USING aydb(table_id=4,
                 columns='k TEXT PRIMARY KEY, a TEXT UNIQUE');
             INSERT INTO t3 VALUES('k0','v0');
             ROLLBACK;",
        )
        .unwrap();
    assert!(marker_of(&fx.engine, 4).is_none());
}

#[test]
fn attaching_unique_vtab_to_nonempty_explicit_table_id_does_not_write_marker() {
    let dir = TempTestDir::new("unique_nonempty_explicit_id");
    let engine = open_engine(&dir);
    let pk1 = SqlValue::Text("k1".into()).to_key_bytes();
    let pk2 = SqlValue::Text("k2".into()).to_key_bytes();
    let pk3 = SqlValue::Text("k3".into()).to_key_bytes();
    {
        let mut eng = engine.write().unwrap();
        for (pk, a) in [(&pk1, "dup_a"), (&pk2, "b2"), (&pk3, "c3")] {
            let row = encode_row(&[
                SqlValue::Text(String::from_utf8(pk[1..].to_vec()).unwrap()),
                SqlValue::Text(a.into()),
            ]);
            eng.put_row(9, pk, &row, &[], WriteDurability::BufferedFast)
                .unwrap();
            rowid_map::assign_synthetic_rowid(
                &mut eng,
                9,
                pk,
                WriteDurability::BufferedFast,
                false,
            )
            .unwrap();
        }
    }

    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(engine.clone(), false)
        .unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE legacy9 USING aydb(table_id=9,
             columns='k TEXT PRIMARY KEY, a TEXT UNIQUE')",
    )
    .unwrap();
    // Attaching existing raw rows must NOT forge a UNIQUE completion marker before migration.
    assert!(marker_of(&engine, 9).is_none());

    // Duplicate insert fails (via migration or scan) and triggers migration so marker appears.
    assert!(
        conn.execute_batch("INSERT INTO legacy9 VALUES('k4','dup_a')")
            .is_err()
    );
    assert!(marker_of(&engine, 9).is_some());
    let eng = engine.read().unwrap();
    assert_eq!(
        eng.lookup_by_secondary_index(9, 0x8001, &[0x20, b'd', b'u', b'p', b'_', b'a'])
            .unwrap(),
        vec![pk1]
    );
}

#[test]
fn unique_migration_chunk_commits_in_single_wal_batch_and_recovers() {
    let dir = TempTestDir::new("unique_mig_single_batch");
    let def = UniqueDef::new(vec![
        (1, ColCollation::Binary, ColumnAffinity::Text),
        (2, ColCollation::NoCase, ColumnAffinity::Text),
    ]);
    {
        let engine = open_engine(&dir);
        {
            let mut eng = engine.write().unwrap();
            for i in 0..200 {
                let k = format!("k{i:03}");
                let pk = SqlValue::Text(k.clone()).to_key_bytes();
                let a = if i % 10 == 0 {
                    SqlValue::Null
                } else {
                    SqlValue::Text(format!("A{i:03}"))
                };
                let n = SqlValue::Text(format!("N{i:03}"));
                let c = SqlValue::Text("declared".into());
                let row = encode_row(&[SqlValue::Text(k), a, n, c.clone()]);
                // Mix legacy rows with and without declared-index `'t'` metadata.
                let declared = if i % 2 == 0 {
                    vec![(1u16, c.to_key_bytes())]
                } else {
                    Vec::new()
                };
                eng.put_row(1, &pk, &row, &declared, WriteDurability::BufferedFast)
                    .unwrap();
            }
            eng.checkpoint().unwrap();
        }

        let lsn_before = engine.read().unwrap().next_lsn();
        let params = Params {
            table_id: 1,
            vtab_token: None,
            durability: WriteDurability::SyncTransactional,
            def: &def,
            chunk_rows: 512,
            budget_rows: 512,
        };
        let outcome = unique_migration::migrate(&engine, &params, &mut None);
        assert!(
            matches!(outcome, Outcome::Complete(g) if g != 0),
            "{outcome:?}"
        );

        let lsn_after = engine.read().unwrap().next_lsn();
        // 1 WAL batch for the entire 200-row chunk + 1 WAL batch for the completion marker.
        assert_eq!(
            lsn_after - lsn_before,
            2,
            "expected single chunk batch + single marker batch, consumed {} LSNs",
            lsn_after - lsn_before
        );
    }

    // Reopen from disk and verify every row's UNIQUE entries and `'t'` record survived.
    let reopened = open_engine(&dir);
    let mut eng = reopened.write().unwrap();
    assert_eq!(
        eng.unique_marker_view(ReadView::Committed, 1).unwrap(),
        Some(def.marker_value())
    );
    for i in 0..200 {
        let pk = SqlValue::Text(format!("k{i:03}")).to_key_bytes();
        let n_key = SqlValue::Text(format!("n{i:03}")).to_key_bytes();
        assert_eq!(
            eng.lookup_by_secondary_index(1, 0x8002, &n_key).unwrap(),
            vec![pk.clone()]
        );
        if i % 10 != 0 {
            let a_key = SqlValue::Text(format!("A{i:03}")).to_key_bytes();
            assert_eq!(
                eng.lookup_by_secondary_index(1, 0x8001, &a_key).unwrap(),
                vec![pk.clone()]
            );
        }
        let meta = eng.test_row_meta(1, &pk).unwrap().unwrap();
        let expected_ids: Vec<u16> = match (i % 2 == 0, i % 10 != 0) {
            (true, true) => vec![1, 0x8001, 0x8002],
            (true, false) => vec![1, 0x8002],
            (false, true) => vec![0x8001, 0x8002],
            (false, false) => vec![0x8002],
        };
        let got_ids: Vec<u16> = meta.secondary_keys.iter().map(|p| p.0).collect();
        assert_eq!(got_ids, expected_ids, "row {i}");
    }
}

#[test]
fn reconcile_unique_keys_batch_splits_sub_batches_cleanly_on_small_wal_ring() {
    let dir = TempTestDir::new("unique_mig_small_wal_split");
    let fs = Arc::new(OsFs::open(&dir.path, true).unwrap());
    let mut cfg = EngineConfig::default();
    cfg.sync_wal_size_bytes = 32 * 1024;
    cfg.buf_wal_size_bytes = 32 * 1024;
    let mut eng = StorageEngine::open(fs, cfg).unwrap();

    let mut batch_rows = Vec::new();
    for i in 0..160u32 {
        let pk = format!("pk{i:04}_pad_to_trigger_sub_batch_split").into_bytes();
        let row = vec![b'r'; 200];
        eng.put_row(1, &pk, &row, &[], WriteDurability::BufferedFast)
            .unwrap();
        let desired = vec![(0x8001u16, format!("val_{i:04}").into_bytes())];
        batch_rows.push((pk, row.len(), desired));
    }

    let lsn_before = eng.next_lsn();
    let updated = eng
        .reconcile_unique_keys_batch(1, &batch_rows, WriteDurability::BufferedFast)
        .unwrap();
    assert_eq!(updated, 160);
    let batches = eng.next_lsn() - lsn_before;
    assert!(
        (2..10).contains(&batches),
        "expected a few bounded sub-batches on 32 KB WAL ring, got {batches}"
    );
}

#[test]
fn stale_vtab_token_skips_migration_without_touching_replacement_table() {
    let fx = legacy_fixture("unique_mig_stale_token", "");
    legacy_table(&fx, 10);

    let (old_token, _conn_id) = {
        let mut eng = fx.engine.write().unwrap();
        let plan = eng.plan_vtab_registration("t_old", Some(2)).unwrap();
        let (tid, tok) = eng
            .register_vtab_plan(plan, WriteDurability::BufferedFast, None, None)
            .unwrap();
        assert_eq!(tid, 2);
        for i in 0..8 {
            let pk = SqlValue::Text(format!("p{i:02}")).to_key_bytes();
            let row = encode_row(&[
                SqlValue::Text(format!("p{i:02}")),
                SqlValue::Text(format!("a{i:02}")),
                SqlValue::Integer(i as i64),
                SqlValue::Text(format!("N{i:02}")),
                SqlValue::Text("c".into()),
            ]);
            eng.put_row(2, &pk, &row, &[], WriteDurability::BufferedFast)
                .unwrap();
        }
        (tok, 0usize)
    };

    let def = std_def();
    // Invalid/unregistered token must skip cleanly.
    let stale_params = Params {
        table_id: 2,
        vtab_token: Some((old_token.wrapping_add(999), 0xDEADusize)),
        durability: WriteDurability::BufferedFast,
        def: &def,
        chunk_rows: 3,
        budget_rows: 3,
    };
    let mut cursor = None;
    assert!(matches!(
        unique_migration::migrate(&fx.engine, &stale_params, &mut cursor),
        Outcome::Skipped
    ));
    assert!(marker_of(&fx.engine, 2).is_none());
    assert!(
        fx.engine
            .read()
            .unwrap()
            .test_live_entry_keys(2)
            .unwrap()
            .is_empty()
    );

    // Dropping and recreating `table_id = 2` between chunks invalidates `old_token`, so
    // `migrate` returns `Outcome::Skipped` without mutating the replacement table's index.
    let active_params = Params {
        table_id: 2,
        vtab_token: Some((old_token, 0xCAFEusize)),
        durability: WriteDurability::BufferedFast,
        def: &def,
        chunk_rows: 3,
        budget_rows: 3,
    };
    let mut cursor = None;
    assert!(matches!(
        unique_migration::migrate(&fx.engine, &active_params, &mut cursor),
        Outcome::Incomplete
    ));
    {
        let mut eng = fx.engine.write().unwrap();
        eng.drop_table(2, Some("t_old")).unwrap();
        let plan = eng.plan_vtab_registration("t_new", Some(2)).unwrap();
        eng.register_vtab_plan(plan, WriteDurability::BufferedFast, None, None)
            .unwrap();
        let pk = SqlValue::Text("r0".into()).to_key_bytes();
        let row = encode_row(&[
            SqlValue::Text("r0".into()),
            SqlValue::Text("ra0".into()),
            SqlValue::Integer(0),
            SqlValue::Text("RN0".into()),
            SqlValue::Text("c".into()),
        ]);
        eng.put_row(2, &pk, &row, &[], WriteDurability::BufferedFast)
            .unwrap();
    }
    assert!(matches!(
        unique_migration::migrate(&fx.engine, &active_params, &mut cursor),
        Outcome::Skipped
    ));
    assert!(marker_of(&fx.engine, 2).is_none());
    assert!(
        fx.engine
            .read()
            .unwrap()
            .test_live_entry_keys(2)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn removing_all_unique_columns_clears_marker_across_autocommit_and_snapshot_upgrade() {
    for snapshot_upgrade in [false, true] {
        let dir = TempTestDir::new(&format!("unique_mig_clear_marker_{snapshot_upgrade}"));
        let engine = open_engine(&dir);
        let connect_cols = |columns: &str| {
            let conn = SqliteConnection::open_in_memory().unwrap();
            conn.register_aydb_module_with_options(engine.clone(), false)
                .unwrap();
            conn.execute_batch(&format!(
                "CREATE VIRTUAL TABLE u USING aydb(table_id=2, columns='{columns}')"
            ))
            .unwrap();
            conn
        };

        let first = connect_cols("k TEXT PRIMARY KEY, a TEXT UNIQUE");
        first
            .execute_batch("INSERT INTO u VALUES('k1','dup')")
            .unwrap();
        assert!(marker_of(&engine, 2).is_some());
        drop(first);

        let no_unique = connect_cols("k TEXT PRIMARY KEY, a TEXT");
        if snapshot_upgrade {
            // Snapshot write-upgrade skips `migrate_unique_index_before_begin`, so `vtab_update`
            // removes the marker transactionally; rolling back must keep the stale marker intact.
            no_unique
                .execute_batch(
                    "BEGIN; SELECT * FROM u; INSERT INTO u VALUES('k_rb','dup'); ROLLBACK;",
                )
                .unwrap();
            assert!(
                marker_of(&engine, 2).is_some(),
                "rolled-back snapshot write must not drop marker prematurely"
            );
            no_unique
                .execute_batch("BEGIN; SELECT * FROM u; INSERT INTO u VALUES('k2','dup'); COMMIT;")
                .unwrap();
        } else {
            no_unique
                .execute_batch("INSERT INTO u VALUES('k2','dup')")
                .unwrap();
        }
        assert!(
            marker_of(&engine, 2).is_none(),
            "stale UNIQUE marker must be removed once UNIQUE columns are removed"
        );
        drop(no_unique);

        // Reconnecting with UNIQUE again must rebuild and enforce UNIQUE instead of trusting an
        // obsolete marker.
        let re_unique = connect_cols("k TEXT PRIMARY KEY, a TEXT UNIQUE");
        assert!(
            re_unique
                .execute_batch("INSERT INTO u VALUES('k3','dup')")
                .is_err(),
            "UNIQUE violation must still be caught after marker cleanup and rebuild"
        );
        assert!(marker_of(&engine, 2).is_some());
    }
}

#[test]
fn reconcile_unique_keys_batch_skips_queued_corrupt_eviction_on_capped_table() {
    use crate::engine::CorruptPolicy;

    let dir = TempTestDir::new("unique_mig_capped_corrupt_evict");
    let fs = Arc::new(OsFs::open(&dir.path, true).unwrap());
    let mut cfg = EngineConfig::default();
    cfg.inline_threshold_bytes = 64;
    let mut eng = StorageEngine::open(fs, cfg.clone()).unwrap();
    eng.register_capped_table(7, 1 << 20).unwrap();
    eng.set_table_corrupt_policy(7, CorruptPolicy::Evict);

    let pk1 = SqlValue::Text("k1".into()).to_key_bytes();
    let pk2 = SqlValue::Text("k2".into()).to_key_bytes();
    let val1 = vec![0xAAu8; 200];
    let val2 = b"ok".to_vec();
    eng.put_row(7, &pk1, &val1, &[], WriteDurability::BufferedFast)
        .unwrap();
    eng.put_row(7, &pk2, &val2, &[], WriteDurability::BufferedFast)
        .unwrap();
    eng.flush_memtable().unwrap();
    let k2_only_bytes = (pk2.len() + val2.len()) as u64;
    drop(eng);

    // Corrupt `blob_lru` so reading `k1` under `CorruptPolicy::Evict` queues its eviction without
    // deleting it yet.
    let lru_blob = std::fs::read_dir(&dir.path)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("blob_lru_"))
        })
        .unwrap();
    let mut bytes = std::fs::read(&lru_blob).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    std::fs::write(&lru_blob, bytes).unwrap();

    let fs2 = Arc::new(OsFs::open(&dir.path, true).unwrap());
    let mut eng = StorageEngine::open(fs2, cfg).unwrap();
    eng.set_table_corrupt_policy(7, CorruptPolicy::Evict);
    assert_eq!(eng.get_row(7, &pk1).unwrap(), None);
    assert!(eng.has_pending_corrupt_evictions());

    // Even if `batch_rows` already captured `(pk1, val1.len(), ...)`, `reconcile_unique_keys_batch`
    // drains `k1` first and must cleanly skip it without failing capped-table metadata lookup or
    // writing zombie UNIQUE entries.
    let batch_rows = vec![
        (pk1.clone(), val1.len(), vec![(0x8001u16, b"u1".to_vec())]),
        (pk2.clone(), val2.len(), vec![(0x8001u16, b"u2".to_vec())]),
    ];
    let updated = eng
        .reconcile_unique_keys_batch(7, &batch_rows, WriteDurability::BufferedFast)
        .unwrap();
    assert_eq!(updated, 1);
    assert!(!eng.has_pending_corrupt_evictions());
    assert!(
        eng.lookup_by_secondary_index(7, 0x8001, b"u1")
            .unwrap()
            .is_empty()
    );
    assert!(eng.test_row_meta(7, &pk1).unwrap().is_none());
    assert_eq!(
        eng.lookup_by_secondary_index(7, 0x8001, b"u2").unwrap(),
        vec![pk2.clone()]
    );
    assert!(eng.test_row_meta(7, &pk2).unwrap().is_some());
    assert_eq!(
        eng.capped_table_state(7).unwrap().current_logical_bytes,
        k2_only_bytes
    );
}

#[test]
fn rejected_snapshot_writes_preserve_marker_and_schema_change_invalidates_it() {
    let dir = TempTestDir::new("unique_mig_reject_and_schema_change");
    let engine = open_engine(&dir);
    let connect_cols = |columns: &str| {
        let conn = SqliteConnection::open_in_memory().unwrap();
        conn.register_aydb_module_with_options(engine.clone(), false)
            .unwrap();
        conn.execute_batch(&format!(
            "CREATE VIRTUAL TABLE u USING aydb(table_id=2, columns='{columns}')"
        ))
        .unwrap();
        conn
    };

    let first = connect_cols("k TEXT PRIMARY KEY NOT NULL, a TEXT UNIQUE NOT NULL, b TEXT");
    first
        .execute_batch("INSERT INTO u VALUES('k1','a1','b1')")
        .unwrap();
    let initial_marker = marker_of(&engine, 2).expect("initial UNIQUE(a) marker");
    drop(first);

    // Reconnect without UNIQUE; failed/ignored writes after snapshot upgrade must leave the
    // marker untouched if the transaction commits with no actual mutation.
    let no_unique = connect_cols("k TEXT PRIMARY KEY NOT NULL, a TEXT NOT NULL, b TEXT");
    no_unique
        .execute_batch(
            "BEGIN; SELECT * FROM u;
             INSERT OR IGNORE INTO u VALUES('k1','a_new','b_new');
             INSERT OR IGNORE INTO u VALUES('k2',NULL,'b_new');",
        )
        .unwrap();
    assert!(
        no_unique
            .execute_batch("INSERT INTO u VALUES('k1','dup_pk','b2')")
            .is_err()
    );
    no_unique.execute_batch("COMMIT;").unwrap();
    assert_eq!(
        marker_of(&engine, 2).as_deref(),
        Some(initial_marker.as_slice()),
        "rejected writes must not drop the UNIQUE marker"
    );
    drop(no_unique);

    // An unsupported legacy CHECK table attached via xConnect also fails before mutating.
    let schema_dir = TempTestDir::new("unique_mig_reject_check_schema");
    let schema_path = schema_dir.path.join("schema.db");
    {
        let c = SqliteConnection::open_file(&schema_path).unwrap();
        c.register_aydb_module_with_options(engine.clone(), false)
            .unwrap();
        c.disable_defensive_mode_for_test();
        c.execute_batch(
            "CREATE VIRTUAL TABLE u USING aydb(table_id=2, columns='k TEXT PRIMARY KEY NOT NULL, a TEXT NOT NULL, b TEXT');
             PRAGMA writable_schema = ON;
             UPDATE sqlite_master
                SET sql = replace(sql, 'b TEXT', 'b TEXT CHECK(length(b) > 0)')
              WHERE name = 'u';",
        )
        .unwrap();
    }
    {
        let with_check = SqliteConnection::open_file(&schema_path).unwrap();
        with_check
            .register_aydb_module_with_options(engine.clone(), false)
            .unwrap();
        with_check.execute_batch("BEGIN; SELECT * FROM u;").unwrap();
        assert!(
            with_check
                .execute_batch("INSERT INTO u VALUES('k2','a2','ok')")
                .is_err()
        );
        with_check.execute_batch("COMMIT;").unwrap();
        assert_eq!(
            marker_of(&engine, 2).as_deref(),
            Some(initial_marker.as_slice()),
            "unsupported table write failure must not drop the UNIQUE marker"
        );
    }

    // Changing UNIQUE(a) -> UNIQUE(b) and committing a write under snapshot upgrade must remove
    // the stale UNIQUE(a) marker even though migration was skipped at xBegin.
    let swapped = connect_cols("k TEXT PRIMARY KEY NOT NULL, a TEXT NOT NULL, b TEXT UNIQUE");
    swapped
        .execute_batch(
            "BEGIN; SELECT * FROM u;
             INSERT INTO u VALUES('k2','a1','b2');
             COMMIT;",
        )
        .unwrap();
    assert_eq!(
        marker_of(&engine, 2),
        None,
        "mutating write with mismatched UNIQUE schema must clear stale prior marker"
    );
    drop(swapped);

    // Reconnecting with UNIQUE(a) again must rebuild/scan and catch the duplicate `'a1'`.
    let restored = connect_cols("k TEXT PRIMARY KEY NOT NULL, a TEXT UNIQUE NOT NULL, b TEXT");
    assert!(
        restored
            .execute_batch("INSERT INTO u VALUES('k3','a1','b3')")
            .is_err(),
        "stale marker must not prevent catching duplicate `'a1'` after schema reverts"
    );
}

#[test]
fn connect_table_does_not_latch_uncommitted_owner_marker() {
    let dir = TempTestDir::new("connect_uncommitted_marker");
    let engine = open_engine(&dir);
    let c_args = [
        CString::new("aydb").unwrap(),
        CString::new("main").unwrap(),
        CString::new("t").unwrap(),
        CString::new("table_id=4").unwrap(),
        CString::new("columns='k TEXT PRIMARY KEY, a TEXT UNIQUE'").unwrap(),
    ];
    let c_ptrs: Vec<*const core::ffi::c_char> = c_args.iter().map(|s| s.as_ptr()).collect();
    let ddl = unsafe {
        crate::vtab::ddl::parse_vtab_ddl(c_ptrs.len() as core::ffi::c_int, c_ptrs.as_ptr())
    }
    .unwrap();

    // Create a persisted empty table with its marker removed so a transaction can write an
    // uncommitted marker on it.
    {
        let mut eng = engine.write().unwrap();
        let plan = eng
            .plan_vtab_registration(&ddl.table_name, Some(4))
            .unwrap();
        let (tid, _) = eng
            .register_vtab_plan(plan, ddl.durability, None, None)
            .unwrap();
        assert_eq!(tid, 4);
    }

    let conn_id = 0x1234usize;
    let connected_ready = {
        let mut eng = engine.write().unwrap();
        eng.begin_vtab_transaction(conn_id, 0x5678).unwrap();
        let def =
            UniqueDef::from_columns(&ddl.col_unique, &ddl.col_collations, &ddl.col_affinities);
        eng.write_unique_marker(4, def.marker_value(), WriteDurability::BufferedFast)
            .unwrap();
        let connected = super::connect_table(&mut eng, conn_id, &ddl, false)
            .unwrap()
            .expect("persisted table connects in active tx");
        connected.unique_ready_gen
    };
    assert_eq!(
        connected_ready, 0,
        "uncommitted owner-only UNIQUE marker must never latch unique_ready_gen at connect"
    );
    {
        let mut eng = engine.write().unwrap();
        eng.rollback_transaction().unwrap();
    }
}

#[test]
fn cross_connection_stale_unique_latch_invalidates_reads_and_conflict_checks() {
    // R3-H3 Case 1: conn1 latches UNIQUE(a) and pre-prepares a SELECT WHERE a = ?.
    // conn2 connects without UNIQUE, invalidating the marker and inserting rows.
    // conn1 must reject duplicates and return conn2's rows in both ad-hoc and pre-prepared queries.
    use crate::engine::TABLE_SCAN_ENTRIES_COPIED;

    let dir = TempTestDir::new("r3_h3_case1");
    let engine = open_engine(&dir);

    let conn1 = SqliteConnection::open_in_memory().unwrap();
    conn1.register_aydb_module(Arc::clone(&engine)).unwrap();
    conn1
        .execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id = 1, columns = 'k TEXT PRIMARY KEY, a TEXT UNIQUE');
             INSERT INTO t VALUES ('k1', 'dup');",
        )
        .unwrap();

    // Confirm conn1 is currently using PLAN_UNIQUE_EQ on a prepared statement.
    let mut prepared_sel = conn1.prepare("SELECT k FROM t WHERE a = ?1").unwrap();
    TABLE_SCAN_ENTRIES_COPIED.with(|c| c.set(0));
    assert_eq!(
        prepared_sel.query(&[SqlValue::Text("dup".into())]).unwrap(),
        vec![vec![SqlValue::Text("k1".into())]]
    );
    assert_eq!(TABLE_SCAN_ENTRIES_COPIED.with(|c| c.get()), 0);

    // conn2 connects without UNIQUE, writes duplicate 'dup' and unique-to-conn2 'only_c2'.
    let conn2 = SqliteConnection::open_in_memory().unwrap();
    conn2.register_aydb_module(Arc::clone(&engine)).unwrap();
    conn2
        .execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id = 1, columns = 'k TEXT PRIMARY KEY, a TEXT');
             INSERT INTO t VALUES ('k2', 'dup');
             INSERT INTO t VALUES ('k3', 'only_c2');",
        )
        .unwrap();
    assert!(marker_of(&engine, 1).is_none());

    // Pre-prepared PLAN_UNIQUE_EQ statement on conn1 must fall back to full scan at xFilter time.
    assert_eq!(
        prepared_sel
            .query(&[SqlValue::Text("only_c2".into())])
            .unwrap(),
        vec![vec![SqlValue::Text("k3".into())]]
    );
    // Ad-hoc query on conn1 must also find conn2's row and both duplicates.
    assert_eq!(
        conn1
            .query_all("SELECT k FROM t WHERE a = 'only_c2'", &[])
            .unwrap(),
        vec![vec![SqlValue::Text("k3".into())]]
    );
    assert_eq!(
        conn1
            .query_all("SELECT k FROM t WHERE a = 'dup' ORDER BY k", &[])
            .unwrap(),
        vec![
            vec![SqlValue::Text("k1".into())],
            vec![SqlValue::Text("k2".into())],
        ]
    );
    // Disable migration briefly so conn1's conflict check must rely on scan rather than rebuilding
    // a new marker on top of already-duplicated 'dup', and still catch the existing 'dup'.
    let ins_err =
        with_disabled_migration(|| conn1.execute_batch("INSERT INTO t VALUES ('k_bad', 'dup')"));
    assert!(
        ins_err.is_err(),
        "conn1 must not trust stale latch and must reject duplicate 'dup'"
    );
}

#[test]
fn cross_connection_unique_migration_and_empty_schema_invalidation_stay_consistent() {
    // R3-H3 Case 2: conn_nonuniq connects without UNIQUE (latched at initial gen), conn_uniq builds
    // the UNIQUE(a) marker, then conn_nonuniq writes a new row and invalidates the marker.
    // Both conn_uniq and fresh connections must detect the invalidation and see all rows.
    let dir = TempTestDir::new("r3_h3_case2");
    let engine = open_engine(&dir);

    let conn_nonuniq = SqliteConnection::open_in_memory().unwrap();
    conn_nonuniq
        .register_aydb_module(Arc::clone(&engine))
        .unwrap();
    conn_nonuniq
        .execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id = 1, columns = 'k TEXT PRIMARY KEY, a TEXT');
             INSERT INTO t VALUES ('k1', 'seed');",
        )
        .unwrap();
    assert!(marker_of(&engine, 1).is_none());

    // conn_uniq migrates and latches on UNIQUE(a).
    let conn_uniq = SqliteConnection::open_in_memory().unwrap();
    conn_uniq.register_aydb_module(Arc::clone(&engine)).unwrap();
    conn_uniq
        .execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id = 1, columns = 'k TEXT PRIMARY KEY, a TEXT UNIQUE');
             DELETE FROM t WHERE k = '-no-such-row-';",
        )
        .unwrap();
    assert!(marker_of(&engine, 1).is_some());

    // conn_nonuniq inserts a second 'seed' row: must see the new marker generation and remove it!
    conn_nonuniq
        .execute_batch("INSERT INTO t VALUES ('k2', 'seed')")
        .unwrap();
    assert!(
        marker_of(&engine, 1).is_none(),
        "non-unique writer must remove UNIQUE marker built by another connection"
    );

    // conn_uniq must see both 'k1' and 'k2' and catch conflicts via scan.
    assert_eq!(
        conn_uniq
            .query_all("SELECT k FROM t WHERE a = 'seed' ORDER BY k", &[])
            .unwrap(),
        vec![
            vec![SqlValue::Text("k1".into())],
            vec![SqlValue::Text("k2".into())],
        ]
    );
    let err1 =
        with_disabled_migration(|| conn_uniq.execute_batch("INSERT INTO t VALUES ('k3', 'seed')"));
    assert!(err1.is_err());

    let conn_fresh = SqliteConnection::open_in_memory().unwrap();
    conn_fresh
        .register_aydb_module(Arc::clone(&engine))
        .unwrap();
    conn_fresh
        .execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id = 1, columns = 'k TEXT PRIMARY KEY, a TEXT UNIQUE');",
        )
        .unwrap();
    assert_eq!(
        conn_fresh
            .query_all("SELECT k FROM t WHERE a = 'seed' ORDER BY k", &[])
            .unwrap(),
        vec![
            vec![SqlValue::Text("k1".into())],
            vec![SqlValue::Text("k2".into())],
        ]
    );
    assert!(
        with_disabled_migration(|| conn_fresh.execute_batch("INSERT INTO t VALUES ('k3', 'seed')"))
            .is_err()
    );
}

#[test]
fn newly_created_unique_table_uses_unique_eq_immediately() {
    // R3-M3: Both autocommit CREATE VIRTUAL TABLE and BEGIN; CREATE VIRTUAL TABLE ...; SELECT
    // immediately use PLAN_UNIQUE_EQ on the same connection without needing a reconnect.
    use crate::engine::TABLE_SCAN_ENTRIES_COPIED;

    let dir = TempTestDir::new("r3_m3_immediate_plan");
    let engine = open_engine(&dir);
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(Arc::clone(&engine)).unwrap();

    // 1. Autocommit CREATE VIRTUAL TABLE
    conn.execute_batch(
        "CREATE VIRTUAL TABLE u1 USING aydb(table_id = 1, columns = 'k INTEGER PRIMARY KEY, a TEXT UNIQUE');
         INSERT INTO u1 VALUES (10, 'alpha');",
    )
    .unwrap();
    TABLE_SCAN_ENTRIES_COPIED.with(|c| c.set(0));
    assert_eq!(
        conn.query_all("SELECT k FROM u1 WHERE a = 'alpha'", &[])
            .unwrap(),
        vec![vec![SqlValue::Integer(10)]]
    );
    assert_eq!(
        TABLE_SCAN_ENTRIES_COPIED.with(|c| c.get()),
        0,
        "autocommit newly created UNIQUE table must immediately use PLAN_UNIQUE_EQ"
    );

    // 2. Explicit BEGIN; CREATE VIRTUAL TABLE ...; INSERT; SELECT; COMMIT; SELECT
    conn.execute_batch(
        "BEGIN;
         CREATE VIRTUAL TABLE u2 USING aydb(table_id = 2, columns = 'k INTEGER PRIMARY KEY, a TEXT UNIQUE');
         INSERT INTO u2 VALUES (20, 'beta');",
    )
    .unwrap();
    TABLE_SCAN_ENTRIES_COPIED.with(|c| c.set(0));
    assert_eq!(
        conn.query_all("SELECT k FROM u2 WHERE a = 'beta'", &[])
            .unwrap(),
        vec![vec![SqlValue::Integer(20)]]
    );
    assert_eq!(
        TABLE_SCAN_ENTRIES_COPIED.with(|c| c.get()),
        0,
        "in-tx newly created UNIQUE table must use PLAN_UNIQUE_EQ before COMMIT"
    );
    conn.execute_batch("COMMIT;").unwrap();
    TABLE_SCAN_ENTRIES_COPIED.with(|c| c.set(0));
    assert_eq!(
        conn.query_all("SELECT k FROM u2 WHERE a = 'beta'", &[])
            .unwrap(),
        vec![vec![SqlValue::Integer(20)]]
    );
    assert_eq!(
        TABLE_SCAN_ENTRIES_COPIED.with(|c| c.get()),
        0,
        "newly created UNIQUE table must use PLAN_UNIQUE_EQ after COMMIT"
    );
}

#[test]
fn unsupported_table_write_does_not_migrate_or_mutate_unique_marker() {
    // R3-M7: Connect-only CHECK/DEFAULT/AUTOINCREMENT tables must not run UNIQUE migration
    // in `migrate_unique_index_before_begin` before rejecting writes in autocommit or `BEGIN`.
    let schema_dir = TempTestDir::new("r3_m7_unsupported_schema");
    let engine_dir = TempTestDir::new("r3_m7_unsupported_engine");
    let schema_path = schema_dir.path.join("schema.db");
    let engine = open_engine(&engine_dir);

    let setup = SqliteConnection::open_file(&schema_path).unwrap();
    setup
        .register_aydb_module_with_options(Arc::clone(&engine), false)
        .unwrap();
    with_disabled_migration(|| {
        setup
            .execute_batch(
                "CREATE VIRTUAL TABLE t_check USING aydb(table_id = 1, columns = 'k TEXT PRIMARY KEY, a TEXT UNIQUE');
                 CREATE VIRTUAL TABLE t_default USING aydb(table_id = 2, columns = 'k TEXT PRIMARY KEY, a TEXT UNIQUE');",
            )
            .unwrap();
    });
    setup.disable_defensive_mode_for_test();
    setup
        .execute_batch(
            "PRAGMA writable_schema = ON;
             UPDATE sqlite_master SET sql = replace(sql, 'a TEXT UNIQUE', 'a TEXT UNIQUE CHECK(a <> '''')') WHERE name = 't_check';
             UPDATE sqlite_master SET sql = replace(sql, 'a TEXT UNIQUE', 'a TEXT DEFAULT ''d'' UNIQUE') WHERE name = 't_default';",
        )
        .unwrap();
    drop(setup);

    {
        let mut eng = engine.write().unwrap();
        for (tid, pk_str) in [(1u16, "k1"), (2u16, "k2")] {
            let pk = SqlValue::Text(pk_str.into()).to_key_bytes();
            let row = encode_row(&[SqlValue::Text(pk_str.into()), SqlValue::Text("v1".into())]);
            eng.put_row(tid, &pk, &row, &[], WriteDurability::BufferedFast)
                .unwrap();
            rowid_map::assign_synthetic_rowid(
                &mut eng,
                tid,
                &pk,
                WriteDurability::BufferedFast,
                false,
            )
            .unwrap();
        }
        eng.write_unique_marker(
            2,
            b"prior-unique-marker".to_vec(),
            WriteDurability::BufferedFast,
        )
        .unwrap();
    }

    let conn = SqliteConnection::open_file(&schema_path).unwrap();
    conn.register_aydb_module_with_options(Arc::clone(&engine), false)
        .unwrap();

    // Attempt direct writes without any preceding SELECT/snapshot.
    assert!(
        conn.execute_batch("INSERT INTO t_check VALUES ('x1', 'u1')")
            .is_err()
    );
    assert!(
        conn.execute_batch("BEGIN; INSERT INTO t_check VALUES ('x2', 'u2');")
            .is_err()
    );
    let _ = conn.execute_batch("ROLLBACK;");

    assert!(
        conn.execute_batch("INSERT INTO t_default VALUES ('x3', 'u3')")
            .is_err()
    );
    assert!(
        conn.execute_batch("BEGIN; INSERT INTO t_default VALUES ('x4', 'u4');")
            .is_err()
    );
    let _ = conn.execute_batch("ROLLBACK;");

    assert!(
        marker_of(&engine, 1).is_none(),
        "unsupported table must never write a UNIQUE marker before refusing writes"
    );
    assert!(
        engine
            .write()
            .unwrap()
            .test_live_entry_keys(1)
            .unwrap()
            .is_empty(),
        "unsupported table must never populate 'i' index entries during rejected writes"
    );
    assert_eq!(
        marker_of(&engine, 2).as_deref(),
        Some(b"prior-unique-marker".as_slice()),
        "unsupported table must preserve any pre-existing UNIQUE marker"
    );
}

#[test]
fn complete_outcome_carries_verified_marker_gen_against_intervening_invalidation() {
    let fx = legacy_fixture("unique_mig_complete_marker_gen", "");
    legacy_table(&fx, 10);
    let def = std_def();
    let params = Params {
        table_id: 1,
        vtab_token: None,
        durability: WriteDurability::BufferedFast,
        def: &def,
        chunk_rows: 16,
        budget_rows: 100,
    };

    let marker_gen = match unique_migration::migrate(&fx.engine, &params, &mut None) {
        Outcome::Complete(g) => g,
        other => panic!("expected Outcome::Complete, got {other:?}"),
    };
    assert_ne!(marker_gen, 0);
    assert_eq!(marker_gen, fx.engine.read().unwrap().unique_marker_gen());

    // Simulate another connection invalidating the marker after migrate() drops its lock
    // but before the caller latches `UniqueReadyLatch`.
    {
        let mut eng = fx.engine.write().unwrap();
        eng.remove_unique_marker(1, WriteDurability::BufferedFast)
            .unwrap();
    }

    let latch = super::UniqueReadyLatch::unlatched();
    assert!(latch.latch_if_committed(marker_gen, true));
    let current_gen = fx.engine.read().unwrap().unique_marker_gen();
    assert_ne!(current_gen, marker_gen);
    assert!(
        !latch.is_ready_for(current_gen),
        "latching the generation captured by migrate() must not trust an invalidated marker"
    );
}

#[test]
fn export_formal_traces_unique_protocol() {
    let fx = legacy_fixture("m4_unique_protocol_trace", "");
    legacy_table(&fx, 4);
    let def = std_def();
    let sig1_bytes = def.marker_value();
    let params = Params {
        table_id: 1,
        vtab_token: None,
        durability: WriteDurability::BufferedFast,
        def: &def,
        chunk_rows: 16,
        budget_rows: 100,
    };

    struct HandleSim {
        hid: usize,
        conn_id: usize,
        schema_sig: Option<u64>,
        unsupported: bool,
        latch: super::UniqueReadyLatch,
    }

    let handles = [
        HandleSim {
            hid: 0,
            conn_id: 1,
            schema_sig: Some(1),
            unsupported: false,
            latch: super::UniqueReadyLatch::unlatched(),
        },
        HandleSim {
            hid: 1,
            conn_id: 2,
            schema_sig: Some(1),
            unsupported: false,
            latch: super::UniqueReadyLatch::unlatched(),
        },
        HandleSim {
            hid: 2,
            conn_id: 1,
            schema_sig: Some(2),
            unsupported: true,
            latch: super::UniqueReadyLatch::unlatched(),
        },
    ];

    let fmt_opt = |v: Option<u64>| match v {
        Some(n) => n.to_string(),
        None => "null".to_string(),
    };
    let marker_to_sig = |m: Option<Vec<u8>>| -> Option<u64> {
        match m {
            None => None,
            Some(b) if b == sig1_bytes => Some(1),
            Some(_) => Some(2),
        }
    };

    let mut lines = Vec::new();
    lines.push(
        r#"{"kind":"header","schema":1,"fsm":"unique_protocol","source":"unique_migration_tests::export_formal_traces_unique_protocol"}"#
            .to_string(),
    );
    lines.push(
        r#"{"kind":"init","initial_marker":null,"handles":[{"hid":0,"conn_id":1,"schema_sig":1,"unsupported":false},{"hid":1,"conn_id":2,"schema_sig":1,"unsupported":false},{"hid":2,"conn_id":1,"schema_sig":2,"unsupported":true}]}"#
            .to_string(),
    );

    let mut seq = 0usize;
    let mut record = |event_json: &str,
                      ok: bool,
                      eng: &StorageEngine<OsFs>,
                      tx_owner: Option<u64>| {
        let committed_gen = eng.unique_marker_gen();
        let committed_marker =
            marker_to_sig(eng.unique_marker_view(ReadView::Committed, 1).unwrap());
        let owner_marker = marker_to_sig(eng.unique_marker_view(ReadView::Owner, 1).unwrap());
        let tx_modified_marker = eng.unique_marker_modified_in_tx();
        let mut h_obs = Vec::with_capacity(handles.len());
        for h in &handles {
            let vgen = h.latch.raw_gen();
            let latch_ready = h.latch.is_ready_for(committed_gen);
            let plan_ready = if tx_owner == Some(h.conn_id as u64) && tx_modified_marker {
                owner_marker == h.schema_sig
            } else {
                latch_ready
            };
            h_obs.push(format!(
                r#"{{"hid":{},"verified_gen":{},"latch_ready":{},"plan_ready":{}}}"#,
                h.hid, vgen, latch_ready, plan_ready
            ));
        }
        lines.push(format!(
            r#"{{"kind":"step","seq":{},"event":{},"ok":{},"committed_gen":{},"committed_marker":{},"tx_owner":{},"tx_modified_marker":{},"owner_marker":{},"handles":[{}]}}"#,
            seq,
            event_json,
            ok,
            committed_gen,
            fmt_opt(committed_marker),
            fmt_opt(tx_owner),
            tx_modified_marker,
            fmt_opt(owner_marker),
            h_obs.join(","),
        ));
        seq += 1;
    };

    // 0. Latch before migration fails because committed_marker is None != Some(1).
    {
        let eng = fx.engine.read().unwrap();
        let matches_sig = eng
            .unique_marker_view(ReadView::Committed, 1)
            .unwrap()
            .as_deref()
            == Some(sig1_bytes.as_slice());
        assert!(!matches_sig);
        handles[0].latch.invalidate();
        record(r#"{"tag":"LatchFromCommitted","hid":0}"#, false, &eng, None);
    }

    // 1. Live unique_migration::migrate() commits marker sig 1 and returns its verified generation.
    let migrated_gen = match unique_migration::migrate(&fx.engine, &params, &mut None) {
        Outcome::Complete(g) => g,
        other => panic!("expected Outcome::Complete, got {other:?}"),
    };
    {
        let eng = fx.engine.read().unwrap();
        record(
            r#"{"tag":"UpdateMarker","conn_id":1,"new_marker":1}"#,
            true,
            &eng,
            None,
        );
        // 2. Handle 0 latches the generation captured by migrate().
        assert!(handles[0].latch.latch_if_committed(migrated_gen, true));
        record(r#"{"tag":"LatchFromCommitted","hid":0}"#, true, &eng, None);
    }

    // 3. Unsupported handle 2 refuses writes without altering any marker or latch.
    {
        let eng = fx.engine.read().unwrap();
        record(
            r#"{"tag":"WriteRow","hid":2}"#,
            !handles[2].unsupported,
            &eng,
            None,
        );
    }

    // 4. Connection 2 begins a transaction and removes the marker inside the transaction.
    {
        let mut eng = fx.engine.write().unwrap();
        eng.begin_transaction_for_conn(2).unwrap();
        record(r#"{"tag":"BeginTx","conn_id":2}"#, true, &eng, Some(2));

        eng.remove_unique_marker(1, WriteDurability::BufferedFast)
            .unwrap();
        record(
            r#"{"tag":"UpdateMarker","conn_id":2,"new_marker":null}"#,
            true,
            &eng,
            Some(2),
        );

        // 5. While tx_modified_marker is true, handle 1 must not latch committed_gen.
        let allow_latch = !eng.unique_marker_modified_in_tx();
        assert!(!allow_latch);
        handles[1]
            .latch
            .latch_if_committed(eng.unique_marker_gen(), allow_latch);
        record(
            r#"{"tag":"LatchFromCommitted","hid":1}"#,
            true,
            &eng,
            Some(2),
        );

        // 6. Rollback bumps unique_marker_gen(), invalidating handle 0's prior latch.
        eng.rollback_transaction().unwrap();
        record(r#"{"tag":"RollbackTx"}"#, true, &eng, None);
    }

    // 7. Handle 0 re-latches on the post-rollback generation (committed marker is still sig 1).
    {
        let eng = fx.engine.read().unwrap();
        assert!(
            handles[0]
                .latch
                .latch_if_committed(eng.unique_marker_gen(), !eng.unique_marker_modified_in_tx())
        );
        record(r#"{"tag":"LatchFromCommitted","hid":0}"#, true, &eng, None);
    }

    // 8. Connection 1 removes the marker in a transaction and commits; handle 0 is invalidated.
    {
        let mut eng = fx.engine.write().unwrap();
        eng.begin_transaction_for_conn(1).unwrap();
        record(r#"{"tag":"BeginTx","conn_id":1}"#, true, &eng, Some(1));

        eng.remove_unique_marker(1, WriteDurability::BufferedFast)
            .unwrap();
        record(
            r#"{"tag":"UpdateMarker","conn_id":1,"new_marker":null}"#,
            true,
            &eng,
            Some(1),
        );

        eng.commit_transaction().unwrap();
        record(r#"{"tag":"CommitTx"}"#, true, &eng, None);

        // 9. Disconnect invalidates handle 0 explicitly.
        handles[0].latch.invalidate();
        record(
            r#"{"tag":"DisconnectInvalidate","hid":0}"#,
            true,
            &eng,
            None,
        );
    }

    let ndjson = format!("{}\n", lines.join("\n"));
    if let Some(dir) = std::env::var_os("AYDB_EXPORT_TRACES_DIR") {
        if !dir.is_empty() {
            let dir_path = std::path::Path::new(&dir);
            std::fs::create_dir_all(dir_path).expect("create AYDB_EXPORT_TRACES_DIR");
            std::fs::write(dir_path.join("unique_protocol_scenarios.ndjson"), &ndjson)
                .expect("write unique_protocol_scenarios.ndjson");
        }
    }
}

#[test]
fn chunked_unique_migration_resets_cursor_on_mismatched_writer_behind_cursor() {
    let tmp = TempTestDir::new("unique_mig_cursor_reset");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));

    // Conn 2 connects WITHOUT UNIQUE and populates >4096 rows so migration takes 2 chunks.
    let conn2 = SqliteConnection::open_in_memory().unwrap();
    conn2.register_aydb_module(Arc::clone(&engine)).unwrap();
    conn2
        .execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='k INTEGER PRIMARY KEY, u TEXT');",
        )
        .unwrap();
    conn2.execute_batch("BEGIN;").unwrap();
    for k in 1..=4500i64 {
        conn2
            .execute_batch(&format!("INSERT INTO t VALUES ({k}, 'v{k}');"))
            .unwrap();
    }
    conn2.execute_batch("COMMIT;").unwrap();

    // Conn 1 connects WITH `u TEXT UNIQUE` — migration is lazy (runs in chunks on `xBegin`).
    let conn1 = SqliteConnection::open_in_memory().unwrap();
    conn1.register_aydb_module(Arc::clone(&engine)).unwrap();
    conn1
        .execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='k INTEGER PRIMARY KEY, u TEXT UNIQUE');",
        )
        .unwrap();
    assert!(marker_of(&engine, 1).is_none());

    // First write tx on Conn 1 advances migration through chunk 1 (first 4096 rows), leaving
    // the cursor past `k = 0` and the marker still absent.
    conn1
        .execute_batch("BEGIN; INSERT INTO t VALUES (9001, 'new1'); COMMIT;")
        .unwrap();
    assert!(
        marker_of(&engine, 1).is_none(),
        "4500-row table must not finish migration in a single 4096-row chunk"
    );

    // Concurrent writer Conn 2 (without UNIQUE) inserts `k = 0` BEHIND Conn 1's cursor without
    // writing a UNIQUE index entry.
    conn2
        .execute_batch("INSERT INTO t VALUES (0, 'DUP_BEHIND_CURSOR');")
        .unwrap();

    // Drive Conn 1 until migration finishes (must reset cursor to 0 and index `k = 0`).
    for i in 0..10 {
        conn1
            .execute_batch(&format!("DELETE FROM t WHERE k = {};", -100 - i))
            .unwrap();
        if marker_of(&engine, 1).is_some() {
            break;
        }
    }
    assert!(
        marker_of(&engine, 1).is_some(),
        "migration must complete after resetting cursor"
    );

    // Attempting to insert a duplicate of `'DUP_BEHIND_CURSOR'` via Conn 1 MUST be rejected!
    let err = conn1
        .execute_batch("INSERT INTO t VALUES (9002, 'DUP_BEHIND_CURSOR');")
        .unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("constraint"),
        "expected UNIQUE constraint failure after cursor reset, got: {err}"
    );
}
