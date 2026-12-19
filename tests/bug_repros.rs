//! Regression tests for SQL compatibility and quota accounting.
//! The remaining SQLite limitation can be reproduced with --ignored.

use aydb::engine::{EngineConfig, StorageEngine, WriteDurability};
use aydb::pal::OsFs;
use aydb::vtab::{SqlValue, SqliteConnection};
use std::sync::{Arc, RwLock};

struct Scratch(std::path::PathBuf);

impl Scratch {
    fn new() -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "aydb-repro-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn open(&self) -> StorageEngine<OsFs> {
        let fs = Arc::new(OsFs::open(&self.0, true).unwrap());
        StorageEngine::open(fs, EngineConfig::default()).unwrap()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Pair {
    db: SqliteConnection,
    _dir: Scratch,
}

impl Pair {
    fn new(cols: &str, options: &str) -> Self {
        let dir = Scratch::new();
        let db = SqliteConnection::open_in_memory().unwrap();
        db.register_aydb_module_with_options(Arc::new(RwLock::new(dir.open())), false)
            .unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE native({cols});
             CREATE VIRTUAL TABLE adapter USING aydb(table_id=1, columns='{cols}'{options});"
        ))
        .unwrap();
        Self { db, _dir: dir }
    }

    fn both(&self, sql: &str) {
        for table in ["native", "adapter"] {
            self.db.execute_batch(&sql.replace('@', table)).unwrap();
        }
    }

    fn query(&self, sql: &str, table: &str) -> Vec<Vec<SqlValue>> {
        self.db.query_all(&sql.replace('@', table), &[]).unwrap()
    }

    #[track_caller]
    fn compare(&self, sql: &str) {
        let expected = self.query(sql, "native");
        assert_eq!(self.query(sql, "adapter"), expected, "{sql}");
    }
}

fn membership(rhs: &str, cols: &str, options: &str) -> Pair {
    let p = Pair::new(cols, options);
    p.db.execute_batch(&format!(
        "CREATE TABLE rhs(x {rhs}); INSERT INTO rhs VALUES(1),('1');"
    ))
    .unwrap();
    p.both("INSERT INTO @ VALUES('01','01'),('1','1')");
    p
}

#[test]
fn in_numeric_pk_update() {
    let p = membership("NUMERIC", "k TEXT PRIMARY KEY,v TEXT", "");
    p.both("UPDATE @ SET v=v||'x' WHERE k IN (SELECT x FROM rhs)");
    p.compare("SELECT k,v FROM @ ORDER BY k");
}

#[test]
fn in_numeric_blob_pk_delete() {
    let p = membership("NUMERIC", "k BLOB PRIMARY KEY,v TEXT", "");
    p.both("DELETE FROM @ WHERE k IN (SELECT x FROM rhs)");
    p.compare("SELECT k FROM @ ORDER BY k");
}

#[test]
fn in_numeric_secondary() {
    let control = membership("NUMERIC", "k TEXT PRIMARY KEY,v TEXT", "");
    let sql = "SELECT k FROM @ WHERE v IN (SELECT x FROM rhs) ORDER BY k";
    control.compare(sql);
    let p = membership("NUMERIC", "k TEXT PRIMARY KEY,v TEXT", ", indexes='v'");
    p.compare(sql);
}

#[test]
fn in_numeric_unique() {
    let p = membership("NUMERIC", "k TEXT PRIMARY KEY,v TEXT UNIQUE", "");
    p.compare("SELECT k FROM @ WHERE v IN (SELECT x FROM rhs) ORDER BY k");
}

#[test]
fn in_blob_duplicate() {
    let p = membership("BLOB", "k TEXT PRIMARY KEY,v TEXT", "");
    p.compare("SELECT k FROM @ WHERE k IN (SELECT x FROM rhs) ORDER BY k");
}

#[test]
fn numeric_nul_unique() {
    let p = Pair::new("k INTEGER PRIMARY KEY,v NUMERIC UNIQUE", "");
    p.both("INSERT INTO @ VALUES(1,1)");
    p.both("INSERT OR IGNORE INTO @ VALUES(2,'1'||char(0)||'x')");
    p.compare("SELECT k,typeof(v),hex(v) FROM @ ORDER BY k");
}

#[test]
fn numeric_nul_rowid() {
    let p = Pair::new("k INTEGER PRIMARY KEY,v TEXT", "");
    p.both("INSERT INTO @ VALUES(1,'a')");
    p.compare("SELECT k FROM @ WHERE rowid='1'||char(0)||'x'");
}

#[test]
fn alias_insert() {
    let p = Pair::new("k INTEGER PRIMARY KEY,v TEXT", "");
    assert!(
        p.db.execute_batch("INSERT INTO adapter(k,rowid,v) VALUES(20,10,'a')")
            .is_err()
    );
    p.compare("SELECT k,rowid FROM @");
}

#[test]
fn alias_replace_victim() {
    let p = Pair::new("k INTEGER PRIMARY KEY,v TEXT", "");
    p.both("INSERT INTO @ VALUES(10,'first'),(20,'second')");
    assert!(
        p.db.execute_batch("INSERT OR REPLACE INTO adapter(k,rowid,v) VALUES(20,10,'new')")
            .is_err()
    );
    p.compare("SELECT k,v FROM @ ORDER BY k");
}

#[test]
fn alias_update() {
    let p = Pair::new("k INTEGER PRIMARY KEY,v TEXT", "");
    p.both("INSERT INTO @ VALUES(1,'a')");
    assert!(
        p.db.execute_batch("UPDATE adapter SET k=20,rowid=10")
            .is_err()
    );
    p.compare("SELECT k,rowid FROM @");
}

#[test]
#[ignore = "virtual table RETURNING does not reflect the assigned key"]
fn returning_auto_key() {
    let p = Pair::new("k INTEGER PRIMARY KEY,v TEXT", "");
    let sql = "INSERT INTO @(v) VALUES('a') RETURNING rowid,k";
    let expected = p.query(sql, "native");
    let actual = p.query(sql, "adapter");
    p.compare("SELECT rowid,k FROM @");
    assert_eq!(actual, expected);
}

#[test]
fn quota_exact_fit() {
    let dir = Scratch::new();
    let mut e = dir.open();
    let put = |e: &mut StorageEngine<OsFs>, table| {
        e.put_row(table, b"k", &[0; 9], &[], WriteDurability::BufferedFast)
    };
    put(&mut e, 1).unwrap();
    e.register_capped_table(1, 10).unwrap();
    assert_eq!(e.capped_table_state(1).unwrap().current_logical_bytes, 10);
    e.register_capped_table(2, 10).unwrap();
    put(&mut e, 2).unwrap();
    assert_eq!(e.scan_table(2).unwrap(), e.scan_table(1).unwrap());
}
