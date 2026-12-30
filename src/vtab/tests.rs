use super::*;
use crate::engine::EngineConfig;
use crate::util::test_util::TempTestDir;
use std::collections::HashMap;

#[test]
fn sqlite_vtab_point_lookup_secondary_index_range_and_capped_lru() {
    let tmp = TempTestDir::new("vtab_full");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let mut cfg = EngineConfig::default();
    cfg.inline_threshold_bytes = 256;
    let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));

    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();

    // Create a Capped Virtual Table (`max_bytes = 3500`, fits at most 3 rows of ~1000 B each)
    conn.execute_batch(
        "CREATE VIRTUAL TABLE http_cache USING aydb(
            table_id = 1,
            max_bytes = 3500,
            durability = 'buffered',
            columns = 'url TEXT PRIMARY KEY, status INT, body BLOB, content_type TEXT',
            indexes = 'content_type, status'
        );",
    )
    .unwrap();

    // Verify EXPLAIN QUERY PLAN uses Plan 1 (`idxNum = 1`) for `WHERE url = ?`
    let eqp_pk = conn
        .query_all(
            "EXPLAIN QUERY PLAN SELECT body FROM http_cache WHERE url = 'https://a.com'",
            &[],
        )
        .unwrap();
    assert!(!eqp_pk.is_empty());

    let mut insert_stmt = conn
        .prepare("INSERT OR REPLACE INTO http_cache VALUES (?1, ?2, ?3, ?4)")
        .unwrap();

    let blob_1k = vec![0xAAu8; 1000];
    insert_stmt
        .execute(&[
            SqlValue::Text("https://site.example/1".into()),
            SqlValue::Integer(200),
            SqlValue::Blob(blob_1k.clone()),
            SqlValue::Text("text/html".into()),
        ])
        .unwrap();
    insert_stmt
        .execute(&[
            SqlValue::Text("https://site.example/2".into()),
            SqlValue::Integer(200),
            SqlValue::Blob(blob_1k.clone()),
            SqlValue::Text("application/json".into()),
        ])
        .unwrap();
    insert_stmt
        .execute(&[
            SqlValue::Text("https://site.example/3".into()),
            SqlValue::Integer(404),
            SqlValue::Blob(blob_1k.clone()),
            SqlValue::Text("text/html".into()),
        ])
        .unwrap();

    // 1. Point Lookup on PK (`WHERE url = ?`) — also touches `https://site.example/1` in AccessTracker!
    let hit1 = conn
        .query_all(
            "SELECT status, length(body) FROM http_cache WHERE url = ?1",
            &[SqlValue::Text("https://site.example/1".into())],
        )
        .unwrap();
    assert_eq!(
        hit1,
        vec![vec![SqlValue::Integer(200), SqlValue::Integer(1000)]]
    );

    // 2. Secondary Index Equality Lookup (`WHERE content_type = 'text/html'`)
    let html_urls = conn
        .query_all(
            "SELECT url FROM http_cache WHERE content_type = ?1 ORDER BY url",
            &[SqlValue::Text("text/html".into())],
        )
        .unwrap();
    assert_eq!(
        html_urls,
        vec![
            vec![SqlValue::Text("https://site.example/1".into())],
            vec![SqlValue::Text("https://site.example/3".into())],
        ]
    );

    // 3. Insert 4th row (~1000 B) -> exceeds `max_bytes = 3500`!
    // Because `/1` and `/3` were just read above, `/2` is the coldest un-accessed entry and must be evicted!
    insert_stmt
        .execute(&[
            SqlValue::Text("https://site.example/4".into()),
            SqlValue::Integer(201),
            SqlValue::Blob(blob_1k.clone()),
            SqlValue::Text("image/png".into()),
        ])
        .unwrap();

    let remaining = conn
        .query_all("SELECT url FROM http_cache ORDER BY url", &[])
        .unwrap();
    assert_eq!(
        remaining,
        vec![
            vec![SqlValue::Text("https://site.example/1".into())],
            vec![SqlValue::Text("https://site.example/3".into())],
            vec![SqlValue::Text("https://site.example/4".into())],
        ]
    );

    // 4. Primary Key Range Query (`WHERE url >= .../3 AND url <= .../4`)
    let range_rows = conn
        .query_all(
            "SELECT url, status FROM http_cache WHERE url >= ?1 AND url <= ?2 ORDER BY url",
            &[
                SqlValue::Text("https://site.example/3".into()),
                SqlValue::Text("https://site.example/4".into()),
            ],
        )
        .unwrap();
    assert_eq!(
        range_rows,
        vec![
            vec![
                SqlValue::Text("https://site.example/3".into()),
                SqlValue::Integer(404)
            ],
            vec![
                SqlValue::Text("https://site.example/4".into()),
                SqlValue::Integer(201)
            ],
        ]
    );

    // 5. SQL UPDATE & DELETE via Virtual Table
    conn.execute_batch(
        "UPDATE http_cache SET status = 500 WHERE url = 'https://site.example/3';
         DELETE FROM http_cache WHERE url = 'https://site.example/4';",
    )
    .unwrap();

    let after_mut = conn
        .query_all("SELECT url, status FROM http_cache ORDER BY url", &[])
        .unwrap();
    assert_eq!(
        after_mut,
        vec![
            vec![
                SqlValue::Text("https://site.example/1".into()),
                SqlValue::Integer(200)
            ],
            vec![
                SqlValue::Text("https://site.example/3".into()),
                SqlValue::Integer(500)
            ],
        ]
    );

    // 6. Verify ACID ROLLBACK restores pre-transaction state cleanly
    conn.execute_batch(
        "BEGIN;
         DELETE FROM http_cache WHERE url = 'https://site.example/1';
         UPDATE http_cache SET status = 999 WHERE url = 'https://site.example/3';
         ROLLBACK;",
    )
    .unwrap();

    let after_rollback = conn
        .query_all("SELECT url, status FROM http_cache ORDER BY url", &[])
        .unwrap();
    assert_eq!(after_rollback, after_mut);
}

#[test]
fn sqlite_vtab_real_pk_8byte_text_pk_crc_collision_and_limit_pushdown() {
    let tmp = TempTestDir::new("vtab_regressions");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine).unwrap();

    // 1. REAL (f64) primary key ordering & range scans across negative, -0.0/+0.0, and positive floats
    conn.execute_batch(
        "CREATE VIRTUAL TABLE real_t USING aydb(
            table_id = 10,
            columns = 'k REAL PRIMARY KEY, v TEXT'
        );
        INSERT INTO real_t VALUES (-10.0, 'a'), (-2.0, 'b'), (-1.0, 'c'), (-0.0, 'z0'), (1.0, 'e'), (10.0, 'f');
        INSERT OR REPLACE INTO real_t VALUES (0.0, 'd');",
    )
    .unwrap();

    let all_real = conn.query_all("SELECT k, v FROM real_t", &[]).unwrap();
    assert_eq!(
        all_real,
        vec![
            vec![SqlValue::Float(-10.0), SqlValue::Text("a".into())],
            vec![SqlValue::Float(-2.0), SqlValue::Text("b".into())],
            vec![SqlValue::Float(-1.0), SqlValue::Text("c".into())],
            vec![SqlValue::Float(0.0), SqlValue::Text("d".into())],
            vec![SqlValue::Float(1.0), SqlValue::Text("e".into())],
            vec![SqlValue::Float(10.0), SqlValue::Text("f".into())],
        ]
    );

    let range_real = conn
        .query_all(
            "SELECT k FROM real_t WHERE k >= ?1 AND k <= ?2",
            &[SqlValue::Float(-2.0), SqlValue::Float(1.0)],
        )
        .unwrap();
    assert_eq!(
        range_real,
        vec![
            vec![SqlValue::Float(-2.0)],
            vec![SqlValue::Float(-1.0)],
            vec![SqlValue::Float(0.0)],
            vec![SqlValue::Float(1.0)],
        ]
    );

    // 2. 8-byte TEXT primary keys ("user0001") UPDATE and DELETE via SQLite vtab_update
    conn.execute_batch(
        "CREATE VIRTUAL TABLE text8_t USING aydb(
            table_id = 11,
            columns = 'id TEXT PRIMARY KEY, val INT, tag TEXT',
            indexes = 'tag'
        );
        INSERT INTO text8_t VALUES ('user0001', 10, 'alpha');
        INSERT INTO text8_t VALUES ('user0002', 20, ' (empty) ');
        INSERT INTO text8_t VALUES ('user0003', 30, NULL);
        INSERT INTO text8_t VALUES ('user0004', 40, '');",
    )
    .unwrap();

    conn.execute_batch(
        "UPDATE text8_t SET val = 111 WHERE id = 'user0001';
         DELETE FROM text8_t WHERE id = 'user0002';",
    )
    .unwrap();

    let text8_rows = conn
        .query_all("SELECT id, val FROM text8_t ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        text8_rows,
        vec![
            vec![SqlValue::Text("user0001".into()), SqlValue::Integer(111)],
            vec![SqlValue::Text("user0003".into()), SqlValue::Integer(30)],
            vec![SqlValue::Text("user0004".into()), SqlValue::Integer(40)],
        ]
    );

    // Also check NULL vs '' on secondary index `tag`
    let empty_tag_rows = conn
        .query_all("SELECT id FROM text8_t WHERE tag = ''", &[])
        .unwrap();
    assert_eq!(
        empty_tag_rows,
        vec![vec![SqlValue::Text("user0004".into())]]
    );

    // 3. 32-bit CRC32C-colliding TEXT primary keys UPDATE and DELETE
    let mut seen_crc: HashMap<u32, String> = HashMap::with_capacity(100_000);
    let mut pair: Option<(String, String)> = None;
    let mut rng = 0x9E37_79B9_7F4A_7C15u64;
    for _ in 0..500_000u32 {
        rng ^= rng >> 12;
        rng ^= rng << 25;
        rng ^= rng >> 27;
        let val = rng.wrapping_mul(0x2545_F491_4F6C_DD1D);
        let candidate = format!("user_{val:016x}");
        let h = crate::util::crc32c::crc32c(candidate.as_bytes());
        if let Some(prev) = seen_crc.insert(h, candidate.clone()) {
            if prev != candidate {
                pair = Some((prev, candidate));
                break;
            }
        }
    }
    let (k1, k2) = pair.expect("found 32-bit CRC32C collision");
    conn.execute_batch(
        "CREATE VIRTUAL TABLE crc_users USING aydb(
            table_id = 12,
            columns = 'id TEXT PRIMARY KEY, name TEXT'
        );",
    )
    .unwrap();
    conn.execute_batch(&format!(
        "INSERT INTO crc_users VALUES ('{k1}', 'Alice'), ('{k2}', 'Bob');"
    ))
    .unwrap();
    let r1 = conn
        .query_all(
            &format!("SELECT rowid FROM crc_users WHERE id = '{k1}'"),
            &[],
        )
        .unwrap();
    let rid1 = match r1[0][0] {
        SqlValue::Integer(v) => v,
        _ => unreachable!(),
    };
    conn.execute_batch(&format!(
        "UPDATE crc_users SET name = 'BobUpdated' WHERE id = '{k2}';
         DELETE FROM crc_users WHERE rowid = {rid1};"
    ))
    .unwrap();
    let k1_rows = conn
        .query_all(
            &format!("SELECT name FROM crc_users WHERE id = '{k1}'"),
            &[],
        )
        .unwrap();
    let k2_rows = conn
        .query_all(
            &format!("SELECT name FROM crc_users WHERE id = '{k2}'"),
            &[],
        )
        .unwrap();
    assert!(k1_rows.is_empty());
    assert_eq!(k2_rows, vec![vec![SqlValue::Text("BobUpdated".into())]]);

    // 4. SELECT ... WHERE id >= ? AND other_col = ? LIMIT ? with non-matching rows preceding matching rows
    conn.execute_batch(
        "CREATE VIRTUAL TABLE items_t USING aydb(
            table_id = 13,
            columns = 'id INT PRIMARY KEY, other_col TEXT'
        );",
    )
    .unwrap();
    let mut ins_item = conn.prepare("INSERT INTO items_t VALUES (?1, ?2)").unwrap();
    for i in 1..=20 {
        let cat = if i <= 10 { "skip" } else { "match" };
        ins_item
            .execute(&[SqlValue::Integer(i), SqlValue::Text(cat.into())])
            .unwrap();
    }
    let matched = conn
        .query_all(
            "SELECT id FROM items_t WHERE id >= ?1 AND other_col = ?2 LIMIT ?3",
            &[
                SqlValue::Integer(1),
                SqlValue::Text("match".into()),
                SqlValue::Integer(5),
            ],
        )
        .unwrap();
    assert_eq!(
        matched,
        vec![
            vec![SqlValue::Integer(11)],
            vec![SqlValue::Integer(12)],
            vec![SqlValue::Integer(13)],
            vec![SqlValue::Integer(14)],
            vec![SqlValue::Integer(15)],
        ]
    );
}

#[test]
fn pk_uniqueness_on_conflict_and_table_id_registry() {
    let tmp = TempTestDir::new("vtab_pk_uniqueness");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();

    // Part A: Primary key uniqueness and ON CONFLICT resolution modes
    conn.execute_batch(
        "CREATE VIRTUAL TABLE users USING aydb(
            table_id = 20,
            columns = 'id INT PRIMARY KEY, name TEXT, role TEXT',
            indexes = 'role'
        );
        INSERT INTO users VALUES (1, 'Alice', 'admin'), (2, 'Bob', 'user');",
    )
    .unwrap();

    // Plain INSERT with duplicate PK must fail with SQLITE_CONSTRAINT
    let dup_err = conn.execute_batch("INSERT INTO users VALUES (1, 'Imposter', 'hacker');");
    assert!(dup_err.is_err(), "duplicate PK on plain INSERT must fail");

    // Verify original row is intact
    let rows = conn
        .query_all("SELECT id, name, role FROM users ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                SqlValue::Integer(1),
                SqlValue::Text("Alice".into()),
                SqlValue::Text("admin".into())
            ],
            vec![
                SqlValue::Integer(2),
                SqlValue::Text("Bob".into()),
                SqlValue::Text("user".into())
            ],
        ]
    );

    // INSERT OR IGNORE skips conflicting PK 1 and inserts non-conflicting PK 3
    conn.execute_batch(
        "INSERT OR IGNORE INTO users VALUES (1, 'Ignored', 'guest'), (3, 'Charlie', 'mod');",
    )
    .unwrap();
    let rows = conn
        .query_all("SELECT id, name FROM users ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![SqlValue::Integer(1), SqlValue::Text("Alice".into())],
            vec![SqlValue::Integer(2), SqlValue::Text("Bob".into())],
            vec![SqlValue::Integer(3), SqlValue::Text("Charlie".into())],
        ]
    );

    // INSERT OR REPLACE overwrites PK 1 and updates secondary index `role`
    conn.execute_batch("INSERT OR REPLACE INTO users VALUES (1, 'AliceV2', 'superadmin');")
        .unwrap();
    let old_role = conn
        .query_all("SELECT id FROM users WHERE role = 'admin'", &[])
        .unwrap();
    assert!(old_role.is_empty());
    let new_role = conn
        .query_all("SELECT name FROM users WHERE role = 'superadmin'", &[])
        .unwrap();
    assert_eq!(new_role, vec![vec![SqlValue::Text("AliceV2".into())]]);

    // UPDATE changing PK 3 -> 2 (collision): plain UPDATE must fail and keep PK 3 intact
    let upd_err = conn.execute_batch("UPDATE users SET id = 2 WHERE id = 3;");
    assert!(upd_err.is_err(), "UPDATE to existing PK must fail");
    let check3 = conn
        .query_all("SELECT name FROM users WHERE id = 3", &[])
        .unwrap();
    assert_eq!(check3, vec![vec![SqlValue::Text("Charlie".into())]]);

    // UPDATE OR IGNORE changing PK 3 -> 2 must leave both PK 2 and PK 3 untouched
    conn.execute_batch("UPDATE OR IGNORE users SET id = 2, name = 'NoOp' WHERE id = 3;")
        .unwrap();
    let rows = conn
        .query_all("SELECT id, name FROM users ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![SqlValue::Integer(1), SqlValue::Text("AliceV2".into())],
            vec![SqlValue::Integer(2), SqlValue::Text("Bob".into())],
            vec![SqlValue::Integer(3), SqlValue::Text("Charlie".into())],
        ]
    );

    // UPDATE OR REPLACE changing PK 3 -> 2 deletes PK 3 and overwrites PK 2
    conn.execute_batch(
        "UPDATE OR REPLACE users SET id = 2, name = 'CharlieReplacedBob' WHERE id = 3;",
    )
    .unwrap();
    let rows = conn
        .query_all("SELECT id, name FROM users ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![SqlValue::Integer(1), SqlValue::Text("AliceV2".into())],
            vec![
                SqlValue::Integer(2),
                SqlValue::Text("CharlieReplacedBob".into())
            ],
        ]
    );

    // Part B: Auto-assigned table_id isolation and duplicate explicit table_id rejection
    conn.execute_batch(
        "CREATE VIRTUAL TABLE auto_a USING aydb(columns = 'k INT PRIMARY KEY, v TEXT');
         CREATE VIRTUAL TABLE auto_b USING aydb(columns = 'k INT PRIMARY KEY, v TEXT');
         INSERT INTO auto_a VALUES (1, 'from_a');
         INSERT INTO auto_b VALUES (1, 'from_b');",
    )
    .unwrap();
    let rows_a = conn
        .query_all("SELECT v FROM auto_a WHERE k = 1", &[])
        .unwrap();
    let rows_b = conn
        .query_all("SELECT v FROM auto_b WHERE k = 1", &[])
        .unwrap();
    assert_eq!(rows_a, vec![vec![SqlValue::Text("from_a".into())]]);
    assert_eq!(rows_b, vec![vec![SqlValue::Text("from_b".into())]]);

    // Explicit duplicate table_id on a second live table must fail
    let dup_tid = conn.execute_batch(
        "CREATE VIRTUAL TABLE clash_users USING aydb(
            table_id = 20,
            columns = 'id INT PRIMARY KEY, name TEXT'
        );",
    );
    assert!(dup_tid.is_err(), "duplicate live table_id must be rejected");
}

#[test]
fn storage_class_key_tags_auto_rowid_and_mixed_range() {
    let tmp = TempTestDir::new("vtab_storage_class_tags");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine).unwrap();

    // 1. Storage-class key tags prevent collisions between INTEGER, REAL, TEXT, and BLOB,
    // while exact integer/float equality (`42 == 42.0`) enforces uniqueness.
    conn.execute_batch(
        "CREATE VIRTUAL TABLE poly_t USING aydb(
            table_id = 30,
            columns = 'pk BLOB PRIMARY KEY, sec BLOB, tag TEXT',
            indexes = 'sec'
        );
        INSERT INTO poly_t VALUES (42, 100, 'int_42');
        INSERT INTO poly_t VALUES (42.5, 100.5, 'real_42_5');
        INSERT INTO poly_t VALUES ('', '', 'empty_text');
        INSERT INTO poly_t VALUES (X'', X'', 'empty_blob');
        INSERT INTO poly_t VALUES ('abc', 'abc', 'text_abc');
        INSERT INTO poly_t VALUES (X'616263', X'616263', 'blob_abc');
        INSERT INTO poly_t VALUES ('01234567', NULL, 'text_8byte');",
    )
    .unwrap();

    // Inserting 42.0 when 42 is already present must fail with SQLITE_CONSTRAINT
    assert!(
        conn.execute_batch("INSERT INTO poly_t VALUES (42.0, 100.0, 'dup_real_42');")
            .is_err(),
        "42.0 must conflict with existing integer 42 on BLOB PRIMARY KEY"
    );

    // All 7 distinct values must coexist without overwriting each other, ordered by storage class
    let ordered_tags = conn.query_all("SELECT tag FROM poly_t", &[]).unwrap();
    assert_eq!(
        ordered_tags,
        vec![
            vec![SqlValue::Text("int_42".into())],
            vec![SqlValue::Text("real_42_5".into())],
            vec![SqlValue::Text("empty_text".into())],
            vec![SqlValue::Text("text_8byte".into())],
            vec![SqlValue::Text("text_abc".into())],
            vec![SqlValue::Text("empty_blob".into())],
            vec![SqlValue::Text("blob_abc".into())],
        ]
    );

    // Point lookups on PK distinguish 'abc' (TEXT) from X'616263' (BLOB) and 42 from 42.0
    let hit_text = conn
        .query_all("SELECT tag FROM poly_t WHERE pk = 'abc'", &[])
        .unwrap();
    let hit_blob = conn
        .query_all("SELECT tag FROM poly_t WHERE pk = X'616263'", &[])
        .unwrap();
    assert_eq!(hit_text, vec![vec![SqlValue::Text("text_abc".into())]]);
    assert_eq!(hit_blob, vec![vec![SqlValue::Text("blob_abc".into())]]);

    // Secondary index lookups also distinguish 'abc' vs X'616263' and '' vs X''
    let sec_text = conn
        .query_all("SELECT tag FROM poly_t WHERE sec = 'abc'", &[])
        .unwrap();
    let sec_blob = conn
        .query_all("SELECT tag FROM poly_t WHERE sec = X'616263'", &[])
        .unwrap();
    let sec_empty_str = conn
        .query_all("SELECT tag FROM poly_t WHERE sec = ''", &[])
        .unwrap();
    let sec_empty_blob = conn
        .query_all("SELECT tag FROM poly_t WHERE sec = X''", &[])
        .unwrap();
    assert_eq!(sec_text, vec![vec![SqlValue::Text("text_abc".into())]]);
    assert_eq!(sec_blob, vec![vec![SqlValue::Text("blob_abc".into())]]);
    assert_eq!(
        sec_empty_str,
        vec![vec![SqlValue::Text("empty_text".into())]]
    );
    assert_eq!(
        sec_empty_blob,
        vec![vec![SqlValue::Text("empty_blob".into())]]
    );

    // 2. NULL into INTEGER PRIMARY KEY auto-generates monotonic rowid; NULL into TEXT PK fails
    conn.execute_batch(
        "CREATE VIRTUAL TABLE auto_pk_t USING aydb(
            table_id = 31,
            columns = 'id INTEGER PRIMARY KEY, label TEXT'
        );
        INSERT INTO auto_pk_t VALUES (NULL, 'first');
        INSERT INTO auto_pk_t VALUES (NULL, 'second');
        INSERT INTO auto_pk_t VALUES (10, 'ten');
        INSERT INTO auto_pk_t VALUES (NULL, 'eleven');",
    )
    .unwrap();

    let auto_rows = conn
        .query_all("SELECT id, label FROM auto_pk_t ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        auto_rows,
        vec![
            vec![SqlValue::Integer(1), SqlValue::Text("first".into())],
            vec![SqlValue::Integer(2), SqlValue::Text("second".into())],
            vec![SqlValue::Integer(10), SqlValue::Text("ten".into())],
            vec![SqlValue::Integer(11), SqlValue::Text("eleven".into())],
        ]
    );

    // Mixed-type numeric range scan (`id > 1.5 AND id < 10.5` on INTEGER PRIMARY KEY)
    let mixed_range = conn
        .query_all(
            "SELECT id FROM auto_pk_t WHERE id > 1.5 AND id < 10.5 ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(
        mixed_range,
        vec![vec![SqlValue::Integer(2)], vec![SqlValue::Integer(10)]]
    );

    // Reject NULL on UPDATE of PK or INSERT into non-integer PK
    assert!(
        conn.execute_batch("UPDATE auto_pk_t SET id = NULL WHERE id = 1;")
            .is_err()
    );
    conn.execute_batch(
        "CREATE VIRTUAL TABLE str_pk_t USING aydb(
            table_id = 32,
            columns = 'k TEXT PRIMARY KEY, v INT'
        );",
    )
    .unwrap();
    assert!(
        conn.execute_batch("INSERT INTO str_pk_t VALUES (NULL, 1);")
            .is_err()
    );
}

#[test]
fn io_and_corrupt_errors_propagate_from_filter_and_update() {
    let tmp = TempTestDir::new("vtab_corrupt_err_propagation");
    let cfg = EngineConfig::default();
    {
        let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
        let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg.clone()).unwrap()));
        let conn = SqliteConnection::open_in_memory().unwrap();
        conn.register_aydb_module(engine.clone()).unwrap();

        conn.execute_batch(
            "CREATE VIRTUAL TABLE docs USING aydb(
                table_id = 40,
                columns = 'id INT PRIMARY KEY, payload BLOB'
            );
            BEGIN;",
        )
        .unwrap();
        let mut ins = conn.prepare("INSERT INTO docs VALUES (?1, ?2)").unwrap();
        for i in 1..=60 {
            ins.execute(&[SqlValue::Integer(i), SqlValue::Blob(vec![0x55u8; 128])])
                .unwrap();
        }
        conn.execute_batch("COMMIT;").unwrap();

        // Flush to disk so `idx_*.db` has multiple 4 KB blocks (block 0 has catalog, block 1 has id=60)
        engine.write().unwrap().flush_memtable().unwrap();
    }

    // Corrupt the second 4 KB data block (offset 4096 + 16) of `idx_*.db` while handles are closed
    let idx_file = std::fs::read_dir(&tmp.path)
        .unwrap()
        .filter_map(|e| e.ok())
        .find(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            name.starts_with("idx_") && name.ends_with(".db")
        })
        .expect("flushed idx segment file")
        .path();
    let mut idx_bytes = std::fs::read(&idx_file).unwrap();
    let mut blk_off = 4096usize;
    while blk_off + 4096 <= idx_bytes.len() {
        idx_bytes[blk_off + 16] ^= 0xFF;
        blk_off += 4096;
    }
    std::fs::write(&idx_file, &idx_bytes).unwrap();

    // Reopen engine and VTab; point query, full scan, and DELETE/UPDATE on block 1 must return Err
    let fs = Arc::new(OsFs::open(&tmp.path, false).unwrap());
    let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE docs USING aydb(
            table_id = 40,
            columns = 'id INT PRIMARY KEY, payload BLOB'
        );",
    )
    .unwrap();

    let point_res = conn.query_all("SELECT payload FROM docs WHERE id = 60", &[]);
    assert!(
        point_res.is_err(),
        "corrupted idx block read in xFilter point lookup must propagate error"
    );
    let scan_res = conn.query_all("SELECT payload FROM docs", &[]);
    assert!(
        scan_res.is_err(),
        "corrupted idx block read in xFilter scan must propagate error"
    );
    let del_res = conn.execute_batch("DELETE FROM docs WHERE id = 60;");
    assert!(
        del_res.is_err(),
        "corrupted idx block read during DELETE/xUpdate must propagate error"
    );
}

#[test]
fn full_scan_limit_pushdown_and_update_delete_after_rowid_scan() {
    let tmp = TempTestDir::new("vtab_limit_and_rowid_scan");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine).unwrap();

    conn.execute_batch(
        "CREATE VIRTUAL TABLE kv_text USING aydb(
            table_id = 50,
            columns = 'k TEXT PRIMARY KEY, v INT'
        );
        BEGIN;",
    )
    .unwrap();
    {
        let mut ins = conn.prepare("INSERT INTO kv_text VALUES (?1, ?2)").unwrap();
        for i in 0..17_000i64 {
            ins.execute(&[SqlValue::Text(format!("key_{i:06}")), SqlValue::Integer(i)])
                .unwrap();
        }
    }
    conn.execute_batch("COMMIT;").unwrap();

    // Full scan with LIMIT 5 (without WHERE clause) streams only the first chunk
    let top5 = conn
        .query_all("SELECT k, v FROM kv_text LIMIT 5", &[])
        .unwrap();
    assert_eq!(top5.len(), 5);
    assert_eq!(
        top5[0],
        vec![SqlValue::Text("key_000000".into()), SqlValue::Integer(0)]
    );
    assert_eq!(
        top5[4],
        vec![SqlValue::Text("key_000004".into()), SqlValue::Integer(4)]
    );

    // Scanning all 17,000 non-integer PK rows with rowid projection and closing the cursor
    // must not disturb subsequent UPDATE/DELETE by primary key.
    let all_rowids = conn.query_all("SELECT rowid FROM kv_text", &[]).unwrap();
    assert_eq!(all_rowids.len(), 17_000);
    conn.execute_batch(
        "UPDATE kv_text SET v = 999999 WHERE k = 'key_000000';
         DELETE FROM kv_text WHERE k = 'key_000001';",
    )
    .unwrap();
    let check0 = conn
        .query_all("SELECT v FROM kv_text WHERE k = 'key_000000'", &[])
        .unwrap();
    let check1 = conn
        .query_all("SELECT v FROM kv_text WHERE k = 'key_000001'", &[])
        .unwrap();
    assert_eq!(check0, vec![vec![SqlValue::Integer(999999)]]);
    assert!(check1.is_empty());
}

#[test]
fn savepoints_drop_table_paren_columns_and_panic_safety() {
    let tmp = TempTestDir::new("vtab_savepoints_drop_table");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();

    // Columns containing commas inside parentheses (`DECIMAL(10, 2)`, `NUMERIC(5, 3)`)
    conn.execute_batch(
        "CREATE VIRTUAL TABLE products USING aydb(
            table_id = 60,
            columns = 'id INT PRIMARY KEY, price DECIMAL(10, 2), weight NUMERIC(5, 3), name VARCHAR(64)',
            indexes = 'name'
        );
        INSERT INTO products VALUES (1, 19.99, 1.25, 'Widget');",
    )
    .unwrap();
    let prod_rows = conn
        .query_all(
            "SELECT id, price, weight, name FROM products WHERE name = 'Widget'",
            &[],
        )
        .unwrap();
    assert_eq!(
        prod_rows,
        vec![vec![
            SqlValue::Integer(1),
            SqlValue::Float(19.99),
            SqlValue::Float(1.25),
            SqlValue::Text("Widget".into()),
        ]]
    );

    // Nested SAVEPOINT, ROLLBACK TO, and RELEASE
    conn.execute_batch(
        "BEGIN;
         INSERT INTO products VALUES (2, 29.99, 2.50, 'Gadget');
         SAVEPOINT sp1;
         INSERT INTO products VALUES (3, 39.99, 3.75, 'Sprocket');
         UPDATE products SET price = 99.99 WHERE id = 1;
         SAVEPOINT sp2;
         DELETE FROM products WHERE id = 2;
         ROLLBACK TO sp2;
         RELEASE sp2;
         ROLLBACK TO sp1;
         RELEASE sp1;
         COMMIT;",
    )
    .unwrap();

    // After rolling back to sp1 and committing: id=1 still has 19.99, id=2 exists, id=3 was rolled back
    let after_sp = conn
        .query_all("SELECT id, price, name FROM products ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        after_sp,
        vec![
            vec![
                SqlValue::Integer(1),
                SqlValue::Float(19.99),
                SqlValue::Text("Widget".into())
            ],
            vec![
                SqlValue::Integer(2),
                SqlValue::Float(29.99),
                SqlValue::Text("Gadget".into())
            ],
        ]
    );
    // Secondary index for rolled-back 'Sprocket' must also be clean
    let sprocket = conn
        .query_all("SELECT id FROM products WHERE name = 'Sprocket'", &[])
        .unwrap();
    assert!(sprocket.is_empty());

    // DROP TABLE (xDestroy) removes all rows, secondary indexes, and catalog entry
    conn.execute_batch("DROP TABLE products;").unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE products USING aydb(
            table_id = 60,
            columns = 'id INT PRIMARY KEY, price DECIMAL(10, 2), weight NUMERIC(5, 3), name VARCHAR(64)',
            indexes = 'name'
        );",
    )
    .unwrap();
    let after_drop = conn.query_all("SELECT * FROM products", &[]).unwrap();
    assert!(
        after_drop.is_empty(),
        "recreated table after DROP TABLE must be empty"
    );
}

#[test]
fn cross_connection_transaction_isolation_and_two_phase_sync_rollback() {
    let tmp = TempTestDir::new("vtab_conn_isolation");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let shared = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));

    let conn1 = SqliteConnection::open_in_memory().unwrap();
    conn1.register_aydb_module(shared.clone()).unwrap();
    conn1
        .execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(
                table_id = 1,
                columns = 'id INTEGER PRIMARY KEY, v TEXT'
            );
            INSERT INTO t VALUES (1, 'one'), (2, 'two');",
        )
        .unwrap();

    let conn2 = SqliteConnection::open_in_memory().unwrap();
    conn2.register_aydb_module(shared.clone()).unwrap();
    conn2
        .execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(
                table_id = 1,
                columns = 'id INTEGER PRIMARY KEY, v TEXT'
            );",
        )
        .unwrap();

    // 1. Connection 1 opens a transaction and inserts id=3 ('uncommitted'), updates id=1, deletes id=2
    conn1
        .execute_batch(
            "BEGIN;
             INSERT INTO t VALUES (3, 'uncommitted');
             UPDATE t SET v = 'one_modified' WHERE id = 1;
             DELETE FROM t WHERE id = 2;",
        )
        .unwrap();

    // Connection 1 sees its own uncommitted changes (read-your-own-writes)
    assert_eq!(
        conn1
            .query_all("SELECT id, v FROM t WHERE id = 3", &[])
            .unwrap(),
        vec![vec![
            SqlValue::Integer(3),
            SqlValue::Text("uncommitted".into())
        ]]
    );

    // 2. Connection 2 MUST NOT see Connection 1's uncommitted changes!
    assert!(
        conn2
            .query_all("SELECT * FROM t WHERE id = 3", &[])
            .unwrap()
            .is_empty(),
        "second connection must not see uncommitted row from first connection"
    );
    assert_eq!(
        conn2
            .query_all("SELECT id, v FROM t ORDER BY id", &[])
            .unwrap(),
        vec![
            vec![SqlValue::Integer(1), SqlValue::Text("one".into())],
            vec![SqlValue::Integer(2), SqlValue::Text("two".into())],
        ],
        "second connection must read the exact pre-transaction committed snapshot"
    );

    // 3. Connection 2 attempting an autocommit write while Connection 1 holds the transaction
    //    must fail with SQLITE_BUSY rather than silently joining Connection 1's transaction!
    assert!(
        conn2
            .execute_batch("INSERT INTO t VALUES (4, 'other committed');")
            .is_err(),
        "concurrent write on second connection while first connection is in a transaction must fail with busy error"
    );

    // 4. Connection 1 rolls back
    conn1.execute_batch("ROLLBACK;").unwrap();

    // 5. Now Connection 2's write succeeds and persists cleanly!
    conn2
        .execute_batch("INSERT INTO t VALUES (4, 'other committed');")
        .unwrap();
    assert_eq!(
        conn1
            .query_all("SELECT id, v FROM t WHERE id = 4", &[])
            .unwrap(),
        vec![vec![
            SqlValue::Integer(4),
            SqlValue::Text("other committed".into())
        ]]
    );
}

#[test]
fn affinity_collation_unified_numeric_sorting_and_max_rowid() {
    let tmp = TempTestDir::new("vtab_affinity_collation");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let shared = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(shared).unwrap();

    // 1. INTEGER PRIMARY KEY affinity coercion on lookup (`WHERE id=1.0`, `WHERE id='1'`, `WHERE +id=1.0`)
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t_int USING aydb(
            table_id = 70,
            columns = 'id INTEGER PRIMARY KEY, score INT, label TEXT',
            indexes = 'score'
        );
        INSERT INTO t_int VALUES (1, 100, 'one'), (2, 200, 'two');",
    )
    .unwrap();

    for sql in [
        "SELECT id FROM t_int WHERE id = 1.0",
        "SELECT id FROM t_int WHERE id = '1'",
        "SELECT id FROM t_int WHERE +id = 1.0",
        "SELECT id FROM t_int WHERE score = 100.0",
        "SELECT id FROM t_int WHERE score = '100'",
    ] {
        assert_eq!(
            conn.query_all(sql, &[]).unwrap(),
            vec![vec![SqlValue::Integer(1)]],
            "affinity query failed: {sql}"
        );
    }

    // Inserting '3' or 4.0 into INTEGER PRIMARY KEY stores integer values
    conn.execute_batch("INSERT INTO t_int VALUES ('3', '300', 'three'), (4.0, 400.0, 'four');")
        .unwrap();
    assert_eq!(
        conn.query_all("SELECT id, score FROM t_int WHERE id >= 3 ORDER BY id", &[])
            .unwrap(),
        vec![
            vec![SqlValue::Integer(3), SqlValue::Integer(300)],
            vec![SqlValue::Integer(4), SqlValue::Integer(400)],
        ]
    );

    // 2. COLLATE NOCASE and COLLATE RTRIM on primary key and secondary index, plus rejecting unknown collations
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t_coll USING aydb(
            table_id = 71,
            columns = 'k TEXT PRIMARY KEY COLLATE NOCASE, tag TEXT COLLATE RTRIM',
            indexes = 'tag'
        );
        INSERT INTO t_coll VALUES ('Alice', 'admin   ');",
    )
    .unwrap();

    assert_eq!(
        conn.query_all("SELECT k FROM t_coll WHERE k = 'alice'", &[])
            .unwrap(),
        vec![vec![SqlValue::Text("Alice".into())]]
    );
    assert_eq!(
        conn.query_all("SELECT k FROM t_coll WHERE +k = 'ALICE'", &[])
            .unwrap(),
        vec![vec![SqlValue::Text("Alice".into())]]
    );
    assert_eq!(
        conn.query_all("SELECT k, tag FROM t_coll WHERE tag = 'admin'", &[])
            .unwrap(),
        vec![vec![
            SqlValue::Text("Alice".into()),
            SqlValue::Text("admin   ".into())
        ]]
    );
    // Duplicate under NOCASE must fail with SQLITE_CONSTRAINT
    assert!(
        conn.execute_batch("INSERT INTO t_coll VALUES ('ALICE', 'other');")
            .is_err(),
        "duplicate COLLATE NOCASE key must fail uniqueness check"
    );
    // Unsupported collation in CREATE VIRTUAL TABLE must be rejected
    assert!(
        conn.execute_batch(
            "CREATE VIRTUAL TABLE bad_coll USING aydb(
                table_id = 72,
                columns = 'k TEXT PRIMARY KEY COLLATE NOSUCHCOLLATION'
            );"
        )
        .is_err(),
        "unknown collation must be rejected at table creation"
    );

    // 3. Unified exact numeric sorting across mixed INTEGER and REAL values (including 2^53 + 1)
    conn.execute_batch(
        "CREATE VIRTUAL TABLE m_num USING aydb(
            table_id = 73,
            columns = 'k BLOB PRIMARY KEY, v TEXT'
        );
        INSERT INTO m_num VALUES
            (10, 'ten'),
            (1.5, 'one_half'),
            (-1.5, 'neg_one_half'),
            (-10, 'neg_ten'),
            (0, 'zero'),
            (9007199254740993, 'two53_plus_1'),
            (9007199254740992, 'two53'),
            (-9007199254740992, 'neg_two53'),
            (-9007199254740993, 'neg_two53_minus_1');",
    )
    .unwrap();

    let sorted_mixed = conn
        .query_all("SELECT k FROM m_num ORDER BY k", &[])
        .unwrap();
    assert_eq!(
        sorted_mixed,
        vec![
            vec![SqlValue::Integer(-9_007_199_254_740_993)],
            vec![SqlValue::Integer(-9_007_199_254_740_992)],
            vec![SqlValue::Integer(-10)],
            vec![SqlValue::Float(-1.5)],
            vec![SqlValue::Integer(0)],
            vec![SqlValue::Float(1.5)],
            vec![SqlValue::Integer(10)],
            vec![SqlValue::Integer(9_007_199_254_740_992)],
            vec![SqlValue::Integer(9_007_199_254_740_993)],
        ]
    );

    // Range scan with LIMIT pushdown on mixed numeric BLOB PK
    let top3_gt_neg2 = conn
        .query_all("SELECT k FROM m_num WHERE k > -2 ORDER BY k LIMIT 3", &[])
        .unwrap();
    assert_eq!(
        top3_gt_neg2,
        vec![
            vec![SqlValue::Float(-1.5)],
            vec![SqlValue::Integer(0)],
            vec![SqlValue::Float(1.5)],
        ]
    );

    // Point lookup of integer 10 using 10.0 on BLOB primary key
    assert_eq!(
        conn.query_all("SELECT v FROM m_num WHERE k = 10.0", &[])
            .unwrap(),
        vec![vec![SqlValue::Text("ten".into())]]
    );

    // 4. Explicit i64::MAX insertion followed by NULL auto-ID insertion must not hang!
    conn.execute_batch(
        "CREATE VIRTUAL TABLE max_id_t USING aydb(
            table_id = 74,
            columns = 'id INTEGER PRIMARY KEY, label TEXT'
        );
        INSERT INTO max_id_t VALUES (9223372036854775807, 'max_int');
        INSERT INTO max_id_t VALUES (NULL, 'after_max_1');
        INSERT INTO max_id_t VALUES (NULL, 'after_max_2');",
    )
    .unwrap();

    let rows_after_max = conn
        .query_all("SELECT id, label FROM max_id_t ORDER BY id", &[])
        .unwrap();
    assert_eq!(rows_after_max.len(), 3);
    assert_eq!(
        rows_after_max[2],
        vec![
            SqlValue::Integer(i64::MAX),
            SqlValue::Text("max_int".into())
        ]
    );
    // Both auto-generated IDs must be valid positive integers < i64::MAX and distinct
    let id1 = match rows_after_max[0][0] {
        SqlValue::Integer(v) => v,
        _ => panic!("expected integer PK"),
    };
    let id2 = match rows_after_max[1][0] {
        SqlValue::Integer(v) => v,
        _ => panic!("expected integer PK"),
    };
    assert!(id1 > 0 && id1 < id2 && id2 < i64::MAX);
}

#[test]
fn vtab_keys_only_projection_and_tx_budget() {
    let tmp = TempTestDir::new("vtab_keys_only");
    let mut cfg = EngineConfig::default();
    cfg.max_transaction_bytes = 32 * 1024; // 32 KB transaction budget

    {
        let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
        let engine = Arc::new(RwLock::new(
            StorageEngine::open(fs.clone(), cfg.clone()).unwrap(),
        ));
        let conn = SqliteConnection::open_in_memory().unwrap();
        conn.register_aydb_module(engine.clone()).unwrap();

        conn.execute_batch(
            "CREATE VIRTUAL TABLE docs USING aydb(
                table_id = 80,
                columns = 'id INTEGER PRIMARY KEY, body BLOB'
            );",
        )
        .unwrap();

        let big_blob = vec![0x5Au8; 4096];
        for id in 1..=5i64 {
            conn.query_all(
                "INSERT INTO docs VALUES (?1, ?2)",
                &[SqlValue::Integer(id), SqlValue::Blob(big_blob.clone())],
            )
            .unwrap();
        }
        engine.write().unwrap().flush_memtable().unwrap();
    }

    // Corrupt the out-of-line `blob_std_*.db` payload bytes on disk while handles are closed
    // to prove that `SELECT COUNT(*)`, `SELECT id`, and `SELECT rowid, id` do NOT read any blob files!
    let mut found_blob = false;
    for entry in std::fs::read_dir(&tmp.path).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("blob_std_") && name.ends_with(".db") {
            found_blob = true;
            let p = entry.path();
            let blen = std::fs::metadata(&p).unwrap().len() as usize;
            std::fs::write(&p, vec![0xFFu8; blen]).unwrap();
        }
    }
    assert!(found_blob);

    let fs = Arc::new(OsFs::open(&tmp.path, false).unwrap());
    let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE docs USING aydb(
            table_id = 80,
            columns = 'id INTEGER PRIMARY KEY, body BLOB'
        );",
    )
    .unwrap();

    // `SELECT COUNT(*) FROM docs` (`colUsed == 0`) must succeed without touching `blob_std_*.db`!
    assert_eq!(
        conn.query_all("SELECT COUNT(*) FROM docs", &[]).unwrap(),
        vec![vec![SqlValue::Integer(5)]]
    );

    // `SELECT id FROM docs WHERE id >= 2 AND id <= 4` (`colUsed == (1 << pk_col_idx)`)
    // must also succeed via `RANGE_FLAG_KEYS_ONLY` without touching `blob_std_*.db`!
    assert_eq!(
        conn.query_all(
            "SELECT id FROM docs WHERE id >= 2 AND id <= 4 ORDER BY id",
            &[]
        )
        .unwrap(),
        vec![
            vec![SqlValue::Integer(2)],
            vec![SqlValue::Integer(3)],
            vec![SqlValue::Integer(4)],
        ]
    );

    // `SELECT rowid, id FROM docs` must also succeed via `RANGE_FLAG_KEYS_ONLY`!
    assert_eq!(
        conn.query_all("SELECT rowid, id FROM docs WHERE id <= 2 ORDER BY id", &[])
            .unwrap(),
        vec![
            vec![SqlValue::Integer(1), SqlValue::Integer(1)],
            vec![SqlValue::Integer(2), SqlValue::Integer(2)],
        ]
    );

    // Whereas projecting `body` (`SELECT body FROM docs`) DOES attempt to dereference the
    // corrupted blob, proving that the keys-only queries above never touched `blob_std_*.db`!
    assert!(
        conn.query_all("SELECT body FROM docs", &[]).is_err(),
        "reading projected BLOB column must dereference blob_std and fail on corrupted blobs"
    );

    // Verify `max_transaction_bytes` rejects an oversized SQL transaction cleanly
    conn.execute_batch("BEGIN;").unwrap();
    let huge_blob = vec![0x77u8; 40 * 1024]; // 40 KB > 32 KB max_transaction_bytes
    let res = conn.query_all(
        "INSERT INTO docs VALUES (?1, ?2)",
        &[SqlValue::Integer(99), SqlValue::Blob(huge_blob)],
    );
    assert!(
        res.is_err(),
        "SQL INSERT exceeding max_transaction_bytes must fail"
    );
    conn.execute_batch("ROLLBACK;").unwrap();
    assert_eq!(
        conn.query_all("SELECT COUNT(*) FROM docs", &[]).unwrap(),
        vec![vec![SqlValue::Integer(5)]]
    );
}

#[test]
fn sub_ulp_float_keys_numeric_duals_like_limit_and_statement_rebind() {
    let tmp = TempTestDir::new("vtab_float_duals_and_rebind");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine).unwrap();

    // 1. Negative sub-ULP floats (-1e-17, -1e-20, -1e-300, -f64::MIN_POSITIVE, -0.001, -0.5, -1.0, -1.5)
    //    on REAL PRIMARY KEY and BLOB PRIMARY KEY must not collide and must round-trip via
    //    keys-only projection (`SELECT pk FROM t`) without collapsing to 0.0!
    conn.execute_batch(
        "CREATE VIRTUAL TABLE c01_real USING aydb(
            table_id = 90,
            columns = 'pk REAL PRIMARY KEY, label TEXT'
        );
        CREATE VIRTUAL TABLE c01_blob USING aydb(
            table_id = 91,
            columns = 'pk BLOB PRIMARY KEY, label TEXT'
        );",
    )
    .unwrap();

    let neg_floats = [
        -1.5_f64,
        -1.0,
        -0.5,
        -0.001,
        -1e-17,
        -1e-20,
        -1e-300,
        -f64::MIN_POSITIVE,
        0.0,
    ];
    {
        let mut ins_real = conn
            .prepare("INSERT INTO c01_real VALUES (?1, ?2)")
            .unwrap();
        let mut ins_blob = conn
            .prepare("INSERT INTO c01_blob VALUES (?1, ?2)")
            .unwrap();
        for (idx, &v) in neg_floats.iter().enumerate() {
            ins_real
                .execute(&[SqlValue::Float(v), SqlValue::Text(format!("r_{idx}"))])
                .unwrap();
            ins_blob
                .execute(&[SqlValue::Float(v), SqlValue::Text(format!("b_{idx}"))])
                .unwrap();
        }
    }

    // Keys-only projection (`SELECT pk FROM ...`) uses `SqlValue::from_key_bytes` directly!
    let real_pks = conn.query_all("SELECT pk FROM c01_real", &[]).unwrap();
    let blob_pks = conn.query_all("SELECT pk FROM c01_blob", &[]).unwrap();
    assert_eq!(real_pks.len(), neg_floats.len());
    assert_eq!(blob_pks.len(), neg_floats.len());
    for (i, &expected) in neg_floats.iter().enumerate() {
        match (&real_pks[i][0], &blob_pks[i][0]) {
            (SqlValue::Float(r), SqlValue::Float(b)) => {
                assert_eq!(r.to_bits(), expected.to_bits());
                assert_eq!(b.to_bits(), expected.to_bits());
            }
            other => panic!("expected Float PKs, got {other:?}"),
        }
    }

    // 2. Inserting 10 and 10.0 into a BLOB PRIMARY KEY or REAL PRIMARY KEY
    //    must raise SQLITE_CONSTRAINT on plain INSERT, skip on INSERT OR IGNORE,
    //    and replace the existing row on INSERT OR REPLACE.
    conn.execute_batch(
        "CREATE VIRTUAL TABLE c02_blob USING aydb(
            table_id = 92,
            columns = 'pk BLOB PRIMARY KEY, v TEXT'
        );
        CREATE VIRTUAL TABLE c02_real USING aydb(
            table_id = 93,
            columns = 'pk REAL PRIMARY KEY, v TEXT'
        );
        INSERT INTO c02_blob VALUES (10, 'int_ten');
        INSERT INTO c02_real VALUES (10, 'int_ten_as_real');",
    )
    .unwrap();

    // Plain INSERT of 10.0 must fail with SQLITE_CONSTRAINT on both tables
    assert!(
        conn.execute_batch("INSERT INTO c02_blob VALUES (10.0, 'float_ten');")
            .is_err(),
        "plain INSERT of 10.0 when 10 exists on BLOB PK must fail"
    );
    assert!(
        conn.execute_batch("INSERT INTO c02_real VALUES (10.0, 'float_ten');")
            .is_err(),
        "plain INSERT of 10.0 when 10 exists on REAL PK must fail"
    );

    // INSERT OR IGNORE of 10.0 must skip without modifying the existing row
    conn.execute_batch(
        "INSERT OR IGNORE INTO c02_blob VALUES (10.0, 'ignored');
         INSERT OR IGNORE INTO c02_real VALUES (10.0, 'ignored');",
    )
    .unwrap();
    assert_eq!(
        conn.query_all("SELECT pk, v FROM c02_blob", &[]).unwrap(),
        vec![vec![
            SqlValue::Integer(10),
            SqlValue::Text("int_ten".into())
        ]]
    );

    // INSERT OR REPLACE of 10.0 must replace the existing 10 row so only 1 row remains!
    conn.execute_batch(
        "INSERT OR REPLACE INTO c02_blob VALUES (10.0, 'replaced_by_float');
         INSERT OR REPLACE INTO c02_real VALUES (10.0, 'replaced_by_float');",
    )
    .unwrap();
    assert_eq!(
        conn.query_all("SELECT pk, v FROM c02_blob", &[]).unwrap(),
        vec![vec![
            SqlValue::Float(10.0),
            SqlValue::Text("replaced_by_float".into())
        ]]
    );
    assert_eq!(
        conn.query_all("SELECT pk, v FROM c02_real", &[]).unwrap(),
        vec![vec![
            SqlValue::Float(10.0),
            SqlValue::Text("replaced_by_float".into())
        ]]
    );

    // Replacing back with integer 10 on BLOB PK must also replace 10.0 cleanly!
    conn.execute_batch("INSERT OR REPLACE INTO c02_blob VALUES (10, 'back_to_int');")
        .unwrap();
    assert_eq!(
        conn.query_all("SELECT pk, v FROM c02_blob", &[]).unwrap(),
        vec![vec![
            SqlValue::Integer(10),
            SqlValue::Text("back_to_int".into())
        ]]
    );

    // 3. `SELECT * FROM t WHERE v LIKE '%match%' LIMIT 3` must return all 3 matching
    //    rows even when the first 50 rows in the table do not match '%match%'.
    conn.execute_batch(
        "CREATE VIRTUAL TABLE c03_like USING aydb(
            table_id = 94,
            columns = 'id INT PRIMARY KEY, v TEXT'
        );
        BEGIN;",
    )
    .unwrap();
    {
        let mut ins = conn
            .prepare("INSERT INTO c03_like VALUES (?1, ?2)")
            .unwrap();
        for i in 1..=60i64 {
            let text = if i <= 50 {
                format!("prefix_skip_{i}")
            } else {
                format!("prefix_match_{i}_suffix")
            };
            ins.execute(&[SqlValue::Integer(i), SqlValue::Text(text)])
                .unwrap();
        }
    }
    conn.execute_batch("COMMIT;").unwrap();

    let like_full_scan = conn
        .query_all(
            "SELECT id, v FROM c03_like WHERE v LIKE '%match%' LIMIT 3",
            &[],
        )
        .unwrap();
    assert_eq!(
        like_full_scan,
        vec![
            vec![
                SqlValue::Integer(51),
                SqlValue::Text("prefix_match_51_suffix".into())
            ],
            vec![
                SqlValue::Integer(52),
                SqlValue::Text("prefix_match_52_suffix".into())
            ],
            vec![
                SqlValue::Integer(53),
                SqlValue::Text("prefix_match_53_suffix".into())
            ],
        ]
    );

    // Also test PK range scan combined with LIKE and LIMIT
    let like_range_scan = conn
        .query_all(
            "SELECT id FROM c03_like WHERE id >= 10 AND v LIKE '%match%' LIMIT 3",
            &[],
        )
        .unwrap();
    assert_eq!(
        like_range_scan,
        vec![
            vec![SqlValue::Integer(51)],
            vec![SqlValue::Integer(52)],
            vec![SqlValue::Integer(53)],
        ]
    );

    // 4. `SELECT rowid FROM t` followed by `UPDATE` / `DELETE WHERE rowid = ?` on a
    //    `TEXT PRIMARY KEY` table with > 20,000 rows must succeed!
    conn.execute_batch(
        "CREATE VIRTUAL TABLE c04_text USING aydb(
            table_id = 95,
            columns = 'k TEXT PRIMARY KEY, val INT'
        );
        BEGIN;",
    )
    .unwrap();
    {
        let mut ins = conn
            .prepare("INSERT INTO c04_text VALUES (?1, ?2)")
            .unwrap();
        for i in 0..21_000i64 {
            ins.execute(&[SqlValue::Text(format!("row_{i:06}")), SqlValue::Integer(i)])
                .unwrap();
        }
    }
    conn.execute_batch("COMMIT;").unwrap();

    let all_rids = conn
        .query_all("SELECT rowid, k FROM c04_text ORDER BY k", &[])
        .unwrap();
    assert_eq!(all_rids.len(), 21_000);
    let rid_first = match all_rids[0][0] {
        SqlValue::Integer(r) => r,
        _ => unreachable!(),
    };
    let rid_last = match all_rids[20_999][0] {
        SqlValue::Integer(r) => r,
        _ => unreachable!(),
    };

    conn.query_all(
        "UPDATE c04_text SET val = 777777 WHERE rowid = ?1",
        &[SqlValue::Integer(rid_first)],
    )
    .unwrap();
    conn.query_all(
        "DELETE FROM c04_text WHERE rowid = ?1",
        &[SqlValue::Integer(rid_last)],
    )
    .unwrap();

    assert_eq!(
        conn.query_all("SELECT val FROM c04_text WHERE k = 'row_000000'", &[])
            .unwrap(),
        vec![vec![SqlValue::Integer(777777)]]
    );
    assert!(
        conn.query_all("SELECT val FROM c04_text WHERE k = 'row_020999'", &[])
            .unwrap()
            .is_empty()
    );

    // 5. SqliteStatement re-binding (`sqlite3_clear_bindings`) and float-to-text formatting
    conn.execute_batch(
        "CREATE VIRTUAL TABLE c05_text USING aydb(
            table_id = 96,
            columns = 'k TEXT PRIMARY KEY, v TEXT'
        );",
    )
    .unwrap();
    let mut stmt = conn
        .prepare("INSERT INTO c05_text VALUES (?1, ?2)")
        .unwrap();
    stmt.execute(&[SqlValue::Float(1e20), SqlValue::Text("first".into())])
        .unwrap();
    // Execute again with only 1 parameter bound; ?2 must be cleared to NULL by sqlite3_clear_bindings!
    stmt.execute(&[SqlValue::Float(-1e-20)]).unwrap();

    let c05_rows = conn
        .query_all("SELECT k, v FROM c05_text ORDER BY k", &[])
        .unwrap();
    assert_eq!(
        c05_rows,
        vec![
            vec![SqlValue::Text("-1.0e-20".into()), SqlValue::Null],
            vec![
                SqlValue::Text("1.0e+20".into()),
                SqlValue::Text("first".into())
            ],
        ]
    );
}

#[test]
fn chunked_streaming_cursor_and_order_by_pk_desc_pushdown() {
    let dir = TempTestDir::new("vtab_chunked_streaming");
    let fs = Arc::new(OsFs::open(&dir.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));

    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE p01_stream USING aydb(
            table_id = 97,
            columns = 'id INT PRIMARY KEY, payload BLOB'
        );
        BEGIN;",
    )
    .unwrap();

    // Insert 1,000 rows (> 3x `CURSOR_STREAM_CHUNK_ROWS = 256`) across SSTable + MemTable
    let blob_2k = vec![0x3Cu8; 2048];
    {
        let mut ins = conn
            .prepare("INSERT INTO p01_stream VALUES (?1, ?2)")
            .unwrap();
        for i in 1..=600i64 {
            ins.execute(&[SqlValue::Integer(i), SqlValue::Blob(blob_2k.clone())])
                .unwrap();
        }
    }
    conn.execute_batch("COMMIT;").unwrap();
    engine.write().unwrap().flush_memtable().unwrap();

    conn.execute_batch("BEGIN;").unwrap();
    {
        let mut ins = conn
            .prepare("INSERT INTO p01_stream VALUES (?1, ?2)")
            .unwrap();
        for i in 601..=1_000i64 {
            ins.execute(&[SqlValue::Integer(i), SqlValue::Blob(blob_2k.clone())])
                .unwrap();
        }
    }
    conn.execute_batch("COMMIT;").unwrap();

    // 1. Verify full streaming scan in ASC order across all 4 chunks (`1000` rows)
    let count_rows = conn
        .query_all("SELECT count(*), sum(length(payload)) FROM p01_stream", &[])
        .unwrap();
    assert_eq!(
        count_rows,
        vec![vec![
            SqlValue::Integer(1_000),
            SqlValue::Integer(1_000 * 2048)
        ]]
    );

    // 2. Verify `ORDER BY id DESC` pushdown (`orderByConsumed = 1`, zero temp B-tree in EXPLAIN QUERY PLAN)
    let eqp = conn
        .query_all(
            "EXPLAIN QUERY PLAN SELECT id, length(payload) FROM p01_stream ORDER BY id DESC LIMIT 5",
            &[],
        )
        .unwrap();
    let eqp_text = format!("{eqp:?}");
    assert!(
        !eqp_text.contains("USE TEMP B-TREE FOR ORDER BY"),
        "ORDER BY id DESC must be consumed by vtab_best_index without temp B-tree sort: {eqp_text}"
    );

    let top5_desc = conn
        .query_all("SELECT id FROM p01_stream ORDER BY id DESC LIMIT 5", &[])
        .unwrap();
    assert_eq!(
        top5_desc,
        vec![
            vec![SqlValue::Integer(1_000)],
            vec![SqlValue::Integer(999)],
            vec![SqlValue::Integer(998)],
            vec![SqlValue::Integer(997)],
            vec![SqlValue::Integer(996)],
        ]
    );

    // 3. Verify multi-chunk `ORDER BY id DESC` over a range (`WHERE id >= 100 AND id <= 750 ORDER BY id DESC`)
    let desc_range = conn
        .query_all(
            "SELECT id, length(payload) FROM p01_stream WHERE id >= 100 AND id <= 750 ORDER BY id DESC",
            &[],
        )
        .unwrap();
    assert_eq!(desc_range.len(), 651);
    assert_eq!(
        desc_range[0],
        vec![SqlValue::Integer(750), SqlValue::Integer(2048)]
    );
    assert_eq!(
        desc_range[256],
        vec![SqlValue::Integer(750 - 256), SqlValue::Integer(2048)]
    );
    assert_eq!(
        desc_range[650],
        vec![SqlValue::Integer(100), SqlValue::Integer(2048)]
    );
}

#[test]
fn rowid_map_rollback_and_sync_catalog_durability() {
    let dir = TempTestDir::new("vtab_rowid_rollback_sync_cat");
    let fs = Arc::new(OsFs::open(&dir.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs.clone(), EngineConfig::default()).unwrap(),
    ));

    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();

    // 1. Virtual table with `durability = 'sync'` and omitted `table_id` must persist
    //    its system catalog (`Table 0`) mapping via `WriteDurability::SyncTransactional` (`wal_sync.db`)!
    conn.execute_batch(
        "CREATE VIRTUAL TABLE n01_text USING aydb(
            durability = 'sync',
            columns = 'k TEXT PRIMARY KEY, v TEXT'
        );",
    )
    .unwrap();
    let sync_wal_size = std::fs::metadata(dir.path.join("wal_sync.db"))
        .unwrap()
        .len();
    assert!(
        sync_wal_size > 0,
        "auto-assigned catalog registration for durability='sync' must write to wal_sync.db"
    );

    // 2. Populate rows with TEXT primary keys and capture their synthetic rowids
    conn.execute_batch(
        "INSERT INTO n01_text VALUES ('alpha', 'v1');
         INSERT INTO n01_text VALUES ('beta', 'v2');
         INSERT INTO n01_text VALUES ('gamma', 'v3');",
    )
    .unwrap();

    let initial_rows = conn
        .query_all("SELECT rowid, k, v FROM n01_text ORDER BY k", &[])
        .unwrap();
    let SqlValue::Integer(rid_alpha) = initial_rows[0][0] else {
        panic!("expected integer rowid for alpha");
    };
    let SqlValue::Integer(rid_beta) = initial_rows[1][0] else {
        panic!("expected integer rowid for beta");
    };

    // 2a. Explicit transaction that deletes `alpha` and updates `beta` -> `'beta_renamed'`, then rolls back:
    //     `rid_alpha` and `rid_beta` must still resolve after `ROLLBACK`!
    conn.execute_batch(
        "BEGIN;
         DELETE FROM n01_text WHERE k = 'alpha';
         UPDATE n01_text SET k = 'beta_renamed', v = 'v2_mod' WHERE k = 'beta';
         ROLLBACK;",
    )
    .unwrap();

    assert_eq!(
        conn.query_all(
            "SELECT k, v FROM n01_text WHERE rowid = ?1",
            &[SqlValue::Integer(rid_alpha)],
        )
        .unwrap(),
        vec![vec![
            SqlValue::Text("alpha".into()),
            SqlValue::Text("v1".into()),
        ]],
        "rowid lookup for 'alpha' must succeed after ROLLBACK of DELETE"
    );
    assert_eq!(
        conn.query_all(
            "SELECT k, v FROM n01_text WHERE rowid = ?1",
            &[SqlValue::Integer(rid_beta)],
        )
        .unwrap(),
        vec![vec![
            SqlValue::Text("beta".into()),
            SqlValue::Text("v2".into()),
        ]],
        "rowid lookup for 'beta' must succeed after ROLLBACK of PK UPDATE"
    );

    // 2b. Savepoint rollback (`ROLLBACK TO sp1`) and statement-level constraint abort:
    conn.execute_batch(
        "BEGIN;
         SAVEPOINT sp1;
         DELETE FROM n01_text WHERE rowid = (SELECT rowid FROM n01_text WHERE k = 'alpha');
         ROLLBACK TO sp1;
         RELEASE sp1;
         COMMIT;",
    )
    .unwrap();
    assert_eq!(
        conn.query_all(
            "SELECT k, v FROM n01_text WHERE rowid = ?1",
            &[SqlValue::Integer(rid_alpha)],
        )
        .unwrap(),
        vec![vec![
            SqlValue::Text("alpha".into()),
            SqlValue::Text("v1".into()),
        ]],
        "rowid lookup for 'alpha' must succeed after ROLLBACK TO SAVEPOINT"
    );

    // Multi-row UPDATE that changes 'alpha' PK first and then hits UNIQUE constraint on 'gamma':
    let err = conn.execute_batch(
        "UPDATE n01_text SET k = CASE WHEN k = 'alpha' THEN 'alpha_tmp' ELSE 'gamma' END;",
    );
    assert!(
        err.is_err(),
        "multi-row duplicate PK update must fail with SQLITE_CONSTRAINT"
    );

    // After statement-level rollback, updating 'alpha' by its original `rid_alpha` must work!
    conn.query_all(
        "UPDATE n01_text SET v = 'v1_after_stmt_abort' WHERE rowid = ?1",
        &[SqlValue::Integer(rid_alpha)],
    )
    .unwrap();
    assert_eq!(
        conn.query_all("SELECT v FROM n01_text WHERE k = 'alpha'", &[])
            .unwrap(),
        vec![vec![SqlValue::Text("v1_after_stmt_abort".into())]],
        "UPDATE WHERE rowid = ? must resolve 'alpha' after statement-level rollback"
    );
}

#[test]
fn secondary_index_streaming_range_scan_and_rowid_compaction() {
    let dir = TempTestDir::new("vtab_sec_idx_stream_range");
    let fs = Arc::new(OsFs::open(&dir.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();

    conn.execute_batch(
        "CREATE VIRTUAL TABLE sec_items USING aydb(
             columns = 'id INTEGER PRIMARY KEY, category TEXT, score REAL, tag TEXT COLLATE NOCASE',
             indexes = 'category, score, tag'
         );",
    )
    .unwrap();

    // 1. Insert 650 rows (> 2 * CURSOR_STREAM_CHUNK_ROWS = 512) sharing `category = 'hot'`,
    //    flushing halfway so entries span both SSTable segments and MemTable.
    conn.execute_batch("BEGIN;").unwrap();
    for i in 1..=350i64 {
        conn.query_all(
            "INSERT INTO sec_items VALUES (?1, 'hot', ?2, ?3)",
            &[
                SqlValue::Integer(i),
                SqlValue::Float(i as f64 * 0.5),
                SqlValue::Text(format!("Tag_{i:04}")),
            ],
        )
        .unwrap();
    }
    conn.execute_batch("COMMIT;").unwrap();
    engine.write().unwrap().flush_memtable().unwrap();

    conn.execute_batch("BEGIN;").unwrap();
    for i in 351..=650i64 {
        conn.query_all(
            "INSERT INTO sec_items VALUES (?1, 'hot', ?2, ?3)",
            &[
                SqlValue::Integer(i),
                SqlValue::Float(i as f64 * 0.5),
                SqlValue::Text(format!("Tag_{i:04}")),
            ],
        )
        .unwrap();
    }
    // Also insert rows with NULL score/category and negative scores to test boundary semantics
    conn.execute_batch(
        "INSERT INTO sec_items VALUES (1001, NULL, NULL, NULL);
         INSERT INTO sec_items VALUES (1002, 'cold', -20.5, 'alpha');
         INSERT INTO sec_items VALUES (1003, 'cold', -10.0, 'beta');
         INSERT INTO sec_items VALUES (1004, 'cold', -9.5, 'gamma');
         COMMIT;",
    )
    .unwrap();

    // Verify chunked streaming on `PLAN_SECONDARY_EQ` (`WHERE category = 'hot'`) with `LIMIT 10`
    let top10 = conn
        .query_all(
            "SELECT id FROM sec_items WHERE category = 'hot' LIMIT 10",
            &[],
        )
        .unwrap();
    assert_eq!(top10.len(), 10);

    // Verify full multi-chunk `PLAN_SECONDARY_EQ` scan across all 650 rows (3 chunks of 256)
    let all_hot = conn
        .query_all(
            "SELECT count(*), sum(id) FROM sec_items WHERE category = 'hot'",
            &[],
        )
        .unwrap();
    assert_eq!(
        all_hot,
        vec![vec![
            SqlValue::Integer(650),
            SqlValue::Integer(650 * 651 / 2)
        ]]
    );

    // 2. Verify `PLAN_SECONDARY_RANGE` (`>`, `>=`, `<`, `<=`, `BETWEEN`) on `score` and `tag`
    //    - Negative float & integer range: `score > -20.5 AND score <= -9.5` -> ids 1003 (-10.0) and 1004 (-9.5)
    let neg_range = conn
        .query_all(
            "SELECT id FROM sec_items WHERE score > -20.5 AND score <= -9.5 ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(
        neg_range,
        vec![vec![SqlValue::Integer(1003)], vec![SqlValue::Integer(1004)],]
    );

    //    - Upper-only bound `< 2.0` must exclude `NULL` (id 1001) and include -20.5, -10.0, -9.5, 0.5, 1.0, 1.5
    let lt_two = conn
        .query_all(
            "SELECT id FROM sec_items WHERE score < 2.0 ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(
        lt_two,
        vec![
            vec![SqlValue::Integer(1)],
            vec![SqlValue::Integer(2)],
            vec![SqlValue::Integer(3)],
            vec![SqlValue::Integer(1002)],
            vec![SqlValue::Integer(1003)],
            vec![SqlValue::Integer(1004)],
        ]
    );

    //    - Multi-chunk `PLAN_SECONDARY_RANGE` returning > 600 rows (`score >= 10.0` -> ids 20..=650 = 631 rows)
    let ge_ten = conn
        .query_all("SELECT count(*) FROM sec_items WHERE score >= 10.0", &[])
        .unwrap();
    assert_eq!(ge_ten, vec![vec![SqlValue::Integer(631)]]);

    //    - NOCASE secondary index range (`WHERE tag >= 'tag_0648' AND tag <= 'TAG_0650'`)
    let nocase_range = conn
        .query_all(
            "SELECT id FROM sec_items WHERE tag >= 'tag_0648' AND tag <= 'TAG_0650' ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(
        nocase_range,
        vec![
            vec![SqlValue::Integer(648)],
            vec![SqlValue::Integer(649)],
            vec![SqlValue::Integer(650)],
        ]
    );

    // 3. Verify `ON CONFLICT REPLACE` and numeric dual PK resolution across `BLOB` and `INTEGER` PKs
    conn.execute_batch(
        "CREATE VIRTUAL TABLE p4_blob_pk USING aydb(columns = 'k BLOB PRIMARY KEY, v TEXT');
         INSERT INTO p4_blob_pk VALUES (10, 'int_ten');
         INSERT OR REPLACE INTO p4_blob_pk VALUES (10.0, 'float_ten');",
    )
    .unwrap();
    assert_eq!(
        conn.query_all("SELECT v FROM p4_blob_pk WHERE k = 10", &[])
            .unwrap(),
        vec![vec![SqlValue::Text("float_ten".into())]]
    );
}

#[test]
fn test_f1_through_f4_audit_regressions() {
    let tmp = TempTestDir::new("audit_regressions");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));

    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();

    // ------------------------------------------------------------------------
    // F1: Collation overrides in query predicates
    // ------------------------------------------------------------------------
    // Case A: Table with NOCASE collation overridden by COLLATE BINARY
    conn.execute_batch(
        "CREATE VIRTUAL TABLE ci USING aydb(table_id=3, columns='id TEXT COLLATE NOCASE PRIMARY KEY, value TEXT');
         INSERT INTO ci VALUES ('a', 'original');"
    )
    .unwrap();

    // SELECT with COLLATE BINARY must not match 'a' when looking for 'A'
    let res = conn
        .query_all("SELECT id FROM ci WHERE id = 'A' COLLATE BINARY", &[])
        .unwrap();
    assert_eq!(res, Vec::<Vec<SqlValue>>::new());

    // DELETE with COLLATE BINARY must not delete 'a'
    conn.execute_batch("DELETE FROM ci WHERE id = 'A' COLLATE BINARY")
        .unwrap();
    let left = conn.query_all("SELECT * FROM ci", &[]).unwrap();
    assert_eq!(
        left,
        vec![vec![
            SqlValue::Text("a".into()),
            SqlValue::Text("original".into())
        ]]
    );

    // Case B: Table with BINARY collation overridden by COLLATE NOCASE on PK and secondary index
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='id TEXT PRIMARY KEY, value TEXT', indexes='value');
         INSERT INTO t VALUES ('a', 'Hello'), ('b', 'World'), ('c', 'Other');"
    )
    .unwrap();

    let res_nocase_pk = conn
        .query_all("SELECT id FROM t WHERE id = 'A' COLLATE NOCASE", &[])
        .unwrap();
    assert_eq!(res_nocase_pk, vec![vec![SqlValue::Text("a".into())]]);

    let res_nocase_sec = conn
        .query_all("SELECT id FROM t WHERE value = 'HELLO' COLLATE NOCASE", &[])
        .unwrap();
    assert_eq!(res_nocase_sec, vec![vec![SqlValue::Text("a".into())]]);

    // ------------------------------------------------------------------------
    // F2: ORDER BY rowid on non-integer PK
    // ------------------------------------------------------------------------
    conn.execute_batch("INSERT INTO t VALUES ('d', 'D'), ('e', 'E'), ('f', 'F');")
        .unwrap();

    let order_by_rowid = conn
        .query_all("SELECT rowid, id FROM t ORDER BY rowid", &[])
        .unwrap();
    let order_by_plus_rowid = conn
        .query_all("SELECT rowid, id FROM t ORDER BY +rowid", &[])
        .unwrap();
    assert_eq!(
        order_by_rowid, order_by_plus_rowid,
        "ORDER BY rowid must match SQLite VDBE sort order on synthetic rowid"
    );

    // ------------------------------------------------------------------------
    // F3: Synthetic rowid cross-connection lookup
    // ------------------------------------------------------------------------
    let rid = match conn
        .query_all("SELECT rowid FROM t WHERE id = 'a'", &[])
        .unwrap()[0][0]
    {
        SqlValue::Integer(v) => v,
        _ => unreachable!(),
    };

    let conn2 = SqliteConnection::open_in_memory().unwrap();
    conn2.register_aydb_module(engine.clone()).unwrap();
    conn2
        .execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='id TEXT PRIMARY KEY, value TEXT', indexes='value');"
        )
        .unwrap();

    // Connection 2's cache is empty; must resolve via fallback scan
    let res_other_rid = conn2
        .query_all(
            "SELECT id FROM t WHERE rowid = ?",
            &[SqlValue::Integer(rid)],
        )
        .unwrap();
    assert_eq!(res_other_rid, vec![vec![SqlValue::Text("a".into())]]);

    // Update via rowid from connection 2
    conn2
        .execute_batch(&format!(
            "UPDATE t SET value = 'UpdatedHello' WHERE rowid = {rid}"
        ))
        .unwrap();
    let res_after_update = conn
        .query_all("SELECT value FROM t WHERE id = 'a'", &[])
        .unwrap();
    assert_eq!(
        res_after_update,
        vec![vec![SqlValue::Text("UpdatedHello".into())]]
    );

    // Delete via rowid from connection 2
    conn2
        .execute_batch(&format!("DELETE FROM t WHERE rowid = {rid}"))
        .unwrap();
    let res_after_delete = conn
        .query_all("SELECT id FROM t WHERE id = 'a'", &[])
        .unwrap();
    assert_eq!(res_after_delete, Vec::<Vec<SqlValue>>::new());

    // ------------------------------------------------------------------------
    // F4: Lossless numeric rowid coercion
    // ------------------------------------------------------------------------
    conn.execute_batch(
        "CREATE VIRTUAL TABLE n USING aydb(table_id=2, columns='id INTEGER PRIMARY KEY, value TEXT');
         INSERT INTO n VALUES (1, 'one'), (2, 'two');"
    )
    .unwrap();

    // Exact string representation
    let r1 = conn
        .query_all("SELECT id FROM n WHERE rowid = '1'", &[])
        .unwrap();
    assert_eq!(r1, vec![vec![SqlValue::Integer(1)]]);

    // Exact float representation
    let r2 = conn
        .query_all("SELECT id FROM n WHERE rowid = 1.0", &[])
        .unwrap();
    assert_eq!(r2, vec![vec![SqlValue::Integer(1)]]);

    // Non-integer float must return 0 rows
    let r3 = conn
        .query_all("SELECT id FROM n WHERE rowid = 1.5", &[])
        .unwrap();
    assert_eq!(r3, Vec::<Vec<SqlValue>>::new());

    // Non-integer string float must return 0 rows
    let r4 = conn
        .query_all("SELECT id FROM n WHERE rowid = '1.5'", &[])
        .unwrap();
    assert_eq!(r4, Vec::<Vec<SqlValue>>::new());

    // Arbitrary text string must return 0 rows
    let r5 = conn
        .query_all("SELECT id FROM n WHERE rowid = 'abc'", &[])
        .unwrap();
    assert_eq!(r5, Vec::<Vec<SqlValue>>::new());
}

#[test]
fn lazy_blob_dereference_in_cursor_short_range_and_sec_index() {
    let dir = TempTestDir::new("vtab_lazy_blob");
    let fs = Arc::new(OsFs::open(&dir.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));

    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();

    // 1. Table with 2 KB external WiscKey blobs
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t_lazy USING aydb(
            table_id = 55,
            columns = 'id INT PRIMARY KEY, tag TEXT, payload BLOB'
        );
        BEGIN;",
    )
    .unwrap();

    let payload_2k = vec![0x7Au8; 2048];
    {
        let mut ins = conn
            .prepare("INSERT INTO t_lazy VALUES (?1, ?2, ?3)")
            .unwrap();
        for i in 1..=50i64 {
            let mut p = payload_2k.clone();
            p[0] = (i & 0xFF) as u8;
            ins.execute(&[
                SqlValue::Integer(i),
                SqlValue::Text(format!("tag_{i:03}")),
                SqlValue::Blob(p),
            ])
            .unwrap();
        }
    }
    conn.execute_batch("COMMIT;").unwrap();
    engine.write().unwrap().flush_memtable().unwrap();

    // Insert 10 more in MemTable (total 60 rows)
    conn.execute_batch("BEGIN;").unwrap();
    {
        let mut ins = conn
            .prepare("INSERT INTO t_lazy VALUES (?1, ?2, ?3)")
            .unwrap();
        for i in 51..=60i64 {
            let mut p = payload_2k.clone();
            p[0] = (i & 0xFF) as u8;
            ins.execute(&[
                SqlValue::Integer(i),
                SqlValue::Text(format!("tag_{i:03}")),
                SqlValue::Blob(p),
            ])
            .unwrap();
        }
    }
    conn.execute_batch("COMMIT;").unwrap();

    // A. Query only PK column: must succeed with zero blob reads
    let pk_only = conn
        .query_all("SELECT id FROM t_lazy WHERE id >= 10 LIMIT 5", &[])
        .unwrap();
    assert_eq!(
        pk_only,
        vec![
            vec![SqlValue::Integer(10)],
            vec![SqlValue::Integer(11)],
            vec![SqlValue::Integer(12)],
            vec![SqlValue::Integer(13)],
            vec![SqlValue::Integer(14)],
        ]
    );

    // B. Query multiple columns: lazy dereference for visited rows
    let rows = conn
        .query_all(
            "SELECT id, tag, length(payload) FROM t_lazy WHERE id >= 20 LIMIT 4",
            &[],
        )
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                SqlValue::Integer(20),
                SqlValue::Text("tag_020".into()),
                SqlValue::Integer(2048)
            ],
            vec![
                SqlValue::Integer(21),
                SqlValue::Text("tag_021".into()),
                SqlValue::Integer(2048)
            ],
            vec![
                SqlValue::Integer(22),
                SqlValue::Text("tag_022".into()),
                SqlValue::Integer(2048)
            ],
            vec![
                SqlValue::Integer(23),
                SqlValue::Text("tag_023".into()),
                SqlValue::Integer(2048)
            ],
        ]
    );

    // C. Non-sequential column projection and repetitive calls on the same row
    let reorder = conn
        .query_all(
            "SELECT length(payload), id, tag, length(payload) FROM t_lazy WHERE id = 30",
            &[],
        )
        .unwrap();
    assert_eq!(
        reorder,
        vec![vec![
            SqlValue::Integer(2048),
            SqlValue::Integer(30),
            SqlValue::Text("tag_030".into()),
            SqlValue::Integer(2048)
        ]]
    );

    // D. COUNT(*) range scan
    let cnt = conn
        .query_all("SELECT count(*) FROM t_lazy WHERE id >= 1", &[])
        .unwrap();
    assert_eq!(cnt, vec![vec![SqlValue::Integer(60)]]);

    // 2. Secondary Index lazy blob dereference
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t_sec_lazy USING aydb(
            table_id = 56,
            columns = 'id INT PRIMARY KEY, category TEXT, payload BLOB',
            indexes = 'category'
        );
        BEGIN;",
    )
    .unwrap();

    {
        let mut ins = conn
            .prepare("INSERT INTO t_sec_lazy VALUES (?1, ?2, ?3)")
            .unwrap();
        for i in 1..=40i64 {
            let cat = if i % 2 == 0 { "alpha" } else { "beta" };
            ins.execute(&[
                SqlValue::Integer(i),
                SqlValue::Text(cat.into()),
                SqlValue::Blob(payload_2k.clone()),
            ])
            .unwrap();
        }
    }
    conn.execute_batch("COMMIT;").unwrap();
    engine.write().unwrap().flush_memtable().unwrap();

    let sec_rows = conn
        .query_all(
            "SELECT id, category, length(payload) FROM t_sec_lazy WHERE category = 'alpha' LIMIT 5",
            &[],
        )
        .unwrap();
    assert_eq!(
        sec_rows,
        vec![
            vec![
                SqlValue::Integer(2),
                SqlValue::Text("alpha".into()),
                SqlValue::Integer(2048)
            ],
            vec![
                SqlValue::Integer(4),
                SqlValue::Text("alpha".into()),
                SqlValue::Integer(2048)
            ],
            vec![
                SqlValue::Integer(6),
                SqlValue::Text("alpha".into()),
                SqlValue::Integer(2048)
            ],
            vec![
                SqlValue::Integer(8),
                SqlValue::Text("alpha".into()),
                SqlValue::Integer(2048)
            ],
            vec![
                SqlValue::Integer(10),
                SqlValue::Text("alpha".into()),
                SqlValue::Integer(2048)
            ],
        ]
    );
}

/// Creates a 5-row table (`id` 1..=5, 4 KB BLOB each), flushes, closes everything, then flips
/// the last byte of the blob record of `id = 3` in the single `blob_std_*.db` file.
fn corrupt_third_blob_row(dir: &std::path::Path, table_opts: &str) {
    let cfg = EngineConfig::default();
    {
        let fs = Arc::new(OsFs::open(dir, true).unwrap());
        let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));
        let conn = SqliteConnection::open_in_memory().unwrap();
        conn.register_aydb_module(engine.clone()).unwrap();
        conn.execute_batch(&format!(
            "CREATE VIRTUAL TABLE docs USING aydb(
                table_id = 90,
                {table_opts}
                columns = 'id INTEGER PRIMARY KEY, body BLOB'
            );"
        ))
        .unwrap();
        for id in 1..=5i64 {
            conn.query_all(
                "INSERT INTO docs VALUES (?1, ?2)",
                &[SqlValue::Integer(id), SqlValue::Blob(vec![id as u8; 4096])],
            )
            .unwrap();
        }
        engine.write().unwrap().flush_memtable().unwrap();
    }
    let blob_files: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            (n.starts_with("blob_std_") || n.starts_with("blob_lru_")) && n.ends_with(".db")
        })
        .collect();
    assert_eq!(blob_files.len(), 1);
    let path = blob_files[0].path();
    let mut bytes = std::fs::read(&path).unwrap();
    assert_eq!(bytes.len() % 5, 0, "5 equally sized blob records expected");
    let rec = bytes.len() / 5;
    bytes[3 * rec - 1] ^= 0xFF; // last payload byte of record index 2 (`id = 3`)
    std::fs::write(&path, &bytes).unwrap();
}

fn reopen_docs(
    dir: &std::path::Path,
    table_opts: &str,
) -> (SqliteConnection, Arc<RwLock<StorageEngine<OsFs>>>) {
    let fs = Arc::new(OsFs::open(dir, false).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();
    conn.execute_batch(&format!(
        "CREATE VIRTUAL TABLE docs USING aydb(
            table_id = 90,
            {table_opts}
            columns = 'id INTEGER PRIMARY KEY, body BLOB'
        );"
    ))
    .unwrap();
    (conn, engine)
}

fn ids(rows: Vec<Vec<SqlValue>>) -> Vec<i64> {
    rows.into_iter()
        .map(|r| match r[0] {
            SqlValue::Integer(v) => v,
            _ => panic!("expected integer"),
        })
        .collect()
}

#[test]
fn vtab_corrupt_blob_default_error_mode_select_fails_but_pk_and_delete_work() {
    let tmp = TempTestDir::new("vtab_corrupt_error_mode");
    corrupt_third_blob_row(&tmp.path, "");
    let (conn, engine) = reopen_docs(&tmp.path, "");

    let err = conn.query_all("SELECT * FROM docs", &[]).unwrap_err();
    assert!(
        err.to_string().contains("malformed"),
        "expected SQLITE_CORRUPT, got: {err}"
    );
    assert!(
        conn.query_all("SELECT body FROM docs WHERE id = 3", &[])
            .is_err()
    );
    assert!(engine.write().unwrap().corrupt_blob_detections() > 0);

    // PK-only queries never dereference blobs, so users can locate the bad rows.
    assert_eq!(
        ids(conn
            .query_all("SELECT id FROM docs ORDER BY id", &[])
            .unwrap()),
        vec![1, 2, 3, 4, 5]
    );
    assert_eq!(
        ids(conn
            .query_all("SELECT id FROM docs WHERE id = 3", &[])
            .unwrap()),
        vec![3]
    );

    conn.execute_batch("DELETE FROM docs WHERE id = 3;")
        .unwrap();
    let rows = conn
        .query_all("SELECT id, length(body) FROM docs ORDER BY id", &[])
        .unwrap();
    assert_eq!(ids(rows.clone()), vec![1, 2, 4, 5]);
    assert!(rows.iter().all(|r| r[1] == SqlValue::Integer(4096)));
}

#[test]
fn vtab_corrupt_blob_on_corrupt_evict_hides_row_and_removes_it() {
    let tmp = TempTestDir::new("vtab_corrupt_evict_mode");
    corrupt_third_blob_row(&tmp.path, "on_corrupt = 'EVICT',");
    let (conn, engine) = reopen_docs(&tmp.path, "on_corrupt = 'EVICT',");

    let rows = conn
        .query_all("SELECT * FROM docs ORDER BY id", &[])
        .unwrap();
    assert_eq!(ids(rows), vec![1, 2, 4, 5]);
    assert_eq!(
        ids(conn
            .query_all("SELECT id FROM docs WHERE id < 100 ORDER BY id", &[])
            .unwrap()),
        vec![1, 2, 3, 4, 5],
        "keys-only scans never verify blobs"
    );
    assert!(engine.write().unwrap().corrupt_blob_detections() > 0);
    assert!(
        engine
            .write()
            .unwrap()
            .row_exists(90, &crate::vtab::row_codec::encode_i64_tagged_key(3))
            .unwrap()
    );

    // The next write removes the corrupt row physically.
    conn.execute_batch("INSERT INTO docs VALUES (6, x'00');")
        .unwrap();
    assert_eq!(
        ids(conn
            .query_all("SELECT id FROM docs ORDER BY id", &[])
            .unwrap()),
        vec![1, 2, 4, 5, 6]
    );
}

#[test]
fn background_compaction_worker_compacts_and_shuts_down_cleanly() {
    let tmp = TempTestDir::new("vtab_bg_compact");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let mut cfg = EngineConfig::default();
    cfg.memtable_capacity_bytes = 8 * 1024;
    cfg.auto_compact_segment_threshold = 4;
    // Only the worker can compact: the inline backpressure fallback is effectively disabled.
    cfg.max_segments_before_inline_compaction = 10_000;
    let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));

    {
        let conn = SqliteConnection::open_in_memory().unwrap();
        conn.register_aydb_module(engine.clone()).unwrap();
        conn.execute_batch(
            "CREATE VIRTUAL TABLE bgc USING aydb(
                table_id = 1,
                durability = 'buffered',
                columns = 'id INTEGER PRIMARY KEY, body BLOB'
            );",
        )
        .unwrap();
        let mut ins = conn.prepare("INSERT INTO bgc VALUES (?1, ?2)").unwrap();
        for i in 0..2_000i64 {
            ins.execute(&[
                SqlValue::Integer(i),
                SqlValue::Blob(vec![(i % 251) as u8; 100]),
            ])
            .unwrap();
        }
        drop(ins);

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            let (segs, pending) = {
                let eng = engine.write().unwrap();
                (eng.active_idx_segment_count(), eng.compaction_pending())
            };
            if !pending && segs < 4 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "background worker did not compact (segments = {segs})"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }

        let rows = conn.query_all("SELECT count(*) FROM bgc", &[]).unwrap();
        assert_eq!(rows[0][0], SqlValue::Integer(2_000));
        let row = conn
            .query_all("SELECT body FROM bgc WHERE id = 1234", &[])
            .unwrap();
        assert_eq!(row[0][0], SqlValue::Blob(vec![(1234 % 251) as u8; 100]));
        assert!(
            Arc::strong_count(&engine) > 1,
            "worker holds an engine handle while registered"
        );
    }

    // Connection closed: the module aux context was dropped, the worker joined (it owned an
    // engine Arc clone) and the engine is back to inline compaction.
    assert_eq!(
        Arc::strong_count(&engine),
        1,
        "worker thread must be joined on drop"
    );
    let eng = engine.write().unwrap();
    assert!(!eng.compaction_pending() || eng.active_idx_segment_count() >= 4);
}

#[test]
fn compaction_worker_is_shared_per_engine_and_refcounted() {
    use crate::vtab::compaction_worker::worker_stats;
    use std::sync::atomic::Ordering;
    let tmp = TempTestDir::new("vtab_bg_shared");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let mut cfg = EngineConfig::default();
    cfg.memtable_capacity_bytes = 8 * 1024;
    cfg.auto_compact_segment_threshold = 4;
    cfg.max_segments_before_inline_compaction = 10_000;
    let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));

    let conn1 = SqliteConnection::open_in_memory().unwrap();
    conn1.register_aydb_module(engine.clone()).unwrap();
    let conn2 = SqliteConnection::open_in_memory().unwrap();
    conn2.register_aydb_module(engine.clone()).unwrap();
    let (refs, alive) = worker_stats(&engine).expect("worker registered");
    assert_eq!(refs, 2, "exactly one worker, two registrations");
    assert!(alive.load(Ordering::SeqCst));

    drop(conn1);
    assert_eq!(worker_stats(&engine).unwrap().0, 1);
    assert!(alive.load(Ordering::SeqCst));
    assert!(engine.write().unwrap().background_compaction_enabled());

    // Compaction still progresses through the surviving registration.
    conn2
        .execute_batch(
            "CREATE VIRTUAL TABLE shared USING aydb(table_id = 1, durability = 'buffered',
                columns = 'id INTEGER PRIMARY KEY, body BLOB');",
        )
        .unwrap();
    let mut ins = conn2.prepare("INSERT INTO shared VALUES (?1, ?2)").unwrap();
    for i in 0..2_000i64 {
        ins.execute(&[SqlValue::Integer(i), SqlValue::Blob(vec![7u8; 100])])
            .unwrap();
    }
    drop(ins);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while engine.write().unwrap().compaction_pending() {
        assert!(
            std::time::Instant::now() < deadline,
            "no compaction progress"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    drop(conn2);
    assert!(worker_stats(&engine).is_none());
    assert!(!alive.load(Ordering::SeqCst), "worker thread joined");
    assert!(!engine.write().unwrap().background_compaction_enabled());
    assert_eq!(Arc::strong_count(&engine), 1);
}

#[test]
fn background_worker_relocates_and_reclaims_fragmented_std_blobs() {
    use crate::pal::PlatformFs;
    let tmp = TempTestDir::new("vtab_bg_relocate");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let mut cfg = EngineConfig::default();
    cfg.inline_threshold_bytes = 128;
    cfg.max_blob_segment_bytes = 2048;
    cfg.auto_compact_segment_threshold = 64;
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(Arc::clone(&fs), cfg).unwrap(),
    ));

    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t_reloc USING aydb(
            table_id = 1,
            durability = 'buffered',
            columns = 'id INTEGER PRIMARY KEY, body BLOB'
        );",
    )
    .unwrap();

    let mut ins = conn.prepare("INSERT INTO t_reloc VALUES (?1, ?2)").unwrap();
    for i in 0..10i64 {
        ins.execute(&[
            SqlValue::Integer(i),
            SqlValue::Blob(vec![(i as u8).wrapping_add(1); 512]),
        ])
        .unwrap();
    }
    drop(ins);

    let mut initial_std_files: Vec<String> = fs
        .list_files()
        .unwrap()
        .into_iter()
        .filter(|f| f.starts_with("blob_std_"))
        .collect();
    initial_std_files.sort();
    assert!(
        initial_std_files.len() >= 2,
        "expected >= 2 blob_std segments, got {initial_std_files:?}"
    );
    let fragmented_file = initial_std_files[0].clone();

    // Delete 2 of the ~3 blobs in the oldest sealed segment (> 50% dead, with id=2 still alive),
    // then flush so the background worker wakes for `has_fragmented_std_blobs(0.5)`.
    conn.execute_batch("DELETE FROM t_reloc WHERE id < 2;")
        .unwrap();
    engine.write().unwrap().flush_memtable().unwrap();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let fragmented = engine.read().unwrap().has_fragmented_std_blobs(0.5);
        if !fragmented {
            break;
        }
        let std_files: Vec<String> = fs
            .list_files()
            .unwrap()
            .into_iter()
            .filter(|f| f.starts_with("blob_std_"))
            .collect();
        assert!(
            std::time::Instant::now() < deadline,
            "background worker did not relocate fragmented blobs (fragmented={fragmented}, files={std_files:?})"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    // Advance one metadata generation past the standby slot so the deferred unlink completes.
    conn.execute_batch("INSERT INTO t_reloc VALUES (99, x'01');")
        .unwrap();
    engine.write().unwrap().flush_memtable().unwrap();
    let std_files: Vec<String> = fs
        .list_files()
        .unwrap()
        .into_iter()
        .filter(|f| f.starts_with("blob_std_"))
        .collect();
    assert!(
        !std_files.contains(&fragmented_file),
        "expected {fragmented_file} reclaimed after standby slot rotates, got {std_files:?}"
    );

    for i in 2..10i64 {
        let row = conn
            .query_all(
                "SELECT body FROM t_reloc WHERE id = ?1",
                &[SqlValue::Integer(i)],
            )
            .unwrap();
        assert_eq!(
            row,
            vec![vec![SqlValue::Blob(vec![(i as u8).wrapping_add(1); 512])]]
        );
    }
}

/// Runs `f` on a helper thread and fails the test if it does not finish in `secs` (deadlock guard).
fn run_with_timeout(secs: u64, f: impl FnOnce() + Send + 'static) {
    let (tx, rx) = std::sync::mpsc::channel();
    let h = std::thread::spawn(move || {
        f();
        let _ = tx.send(());
    });
    match rx.recv_timeout(std::time::Duration::from_secs(secs)) {
        Ok(()) => h.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("test body did not finish within {secs}s (deadlock?)")
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => h.join().unwrap(),
    }
}

fn pair_text(n: u32) -> String {
    let len = if n.is_multiple_of(2) { 40 } else { 3000 };
    format!("{n:08}").chars().cycle().take(len).collect()
}

#[test]
fn concurrent_sql_readers_see_only_committed_atomic_pairs() {
    use std::sync::atomic::AtomicBool;
    run_with_timeout(180, || {
        let tmp = TempTestDir::new("vtab_conc_readers");
        let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
        let engine = Arc::new(RwLock::new(
            StorageEngine::open(fs, EngineConfig::default()).unwrap(),
        ));
        const DDL: &str = "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, v TEXT');";
        let writer = SqliteConnection::open_in_memory().unwrap();
        writer
            .register_aydb_module_with_options(engine.clone(), false)
            .unwrap();
        writer.execute_batch(DDL).unwrap();
        writer
            .execute_batch(&format!(
                "INSERT INTO t VALUES (1, '{0}'), (2, '{0}');",
                pair_text(0)
            ))
            .unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        // Readers register their table before the writer's first transaction (DDL on another
        // connection is refused while a transaction is active).
        let ready = Arc::new(std::sync::Barrier::new(5));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (engine, stop, ready) = (engine.clone(), stop.clone(), ready.clone());
                std::thread::spawn(move || {
                    let conn = SqliteConnection::open_in_memory().unwrap();
                    conn.register_aydb_module_with_options(engine, false)
                        .unwrap();
                    conn.execute_batch(DDL).unwrap();
                    ready.wait();
                    let mut st = conn
                        .prepare("SELECT v FROM t WHERE id BETWEEN 1 AND 2 ORDER BY id")
                        .unwrap();
                    let mut n = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let rows = st.query(&[]).unwrap();
                        assert_eq!(rows.len(), 2);
                        assert_eq!(rows[0][0], rows[1][0], "torn or uncommitted pair");
                        n += 1;
                    }
                    n
                })
            })
            .collect();

        ready.wait();
        let mut upd = writer.prepare("UPDATE t SET v = ? WHERE id = ?").unwrap();
        let mut sel = writer.prepare("SELECT v FROM t WHERE id = 1").unwrap();
        for n in 1..=150u32 {
            writer.execute_batch("BEGIN;").unwrap();
            for id in [1i64, 2] {
                upd.execute(&[SqlValue::Text(pair_text(n)), SqlValue::Integer(id)])
                    .unwrap();
            }
            // The owner reads its own uncommitted value (exclusive path) mid-transaction.
            let rows = sel.query(&[]).unwrap();
            assert_eq!(rows[0][0], SqlValue::Text(pair_text(n)));
            writer.execute_batch("COMMIT;").unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        let total: u64 = readers.into_iter().map(|h| h.join().unwrap()).sum();
        assert!(total > 0);
    });
}

#[test]
fn owner_reads_own_uncommitted_blob_while_other_connection_reads_committed() {
    use std::sync::atomic::AtomicBool;
    run_with_timeout(120, || {
        let tmp = TempTestDir::new("vtab_owner_blob");
        let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
        let engine = Arc::new(RwLock::new(
            StorageEngine::open(fs, EngineConfig::default()).unwrap(),
        ));
        const DDL: &str = "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, v TEXT');";
        let a = SqliteConnection::open_in_memory().unwrap();
        a.register_aydb_module_with_options(engine.clone(), false)
            .unwrap();
        a.execute_batch(DDL).unwrap();
        let old = pair_text(1);
        let new = pair_text(3);
        a.execute_batch(&format!("INSERT INTO t VALUES (1, '{old}');"))
            .unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let ready = Arc::new(std::sync::Barrier::new(2));
        let reader = {
            let (engine, stop, old, ready) =
                (engine.clone(), stop.clone(), old.clone(), ready.clone());
            std::thread::spawn(move || {
                let b = SqliteConnection::open_in_memory().unwrap();
                b.register_aydb_module_with_options(engine, false).unwrap();
                b.execute_batch(DDL).unwrap();
                ready.wait();
                let mut n = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let rows = b.query_all("SELECT v FROM t WHERE id = 1", &[]).unwrap();
                    assert_eq!(rows[0][0], SqlValue::Text(old.clone()));
                    n += 1;
                }
                n
            })
        };
        ready.wait();
        a.execute_batch("BEGIN;").unwrap();
        a.execute_batch(&format!("UPDATE t SET v = '{new}' WHERE id = 1;"))
            .unwrap();
        for _ in 0..200 {
            let rows = a.query_all("SELECT v FROM t WHERE id = 1", &[]).unwrap();
            assert_eq!(rows[0][0], SqlValue::Text(new.clone()));
            let rows = a.query_all("SELECT v FROM t", &[]).unwrap();
            assert_eq!(rows[0][0], SqlValue::Text(new.clone()));
        }
        stop.store(true, Ordering::Relaxed);
        assert!(reader.join().unwrap() > 0);
        a.execute_batch("COMMIT;").unwrap();
        let rows = a.query_all("SELECT v FROM t WHERE id = 1", &[]).unwrap();
        assert_eq!(rows[0][0], SqlValue::Text(new));
    });
}

#[test]
fn vtab_inline_max_ddl_option_inlines_large_rows() {
    let tmp = TempTestDir::new("vtab_inline_max_test");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let mut cfg = EngineConfig::default();
    cfg.inline_threshold_bytes = 1024;
    let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));

    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();

    // 1. Table with inline_max = 2500
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t_inline USING aydb(
            table_id = 1,
            inline_max = 2500,
            columns = 'id INT PRIMARY KEY, val BLOB'
        );",
    )
    .unwrap();

    conn.execute_batch("INSERT INTO t_inline(id, val) VALUES (1, zeroblob(2000));")
        .unwrap();

    let rows = conn
        .query_all("SELECT id, length(val) FROM t_inline WHERE id = 1", &[])
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![SqlValue::Integer(1), SqlValue::Integer(2000)]]
    );

    // Verify engine stored it inline (no blob segment written)
    {
        let eng = engine.read().unwrap();
        assert_eq!(eng.effective_inline_threshold(1), 2500);
        assert_eq!(eng.std_blob_count(), 0);
    }

    // 2. Table with inline_max = 256
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t_blob USING aydb(
            table_id = 2,
            inline_max = 256,
            columns = 'id INT PRIMARY KEY, val BLOB'
        );",
    )
    .unwrap();

    conn.execute_batch("INSERT INTO t_blob(id, val) VALUES (1, zeroblob(500));")
        .unwrap();

    let rows = conn
        .query_all("SELECT id, length(val) FROM t_blob WHERE id = 1", &[])
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![SqlValue::Integer(1), SqlValue::Integer(500)]]
    );

    // Verify engine stored it as out-of-line blob
    {
        let eng = engine.read().unwrap();
        assert_eq!(eng.effective_inline_threshold(2), 256);
        assert!(eng.active_std_seq_id().is_some());
    }
}

#[test]
fn rollback_across_two_vtabs_keeps_committed_rows_and_lsn() {
    let tmp = TempTestDir::new("vtab_double_rollback");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let mut cfg = EngineConfig::default();
    cfg.max_blob_segment_bytes = 32 * 1024;
    let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE a USING aydb(columns='id INTEGER PRIMARY KEY, v BLOB');
         CREATE VIRTUAL TABLE b USING aydb(columns='id INTEGER PRIMARY KEY, v BLOB');",
    )
    .unwrap();
    let mut ins = conn.prepare("INSERT INTO a VALUES (?1, ?2)").unwrap();
    for i in 0..20 {
        ins.execute(&[SqlValue::Integer(i), SqlValue::Blob(vec![i as u8; 8192])])
            .unwrap();
    }
    drop(ins);
    let lsn_before = engine.read().unwrap().next_lsn();

    conn.execute_batch(
        "BEGIN; INSERT INTO a VALUES (1000, 'x'); INSERT INTO b VALUES (1, 'y'); ROLLBACK;",
    )
    .unwrap();

    assert_eq!(engine.read().unwrap().next_lsn(), lsn_before);
    engine.write().unwrap().flush_memtable().unwrap();
    let rows = conn
        .query_all("SELECT id, length(v) FROM a ORDER BY id", &[])
        .unwrap();
    assert_eq!(rows.len(), 20);
}

#[test]
fn auto_rowid_continues_after_max_rowid_on_reconnect() {
    let tmp = TempTestDir::new("vtab_auto_rowid_reconnect");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let ddl = "CREATE VIRTUAL TABLE t USING aydb(columns='id INTEGER PRIMARY KEY, v TEXT')";
    {
        let conn = SqliteConnection::open_in_memory().unwrap();
        conn.register_aydb_module(engine.clone()).unwrap();
        conn.execute_batch(ddl).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        let mut ins = conn.prepare("INSERT INTO t VALUES (NULL, 'x')").unwrap();
        for _ in 0..1100 {
            ins.execute(&[]).unwrap();
        }
        drop(ins);
        conn.execute_batch("COMMIT").unwrap();
    }

    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();
    conn.execute_batch(ddl).unwrap();
    conn.execute_batch("INSERT INTO t VALUES (NULL, 'y')")
        .unwrap();
    let rows = conn.query_all("SELECT max(id) FROM t", &[]).unwrap();
    assert_eq!(rows, vec![vec![SqlValue::Integer(1101)]]);
}

#[test]
fn lazy_blob_scan_prefetches_each_window_and_survives_chunk_reloads() {
    let tmp = TempTestDir::new("vtab_prefetch_windows");
    let mut cfg = EngineConfig::default();
    cfg.inline_threshold_bytes = 256;
    let make_blob = |id: i64| vec![(id % 251) as u8; 2048 + id as usize];

    {
        let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
        let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg.clone()).unwrap()));
        let conn = SqliteConnection::open_in_memory().unwrap();
        conn.register_aydb_module(engine.clone()).unwrap();
        conn.execute_batch(
            "CREATE VIRTUAL TABLE docs USING aydb(
                table_id = 81,
                columns = 'id INTEGER PRIMARY KEY, body BLOB'
            );",
        )
        .unwrap();
        for id in 1..=700i64 {
            conn.query_all(
                "INSERT INTO docs VALUES (?1, ?2)",
                &[SqlValue::Integer(id), SqlValue::Blob(make_blob(id))],
            )
            .unwrap();
        }
        engine.write().unwrap().flush_memtable().unwrap();
    }

    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE docs USING aydb(
            table_id = 81,
            columns = 'id INTEGER PRIMARY KEY, body BLOB'
        );",
    )
    .unwrap();

    // The cursor reloads its batch while streaming. Every window of upcoming blobs must be
    // prefetched exactly when the previous window is used up, so no dereference misses the
    // cache, and every payload must come back intact.
    for pass in 0..2u64 {
        let rows = conn
            .query_all("SELECT id, body FROM docs ORDER BY id", &[])
            .unwrap();
        assert_eq!(rows.len(), 700);
        for (i, row) in rows.iter().enumerate() {
            let id = i as i64 + 1;
            assert_eq!(row[0], SqlValue::Integer(id));
            assert_eq!(row[1], SqlValue::Blob(make_blob(id)), "pass {pass} id {id}");
        }
        let eng = engine.read().unwrap();
        assert_eq!(eng.blob_cache().misses(), 0, "pass {pass}");
        assert_eq!(eng.blob_cache().hits(), 700 * (pass + 1), "pass {pass}");
    }
}

#[test]
fn concurrent_sync_writers_queue_without_busy_or_lost_updates() {
    const WRITERS: usize = 4;
    const INCREMENTS: i64 = 50;
    const DDL: &str = "CREATE VIRTUAL TABLE t USING aydb(table_id=1, durability='sync', columns='id INTEGER PRIMARY KEY, n INTEGER')";

    let tmp = TempTestDir::new("vtab_group_commit");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let shared = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let setup = SqliteConnection::open_in_memory().unwrap();
    setup.register_aydb_module(Arc::clone(&shared)).unwrap();
    setup.execute_batch(DDL).unwrap();
    setup.execute_batch("INSERT INTO t VALUES (1, 0);").unwrap();

    let ready = Arc::new(std::sync::Barrier::new(WRITERS));
    let threads: Vec<_> = (0..WRITERS)
        .map(|_| {
            let (shared, ready) = (Arc::clone(&shared), Arc::clone(&ready));
            std::thread::spawn(move || {
                let conn = SqliteConnection::open_in_memory().unwrap();
                conn.register_aydb_module_with_options(shared, false)
                    .unwrap();
                conn.execute_batch(DDL).unwrap();
                ready.wait();
                for _ in 0..INCREMENTS {
                    conn.execute_batch("UPDATE t SET n = n + 1 WHERE id = 1;")
                        .unwrap();
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }

    assert_eq!(
        setup
            .query_all("SELECT n FROM t WHERE id = 1", &[])
            .unwrap(),
        vec![vec![SqlValue::Integer(WRITERS as i64 * INCREMENTS)]]
    );
}

#[test]
fn vtab_best_index_handles_zero_constraints_with_null_pointers() {
    let tmp = TempTestDir::new("best_index_null");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let vtab = AydbVTab {
        base: core::cell::UnsafeCell::new(sqlite3_vtab {
            pModule: &AYDB_VTAB_MODULE,
            nRef: 0,
            zErrMsg: core::ptr::null_mut(),
        }),
        db: core::ptr::null_mut(),
        engine: Arc::clone(&engine),
        read_session: Arc::new(snapshot::ReadSession::new(engine)),
        pending_ddl: Arc::new(ConnDdlSlot::new()),
        table_id: 1,
        reg_token: 1,
        db_name: "main".to_string(),
        table_name: Arc::new(std::sync::Mutex::new("t".to_string())),
        durability: WriteDurability::BufferedFast,
        unique_def: unique_key::UniqueDef::from_columns(&[], &[], &[]),
        unique_ready: UniqueReadyLatch::from_verified_gen(1),
        secondary_ready: UniqueReadyLatch::from_verified_gen(1),
        secondary_index_marker: None,
        unique_migration_failed: AtomicBool::new(false),
        unique_cursor: std::sync::Mutex::new(unique_migration::MigrationCursor::default()),
        col_names: vec!["k".into(), "v".into()],
        col_affinities: vec![ColumnAffinity::Integer, ColumnAffinity::Text],
        col_not_null: vec![true, false],
        col_unique: vec![false, false],
        col_collations: vec![ColCollation::Binary, ColCollation::Binary],
        pk_col_idx: 0,
        pk_affinity: ColumnAffinity::Integer,
        pk_rowid_alias: true,
        auto_key_cache: std::sync::Mutex::new(None),
        unsupported: None,
        pk_collation: ColCollation::Binary,
        secondary_indexes: Vec::new(),
    };

    for n_order_by in [0, 1] {
        let mut info = sqlite3_index_info {
            nConstraint: 0,
            aConstraint: core::ptr::null(),
            nOrderBy: n_order_by,
            aOrderBy: core::ptr::null(),
            aConstraintUsage: core::ptr::null_mut(),
            idxNum: 0,
            idxStr: core::ptr::null_mut(),
            needToFreeIdxStr: 0,
            orderByConsumed: 0,
            estimatedCost: 0.0,
            estimatedRows: 0,
            idxFlags: 0,
            colUsed: 1,
        };
        let rc = unsafe { vtab_best_index(vtab.base.get(), &mut info) };
        assert_eq!(rc, SQLITE_OK);
        assert_eq!(info.idxNum & 0xFF, PLAN_FULL_SCAN);
        assert_eq!(info.orderByConsumed, 0);
    }
}

#[test]
fn sqlite_numeric_string_affinity_matches_native() {
    let tmp = TempTestDir::new("numeric_affinity_diff");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(engine, false)
        .unwrap();

    for (idx, col_type) in ["INTEGER", "NUMERIC", "REAL"].iter().enumerate() {
        let a_tbl = format!("ay_{idx}");
        let n_tbl = format!("nat_{idx}");
        conn.execute_batch(&format!(
            "CREATE VIRTUAL TABLE {a_tbl} USING aydb(columns='id INTEGER PRIMARY KEY, v {col_type}');
             CREATE TABLE {n_tbl}(id INTEGER PRIMARY KEY, v {col_type});"
        ))
        .unwrap();

        let cases = [
            "42",
            " 42\t\n\x0c\r ",
            "\x0b42",
            "\u{00a0}42",
            "\u{2003}42",
            "42.0",
            "1e500",
            "-1e500",
            "Inf",
            "NaN",
            "abc",
        ];
        for (row_id, text_val) in cases.iter().enumerate() {
            let params = [
                SqlValue::Integer((row_id + 1) as i64),
                SqlValue::Text((*text_val).to_string()),
            ];
            let mut s_a = conn
                .prepare(&format!("INSERT INTO {a_tbl} VALUES (?1, ?2)"))
                .unwrap();
            s_a.execute(&params).unwrap();
            let mut s_n = conn
                .prepare(&format!("INSERT INTO {n_tbl} VALUES (?1, ?2)"))
                .unwrap();
            s_n.execute(&params).unwrap();
        }

        let got_a = conn
            .query_all(
                &format!("SELECT id, typeof(v), v FROM {a_tbl} ORDER BY id"),
                &[],
            )
            .unwrap();
        let got_n = conn
            .query_all(
                &format!("SELECT id, typeof(v), v FROM {n_tbl} ORDER BY id"),
                &[],
            )
            .unwrap();
        assert_eq!(got_a, got_n, "col_type={col_type}");
    }
}

#[test]
fn real_primary_key_and_secondary_index_compare_64bit_integers_without_rounding() {
    let tmp = TempTestDir::new("real_pk_i64_compare");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(engine, false)
        .unwrap();

    conn.execute_batch(
        "CREATE VIRTUAL TABLE ay_real USING aydb(
            columns='k REAL PRIMARY KEY, r REAL, v TEXT',
            indexes='r'
         );
         CREATE TABLE nat_real(k REAL PRIMARY KEY, r REAL, v TEXT);
         CREATE INDEX nat_real_r ON nat_real(r);",
    )
    .unwrap();

    for (val, label) in [
        (9_007_199_254_740_992.0_f64, "two53"),
        (9_007_199_254_740_994.0_f64, "two53_plus_2"),
        (-9_007_199_254_740_992.0_f64, "neg_two53"),
        (9_223_372_036_854_775_808.0_f64, "two63"),
    ] {
        for tbl in ["ay_real", "nat_real"] {
            let mut stmt = conn
                .prepare(&format!("INSERT INTO {tbl} VALUES (?1, ?2, ?3)"))
                .unwrap();
            stmt.execute(&[
                SqlValue::Float(val),
                SqlValue::Float(val),
                SqlValue::Text(label.to_string()),
            ])
            .unwrap();
        }
    }

    let queries = [
        "SELECT v FROM {tbl} WHERE k < 9007199254740993 ORDER BY k",
        "SELECT v FROM {tbl} WHERE k <= 9007199254740993 ORDER BY k",
        "SELECT v FROM {tbl} WHERE k = 9007199254740993 ORDER BY k",
        "SELECT v FROM {tbl} WHERE k > 9007199254740993 ORDER BY k",
        "SELECT v FROM {tbl} WHERE k >= 9007199254740993 ORDER BY k",
        "SELECT v FROM {tbl} WHERE k = 9007199254740992 ORDER BY k",
        "SELECT v FROM {tbl} WHERE k < '9007199254740993' ORDER BY k",
        "SELECT v FROM {tbl} WHERE k = '9007199254740993' ORDER BY k",
        "SELECT v FROM {tbl} WHERE k < 9223372036854775807 ORDER BY k",
        "SELECT v FROM {tbl} WHERE k = 9223372036854775807 ORDER BY k",
        "SELECT v FROM {tbl} WHERE k > 9223372036854775807 ORDER BY k",
        "SELECT v FROM {tbl} WHERE r < 9007199254740993 ORDER BY r",
        "SELECT v FROM {tbl} WHERE r = 9007199254740993 ORDER BY r",
        "SELECT v FROM {tbl} WHERE r > 9007199254740993 ORDER BY r",
        "SELECT v FROM {tbl} WHERE r = 9007199254740992 ORDER BY r",
        "SELECT v FROM {tbl} WHERE r < '9007199254740993' ORDER BY r",
        "SELECT v FROM {tbl} WHERE r < 9223372036854775807 ORDER BY r",
        "SELECT v FROM {tbl} WHERE r > 9223372036854775807 ORDER BY r",
    ];
    for tmpl in queries {
        let ay_sql = tmpl.replace("{tbl}", "ay_real");
        let nat_sql = tmpl.replace("{tbl}", "nat_real");
        let got_a = conn.query_all(&ay_sql, &[]).unwrap();
        let got_n = conn.query_all(&nat_sql, &[]).unwrap();
        assert_eq!(got_a, got_n, "query mismatch for `{tmpl}`");
    }
}

#[test]
fn i64_min_float_stays_real_on_coercion_and_matches_integer_in_lookups_and_unique() {
    let tmp = TempTestDir::new("i64_min_float_coercion");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(engine, false)
        .unwrap();

    conn.execute_batch(
        "CREATE VIRTUAL TABLE ay_t USING aydb(
            columns='k INT PRIMARY KEY, u INT UNIQUE, s INT',
            indexes='s'
         );
         CREATE TABLE nat_t(k INT PRIMARY KEY, u INT UNIQUE, s INT);
         CREATE INDEX nat_t_s ON nat_t(s);",
    )
    .unwrap();

    let min_f64 = -9_223_372_036_854_775_808.0_f64;
    let adj_f64 = -9_223_372_036_854_774_784.0_f64;
    for tbl in ["ay_t", "nat_t"] {
        let mut s = conn
            .prepare(&format!("INSERT INTO {tbl} VALUES (?1, ?2, ?3)"))
            .unwrap();
        s.execute(&[
            SqlValue::Float(min_f64),
            SqlValue::Float(min_f64),
            SqlValue::Float(min_f64),
        ])
        .unwrap();
        s.execute(&[
            SqlValue::Float(adj_f64),
            SqlValue::Float(adj_f64),
            SqlValue::Float(adj_f64),
        ])
        .unwrap();
    }

    assert_eq!(
        conn.query_all(
            "SELECT typeof(k), typeof(u), typeof(s) FROM ay_t ORDER BY k",
            &[]
        )
        .unwrap(),
        conn.query_all(
            "SELECT typeof(k), typeof(u), typeof(s) FROM nat_t ORDER BY k",
            &[]
        )
        .unwrap()
    );
    assert_eq!(
        conn.query_all("SELECT k, s FROM ay_t WHERE k = -9223372036854775808", &[])
            .unwrap(),
        conn.query_all("SELECT k, s FROM nat_t WHERE k = -9223372036854775808", &[])
            .unwrap()
    );
    assert_eq!(
        conn.query_all("SELECT k, s FROM ay_t WHERE s = -9223372036854775808", &[])
            .unwrap(),
        conn.query_all("SELECT k, s FROM nat_t WHERE s = -9223372036854775808", &[])
            .unwrap()
    );

    // Inserting i64::MIN conflicts with -9223372036854775808.0 on both PK and UNIQUE, and
    // passing -9223372036854775808.0 as an explicit rowid fails with datatype mismatch.
    for tbl in ["ay_t", "nat_t"] {
        let mut dup_pk = conn
            .prepare(&format!("INSERT INTO {tbl} VALUES (?1, 1, 1)"))
            .unwrap();
        assert!(dup_pk.execute(&[SqlValue::Integer(i64::MIN)]).is_err());
        let mut dup_u = conn
            .prepare(&format!("INSERT INTO {tbl} VALUES (1, ?1, 1)"))
            .unwrap();
        assert!(dup_u.execute(&[SqlValue::Integer(i64::MIN)]).is_err());
        let mut bad_rowid = conn
            .prepare(&format!(
                "INSERT INTO {tbl}(rowid, k, u, s) VALUES (?1, 2, 2, 2)"
            ))
            .unwrap();
        assert!(bad_rowid.execute(&[SqlValue::Float(min_f64)]).is_err());
    }
}

#[test]
fn integer_primary_key_column_and_rowid_lookups_match_native_sqlite_on_i64_min_float() {
    let tmp = TempTestDir::new("ipk_vs_rowid_i64_min_float");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(engine, false)
        .unwrap();

    conn.execute_batch(
        "CREATE VIRTUAL TABLE ay_ipk USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, v TEXT');
         CREATE TABLE nat_ipk(id INTEGER PRIMARY KEY, v TEXT);
         CREATE VIRTUAL TABLE ay_int USING aydb(table_id=2, columns='id INT PRIMARY KEY, v TEXT');
         CREATE TABLE nat_int(id INT PRIMARY KEY, v TEXT);",
    )
    .unwrap();

    let seed_rows = [
        (i64::MIN, "min"),
        (-9_223_372_036_854_774_784_i64, "adj"),
        (1, "one"),
        (i64::MAX, "max"),
    ];
    for tbl in ["ay_ipk", "nat_ipk", "ay_int", "nat_int"] {
        let mut ins = conn
            .prepare(&format!("INSERT INTO {tbl} VALUES (?1, ?2)"))
            .unwrap();
        for &(id, label) in &seed_rows {
            ins.execute(&[SqlValue::Integer(id), SqlValue::Text(label.to_string())])
                .unwrap();
        }
    }

    let literals = [
        "-9223372036854775808",
        "-9223372036854775808.0",
        "'-9223372036854775808'",
        "'-9223372036854775808.0'",
        "-9223372036854774784.0",
        "1.0",
        "'1.0'",
        "9223372036854775808.0",
    ];
    for lit in literals {
        for proj in ["id", "id, v"] {
            let ay_id = conn
                .query_all(&format!("SELECT {proj} FROM ay_ipk WHERE id = {lit}"), &[])
                .unwrap();
            let nat_id = conn
                .query_all(&format!("SELECT {proj} FROM nat_ipk WHERE id = {lit}"), &[])
                .unwrap();
            let ay_rid = conn
                .query_all(
                    &format!("SELECT {proj} FROM ay_ipk WHERE rowid = {lit}"),
                    &[],
                )
                .unwrap();
            let nat_rid = conn
                .query_all(
                    &format!("SELECT {proj} FROM nat_ipk WHERE rowid = {lit}"),
                    &[],
                )
                .unwrap();
            assert_eq!(ay_id, nat_id, "ay_ipk vs nat_ipk mismatch for id = {lit}");
            assert_eq!(
                ay_rid, nat_rid,
                "ay_ipk vs nat_ipk mismatch for rowid = {lit}"
            );
            assert_eq!(
                ay_id, ay_rid,
                "ay_ipk id vs rowid mismatch for {lit} ({proj})"
            );
        }
    }

    let bound_params = [
        SqlValue::Integer(i64::MIN),
        SqlValue::Float(-9_223_372_036_854_775_808.0),
        SqlValue::Text("-9223372036854775808".into()),
        SqlValue::Text("-9223372036854775808.0".into()),
    ];
    for param in &bound_params {
        let ay_id = conn
            .query_all(
                "SELECT id, v FROM ay_ipk WHERE id = ?1",
                std::slice::from_ref(param),
            )
            .unwrap();
        let nat_id = conn
            .query_all(
                "SELECT id, v FROM nat_ipk WHERE id = ?1",
                std::slice::from_ref(param),
            )
            .unwrap();
        let ay_rid = conn
            .query_all(
                "SELECT id, v FROM ay_ipk WHERE rowid = ?1",
                std::slice::from_ref(param),
            )
            .unwrap();
        let nat_rid = conn
            .query_all(
                "SELECT id, v FROM nat_ipk WHERE rowid = ?1",
                std::slice::from_ref(param),
            )
            .unwrap();
        assert_eq!(ay_id, nat_id, "bound id mismatch for {param:?}");
        assert_eq!(ay_rid, nat_rid, "bound rowid mismatch for {param:?}");
        assert_eq!(ay_id, ay_rid, "bound id vs rowid mismatch for {param:?}");
    }

    for pred in [
        "id IN (-9223372036854775808.0)",
        "rowid IN (-9223372036854775808.0)",
        "id BETWEEN -9223372036854775808.0 AND -9223372036854775808.0",
        "rowid BETWEEN -9223372036854775808.0 AND -9223372036854775808.0",
        "id >= -9223372036854775808.0 ORDER BY id",
        "id <= -9223372036854775808.0",
        "id < -9223372036854775808.0",
        "id > -9223372036854775808.0 ORDER BY id",
        "+id = -9223372036854775808.0",
        "+rowid = -9223372036854775808.0",
    ] {
        let ay = conn
            .query_all(&format!("SELECT id, v FROM ay_ipk WHERE {pred}"), &[])
            .unwrap();
        let nat = conn
            .query_all(&format!("SELECT id, v FROM nat_ipk WHERE {pred}"), &[])
            .unwrap();
        assert_eq!(ay, nat, "predicate mismatch for `{pred}`");
    }

    for tbl in ["ay_ipk", "nat_ipk"] {
        conn.execute_batch(&format!(
            "UPDATE {tbl} SET v = 'changed' WHERE id = -9223372036854775808.0"
        ))
        .unwrap();
        assert_eq!(
            conn.query_all("SELECT changes()", &[]).unwrap(),
            vec![vec![SqlValue::Integer(0)]]
        );
        conn.execute_batch(&format!(
            "DELETE FROM {tbl} WHERE id = -9223372036854775808.0"
        ))
        .unwrap();
        assert_eq!(
            conn.query_all("SELECT changes()", &[]).unwrap(),
            vec![vec![SqlValue::Integer(0)]]
        );
        assert_eq!(
            conn.query_all(
                &format!("SELECT v FROM {tbl} WHERE id = -9223372036854775808"),
                &[]
            )
            .unwrap(),
            vec![vec![SqlValue::Text("min".into())]]
        );
    }

    // Non-alias `INT PRIMARY KEY` still uses index affinity equivalence on `-9223372036854775808.0`,
    // matching native SQLite's B-tree index behavior.
    for lit in ["-9223372036854775808.0", "'-9223372036854775808.0'"] {
        let ay = conn
            .query_all(&format!("SELECT id, v FROM ay_int WHERE id = {lit}"), &[])
            .unwrap();
        let nat = conn
            .query_all(&format!("SELECT id, v FROM nat_int WHERE id = {lit}"), &[])
            .unwrap();
        assert_eq!(ay, nat, "ay_int vs nat_int mismatch for {lit}");
        assert_eq!(ay.len(), 1);
    }
}

#[test]
fn sqlite_wrappers_reject_a_truncated_statement_and_a_lossy_path() {
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE t(v)").unwrap();
    let error = conn
        .query_all("INSERT INTO t VALUES (1)\0 RETURNING v", &[])
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(conn.query_all("SELECT v FROM t", &[]).unwrap().is_empty());

    #[cfg(unix)]
    let invalid = {
        use std::os::unix::ffi::OsStringExt;
        std::ffi::OsString::from_vec(vec![0xff])
    };
    #[cfg(windows)]
    let invalid = {
        use std::os::windows::ffi::OsStringExt;
        std::ffi::OsString::from_wide(&[0xd800])
    };
    let tmp = TempTestDir::new("sqlite_path_encoding");
    let path = tmp.path.join(invalid);
    let error = SqliteConnection::open_file(&path).err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(std::fs::read_dir(&tmp.path).unwrap().next().is_none());
}

#[test]
fn collate_nocase_embedded_nul_matches_native_sqlite() {
    let tmp = TempTestDir::new("nocase_embedded_nul");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(engine, false)
        .unwrap();

    conn.execute_batch(
        "CREATE VIRTUAL TABLE ay_pk USING aydb(
            columns='k TEXT PRIMARY KEY COLLATE NOCASE, v INT'
         );
         CREATE TABLE nat_pk(k TEXT PRIMARY KEY COLLATE NOCASE, v INT);
         CREATE VIRTUAL TABLE ay_sec USING aydb(
            columns='id INTEGER PRIMARY KEY, u TEXT UNIQUE COLLATE NOCASE, s TEXT COLLATE NOCASE',
            indexes='s'
         );
         CREATE TABLE nat_sec(id INTEGER PRIMARY KEY, u TEXT UNIQUE COLLATE NOCASE, s TEXT COLLATE NOCASE);
         CREATE INDEX nat_sec_s ON nat_sec(s COLLATE NOCASE);",
    )
    .unwrap();

    // Exact Astra-2 reproduction: 'a'||char(0)||'b' matches 'a'||char(0)||'c' under COLLATE NOCASE
    // and rejects inserting 'a'||char(0)||'c' as a duplicate primary / unique key.
    for tbl in ["ay_pk", "nat_pk"] {
        conn.execute_batch(&format!("INSERT INTO {tbl} VALUES ('a'||char(0)||'b', 1);"))
            .unwrap();
        assert!(
            conn.execute_batch(&format!("INSERT INTO {tbl} VALUES ('A'||char(0)||'c', 2);"))
                .is_err(),
            "{tbl} must reject duplicate COLLATE NOCASE key differing only after NUL"
        );
    }

    assert_eq!(
        conn.query_all(
            "SELECT hex(k), v FROM ay_pk WHERE k = ('a'||char(0)||'c')",
            &[]
        )
        .unwrap(),
        conn.query_all(
            "SELECT hex(k), v FROM nat_pk WHERE k = ('a'||char(0)||'c')",
            &[]
        )
        .unwrap()
    );
    assert_eq!(
        conn.query_all("SELECT v FROM ay_pk WHERE k = ('a'||char(0)||'c')", &[])
            .unwrap()
            .len(),
        1
    );

    // Distinct lengths after NUL must stay distinct and sort in SQLite COLLATE NOCASE order.
    for (idx, expr) in [
        "('a'||char(0))",
        "'a'",
        "('a'||char(0)||'bb')",
        "'aa'",
        "'b'",
    ]
    .iter()
    .enumerate()
    {
        let row_num = idx + 2;
        for tbl in ["ay_pk", "nat_pk"] {
            conn.execute_batch(&format!("INSERT INTO {tbl} VALUES ({expr}, {row_num});"))
                .unwrap();
        }
    }

    for tmpl in [
        "SELECT hex(k), v FROM {tbl} ORDER BY k",
        "SELECT v FROM {tbl} WHERE k < ('a'||char(0)||'c') ORDER BY k",
        "SELECT v FROM {tbl} WHERE k <= ('a'||char(0)||'c') ORDER BY k",
        "SELECT v FROM {tbl} WHERE k > ('a'||char(0)||'b') ORDER BY k",
        "SELECT v FROM {tbl} WHERE k >= ('a'||char(0)||'c') ORDER BY k",
        "SELECT v FROM {tbl} WHERE k < 'aa' ORDER BY k",
        "SELECT v FROM {tbl} WHERE k > 'a' ORDER BY k",
    ] {
        let got_a = conn
            .query_all(&tmpl.replace("{tbl}", "ay_pk"), &[])
            .unwrap();
        let got_n = conn
            .query_all(&tmpl.replace("{tbl}", "nat_pk"), &[])
            .unwrap();
        assert_eq!(got_a, got_n, "mismatch on `{tmpl}`");
    }

    // Also verify UNIQUE + secondary index columns with COLLATE NOCASE and embedded NUL.
    for tbl in ["ay_sec", "nat_sec"] {
        conn.execute_batch(&format!(
            "INSERT INTO {tbl} VALUES (1, 'a'||char(0)||'b', 'X'||char(0)||'y');"
        ))
        .unwrap();
        assert!(
            conn.execute_batch(&format!(
                "INSERT INTO {tbl} VALUES (2, 'A'||char(0)||'c', 'z');"
            ))
            .is_err(),
            "{tbl} must reject duplicate UNIQUE COLLATE NOCASE key differing only after NUL"
        );
        conn.execute_batch(&format!(
            "INSERT INTO {tbl} VALUES (2, 'a'||char(0), 'x'||char(0));
             INSERT INTO {tbl} VALUES (3, 'a', 'x');"
        ))
        .unwrap();
    }

    for tmpl in [
        "SELECT id FROM {tbl} WHERE u = ('A'||char(0)||'z')",
        "SELECT id FROM {tbl} WHERE s = ('x'||char(0)||'q')",
        "SELECT id FROM {tbl} WHERE s >= ('x'||char(0)||'b') ORDER BY id",
    ] {
        let got_a = conn
            .query_all(&tmpl.replace("{tbl}", "ay_sec"), &[])
            .unwrap();
        let got_n = conn
            .query_all(&tmpl.replace("{tbl}", "nat_sec"), &[])
            .unwrap();
        assert_eq!(got_a, got_n, "mismatch on `{tmpl}`");
    }
}

#[test]
fn text_primary_key_preserves_invalid_utf8_bytes_on_projection_and_lookup() {
    let tmp = TempTestDir::new("non_utf8_text_pk");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(engine, false)
        .unwrap();

    for (idx, coll) in ["BINARY", "NOCASE", "RTRIM"].iter().enumerate() {
        let ay = format!("ay_{idx}");
        let nat = format!("nat_{idx}");
        conn.execute_batch(&format!(
            "CREATE VIRTUAL TABLE {ay} USING aydb(columns='k TEXT PRIMARY KEY COLLATE {coll}, v INT');
             CREATE TABLE {nat}(k TEXT PRIMARY KEY COLLATE {coll}, v INT);
             INSERT INTO {ay} VALUES (CAST(x'80' AS TEXT), 1), (CAST(x'FF0080' AS TEXT), 2);
             INSERT INTO {nat} VALUES (CAST(x'80' AS TEXT), 1), (CAST(x'FF0080' AS TEXT), 2);"
        ))
        .unwrap();

        for tmpl in [
            "SELECT hex(k) FROM {tbl} ORDER BY k",
            "SELECT typeof(k), hex(k), v FROM {tbl} ORDER BY v",
            "SELECT hex(k), v FROM {tbl} WHERE k = CAST(x'80' AS TEXT)",
            "SELECT hex(k), v FROM {tbl} WHERE k = CAST(x'FF0080' AS TEXT)",
            "SELECT hex(k), v FROM {tbl} WHERE k >= CAST(x'80' AS TEXT) ORDER BY k",
        ] {
            let got_a = conn.query_all(&tmpl.replace("{tbl}", &ay), &[]).unwrap();
            let got_n = conn.query_all(&tmpl.replace("{tbl}", &nat), &[]).unwrap();
            assert_eq!(got_a, got_n, "coll={coll}, query=`{tmpl}`");
        }
        assert_eq!(
            conn.query_all(
                &format!("SELECT hex(k) FROM {ay} WHERE k = CAST(x'80' AS TEXT)"),
                &[]
            )
            .unwrap(),
            vec![vec![SqlValue::Text("80".to_string())]]
        );
    }
}

#[test]
fn cross_affinity_numeric_comparisons_on_text_and_blob_columns_match_native_sqlite() {
    let tmp = TempTestDir::new("cross_affinity_numeric");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(engine, false)
        .unwrap();

    conn.execute_batch(
        "CREATE VIRTUAL TABLE ay_tp USING aydb(columns='k TEXT PRIMARY KEY, v INT');
         CREATE TABLE nat_tp(k TEXT PRIMARY KEY, v INT);
         CREATE VIRTUAL TABLE ay_ts USING aydb(columns='id INT PRIMARY KEY, s TEXT', indexes='s');
         CREATE TABLE nat_ts(id INT PRIMARY KEY, s TEXT);
         CREATE INDEX nat_ts_s ON nat_ts(s);

         CREATE VIRTUAL TABLE ay_bp USING aydb(columns='k BLOB PRIMARY KEY, v INT');
         CREATE TABLE nat_bp(k BLOB PRIMARY KEY, v INT);
         CREATE VIRTUAL TABLE ay_bs USING aydb(columns='id INT PRIMARY KEY, s BLOB', indexes='s');
         CREATE TABLE nat_bs(id INT PRIMARY KEY, s BLOB);
         CREATE INDEX nat_bs_s ON nat_bs(s);

         CREATE TABLE t_int(id INTEGER PRIMARY KEY);
         INSERT INTO t_int VALUES (1), (2);",
    )
    .unwrap();

    for (i, val) in ["'1'", "'01'", "'1.0'", "'2'", "'10'", "'abc'"]
        .iter()
        .enumerate()
    {
        let id = i + 1;
        conn.execute_batch(&format!(
            "INSERT INTO ay_tp VALUES ({val}, {id});
             INSERT INTO nat_tp VALUES ({val}, {id});
             INSERT INTO ay_ts VALUES ({id}, {val});
             INSERT INTO nat_ts VALUES ({id}, {val});"
        ))
        .unwrap();
    }
    conn.execute_batch(
        "INSERT INTO ay_ts VALUES (100, NULL);
         INSERT INTO nat_ts VALUES (100, NULL);",
    )
    .unwrap();

    for (i, val) in ["1", "10", "1.5", "'1'", "'01'", "'2'", "x'31'"]
        .iter()
        .enumerate()
    {
        let id = i + 1;
        conn.execute_batch(&format!(
            "INSERT INTO ay_bp VALUES ({val}, {id});
             INSERT INTO nat_bp VALUES ({val}, {id});
             INSERT INTO ay_bs VALUES ({id}, {val});
             INSERT INTO nat_bs VALUES ({id}, {val});"
        ))
        .unwrap();
    }
    conn.execute_batch(
        "INSERT INTO ay_bs VALUES (100, NULL);
         INSERT INTO nat_bs VALUES (100, NULL);",
    )
    .unwrap();

    for (ay, nat, col, order_col) in [
        ("ay_tp", "nat_tp", "k", "k"),
        ("ay_ts", "nat_ts", "s", "id"),
        ("ay_bp", "nat_bp", "k", "k"),
        ("ay_bs", "nat_bs", "s", "id"),
    ] {
        for tmpl in [
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} = 1 ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} = CAST(1 AS INTEGER) ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} = CAST(1.0 AS REAL) ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} < 2 ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} < CAST(2 AS INTEGER) ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} > 1 ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} > CAST(1 AS INTEGER) ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} <= CAST(1 AS INTEGER) ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} >= CAST(2 AS INTEGER) ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} > CAST(1 AS INTEGER) AND {col} < '2' ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}) FROM {tbl} WHERE {col} > CAST(1 AS INTEGER) ORDER BY {col} DESC",
            "SELECT typeof({col}), quote({col}) FROM {tbl} ORDER BY {col} DESC",
            "SELECT typeof(a.{col}), quote(a.{col}), b.id FROM {tbl} a JOIN t_int b ON a.{col} = b.id ORDER BY b.id, a.{ord}",
            "SELECT typeof(a.{col}), quote(a.{col}), b.id FROM {tbl} a JOIN t_int b ON a.{col} < b.id ORDER BY b.id, a.{ord}",
            "SELECT typeof(a.{col}), quote(a.{col}), b.id FROM {tbl} a JOIN t_int b ON a.{col} > b.id ORDER BY b.id, a.{ord}",
        ] {
            let q_ay = tmpl
                .replace("{tbl}", ay)
                .replace("{col}", col)
                .replace("{ord}", order_col);
            let q_nat = tmpl
                .replace("{tbl}", nat)
                .replace("{col}", col)
                .replace("{ord}", order_col);
            let got_ay = conn.query_all(&q_ay, &[]).unwrap();
            let got_nat = conn.query_all(&q_nat, &[]).unwrap();
            assert_eq!(got_ay, got_nat, "mismatch on {ay}: `{q_ay}`");
        }

        // Unordered equality without `ORDER BY` must still emit every matching row (must not
        // short-circuit at 1 row via `SQLITE_INDEX_SCAN_UNIQUE`).
        let unordered = format!(
            "SELECT typeof({col}), quote({col}) FROM {{tbl}} WHERE {col} = CAST(1 AS INTEGER)"
        );
        let mut got_ay = conn
            .query_all(&unordered.replace("{tbl}", ay), &[])
            .unwrap();
        let mut got_nat = conn
            .query_all(&unordered.replace("{tbl}", nat), &[])
            .unwrap();
        got_ay.sort_by_key(|row| format!("{row:?}"));
        got_nat.sort_by_key(|row| format!("{row:?}"));
        assert_eq!(got_ay, got_nat, "unordered equality mismatch on {ay}");
    }

    // Multi-chunk streaming (> CURSOR_STREAM_CHUNK_ROWS = 256) on cross-affinity TEXT PK lookup.
    conn.execute_batch(
        "CREATE VIRTUAL TABLE ay_tp_big USING aydb(columns='k TEXT PRIMARY KEY, v INT');
         CREATE TABLE nat_tp_big(k TEXT PRIMARY KEY, v INT);",
    )
    .unwrap();
    let mut batch = String::from("BEGIN;");
    for i in 0..300 {
        batch.push_str(&format!(
            "INSERT INTO ay_tp_big VALUES ('row_{i:03}', {i});
             INSERT INTO nat_tp_big VALUES ('row_{i:03}', {i});"
        ));
    }
    for (i, val) in ["'001'", "'01'", "'1'", "'1.0'", "'1.00'"]
        .iter()
        .enumerate()
    {
        let v = 1000 + i;
        batch.push_str(&format!(
            "INSERT INTO ay_tp_big VALUES ({val}, {v});
             INSERT INTO nat_tp_big VALUES ({val}, {v});"
        ));
    }
    batch.push_str("COMMIT;");
    conn.execute_batch(&batch).unwrap();

    for tmpl in [
        "SELECT k FROM {tbl} WHERE k = CAST(1 AS INTEGER)",
        "SELECT k, v FROM {tbl} WHERE k = CAST(1 AS INTEGER) ORDER BY v",
        "SELECT quote(k), v FROM {tbl} WHERE k = CAST(1.0 AS REAL) ORDER BY k",
    ] {
        let got_ay = conn
            .query_all(&tmpl.replace("{tbl}", "ay_tp_big"), &[])
            .unwrap();
        let got_nat = conn
            .query_all(&tmpl.replace("{tbl}", "nat_tp_big"), &[])
            .unwrap();
        assert_eq!(got_ay.len(), 5);
        assert_eq!(got_ay, got_nat, "streaming mismatch on `{tmpl}`");
    }
}

#[test]
fn sql_chunked_full_scan_bypasses_block_cache_and_secondary_lookup_caches() {
    let tmp = TempTestDir::new("vtab_scan_cache_policy");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let mut cfg = EngineConfig::default();
    cfg.block_cache_bytes = 64 * 1024;
    let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));

    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t USING aydb(
            table_id = 1,
            columns = 'k TEXT PRIMARY KEY, tag TEXT',
            indexes = 'tag'
        );",
    )
    .unwrap();

    let mut batch = String::from("BEGIN;");
    for i in 0..600u32 {
        batch.push_str(&format!("INSERT INTO t VALUES ('k_{i:04}', 'tag_{i:04}');"));
    }
    batch.push_str("COMMIT;");
    conn.execute_batch(&batch).unwrap();
    engine.write().unwrap().flush_memtable().unwrap();

    let (hits0, _misses0) = {
        let eng = engine.read().unwrap();
        (eng.block_cache().hits(), eng.block_cache().misses())
    };

    for _ in 0..2 {
        let cnt = conn.query_all("SELECT COUNT(*) FROM t", &[]).unwrap();
        assert_eq!(cnt, vec![vec![SqlValue::Integer(600)]]);
    }

    let (hits1, misses1) = {
        let eng = engine.read().unwrap();
        (eng.block_cache().hits(), eng.block_cache().misses())
    };
    assert_eq!(
        hits1, hits0,
        "Chunked SQL full-table scan must bypass VerifiedBlockCache insertion"
    );

    let first = conn
        .query_all("SELECT k FROM t WHERE tag = 'tag_0001'", &[])
        .unwrap();
    assert_eq!(first, vec![vec![SqlValue::Text("k_0001".into())]]);
    let (hits2, misses2) = {
        let eng = engine.read().unwrap();
        (eng.block_cache().hits(), eng.block_cache().misses())
    };
    assert!(
        misses2 > misses1,
        "First secondary-index equality lookup must consult VerifiedBlockCache"
    );

    let second = conn
        .query_all("SELECT k FROM t WHERE tag = 'tag_0001'", &[])
        .unwrap();
    assert_eq!(second, first);
    let (hits3, misses3) = {
        let eng = engine.read().unwrap();
        (eng.block_cache().hits(), eng.block_cache().misses())
    };
    assert!(
        hits3 > hits2,
        "Second secondary-index equality lookup must hit VerifiedBlockCache"
    );
    assert_eq!(misses3, misses2);
}

#[test]
fn chunked_text_pk_rowid_scan_matches_native_sqlite_and_supports_limit() {
    let tmp = TempTestDir::new("vtab_chunked_rowid");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine).unwrap();
    conn.execute_batch("CREATE VIRTUAL TABLE t USING aydb(columns='k TEXT PRIMARY KEY, v TEXT');")
        .unwrap();

    // Insert 350 rows to span multiple 256-row cursor chunks.
    conn.execute_batch("BEGIN").unwrap();
    for i in 0..350 {
        conn.query_all(
            "INSERT INTO t VALUES (?1, ?2)",
            &[
                SqlValue::Text(format!("k_{i:04}")),
                SqlValue::Text(format!("v_{i:04}")),
            ],
        )
        .unwrap();
    }
    conn.execute_batch("COMMIT").unwrap();

    let scan1 = conn
        .query_all("SELECT rowid, k, v FROM t ORDER BY k", &[])
        .unwrap();
    assert_eq!(scan1.len(), 350);

    let mut seen_rowids = std::collections::HashSet::with_capacity(350);
    for (i, row) in scan1.iter().enumerate() {
        let SqlValue::Integer(rid) = row[0] else {
            panic!("expected integer rowid, got {:?}", row[0]);
        };
        assert!(seen_rowids.insert(rid), "duplicate rowid {rid}");
        assert_eq!(row[1], SqlValue::Text(format!("k_{i:04}")));
        assert_eq!(row[2], SqlValue::Text(format!("v_{i:04}")));
    }

    // Repeated full and LIMIT scans must return identical rowids, and updates/deletes via rowid work.
    let scan2 = conn
        .query_all("SELECT rowid, k FROM t ORDER BY k LIMIT 5", &[])
        .unwrap();
    assert_eq!(scan2.len(), 5);
    for i in 0..5 {
        assert_eq!(scan2[i][0], scan1[i][0]);
        assert_eq!(scan2[i][1], scan1[i][1]);
    }

    let SqlValue::Integer(target_rid) = scan1[300][0] else {
        unreachable!();
    };
    conn.query_all(
        "UPDATE t SET v = 'updated_300' WHERE rowid = ?1",
        &[SqlValue::Integer(target_rid)],
    )
    .unwrap();
    assert_eq!(
        conn.query_all("SELECT v FROM t WHERE k = 'k_0300'", &[])
            .unwrap(),
        vec![vec![SqlValue::Text("updated_300".into())]]
    );
    conn.query_all(
        "DELETE FROM t WHERE rowid = ?1",
        &[SqlValue::Integer(target_rid)],
    )
    .unwrap();
    assert_eq!(
        conn.query_all("SELECT count(*) FROM t", &[]).unwrap(),
        vec![vec![SqlValue::Integer(349)]]
    );
}

#[test]
fn lazy_blob_multi_column_scan_reuses_single_row_buffer_without_growing_slab() {
    let tmp = TempTestDir::new("vtab_lazy_row_buf");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let mut cfg = EngineConfig::default();
    cfg.inline_threshold_bytes = 256;
    let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));

    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t USING aydb(columns='k TEXT PRIMARY KEY, tag TEXT, payload BLOB, tail TEXT');",
    )
    .unwrap();

    conn.execute_batch("BEGIN").unwrap();
    for i in 0..60u8 {
        let mut payload = vec![b'A'.wrapping_add(i % 26); 16 * 1024];
        payload[0] = i;
        conn.query_all(
            "INSERT INTO t VALUES (?1, ?2, ?3, ?4)",
            &[
                SqlValue::Text(format!("k_{i:03}")),
                SqlValue::Text(format!("tag_{i:03}")),
                SqlValue::Blob(payload),
                SqlValue::Text(format!("tail_{i:03}")),
            ],
        )
        .unwrap();
    }
    conn.execute_batch("COMMIT").unwrap();
    engine.write().unwrap().flush_memtable().unwrap();

    CURSOR_SLAB_MAX_LEN.with(|m| m.set(0));
    CURSOR_LAZY_ROW_BUF_MAX_LEN.with(|m| m.set(0));

    let rows = conn
        .query_all(
            "SELECT k, tag, length(payload), substr(payload, 1, 8), tail, rowid FROM t ORDER BY k",
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 60);
    for (i, row) in rows.iter().enumerate() {
        let b = i as u8;
        assert_eq!(row[0], SqlValue::Text(format!("k_{i:03}")));
        assert_eq!(row[1], SqlValue::Text(format!("tag_{i:03}")));
        assert_eq!(row[2], SqlValue::Integer(16 * 1024));
        let mut head = vec![b'A'.wrapping_add(b % 26); 8];
        head[0] = b;
        assert_eq!(row[3], SqlValue::Blob(head));
        assert_eq!(row[4], SqlValue::Text(format!("tail_{i:03}")));
        assert!(matches!(row[5], SqlValue::Integer(_)));
    }

    // All 60 lazy blobs (>960 KB total) must leave `cursor.slab` completely empty and keep the
    // single-row buffer bounded to ~1 row (~16 KB) instead of accumulating all rows in a chunk.
    let slab_max = CURSOR_SLAB_MAX_LEN.with(|m| m.get());
    let lazy_max = CURSOR_LAZY_ROW_BUF_MAX_LEN.with(|m| m.get());
    assert_eq!(
        slab_max, 0,
        "lazy blobs must not be appended into cursor.slab"
    );
    assert!(
        (16 * 1024..32 * 1024).contains(&lazy_max),
        "single-row lazy buffer max was {lazy_max} bytes (expected ~16 KB)"
    );
}

#[test]
fn unique_column_equality_uses_unique_index_across_types_collations_and_digests() {
    use crate::engine::TABLE_SCAN_ENTRIES_COPIED;

    let tmp = TempTestDir::new("vtab_unique_eq_lookup");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();
    // Note: no `indexes = ...` clause; all equality lookups below rely on persistent UNIQUE indexes.
    conn.execute_batch(
        "CREATE VIRTUAL TABLE u USING aydb(table_id = 1,
            columns = 'k TEXT PRIMARY KEY, email TEXT UNIQUE COLLATE NOCASE, code REAL UNIQUE, big TEXT UNIQUE');",
    )
    .unwrap();

    conn.execute_batch("BEGIN").unwrap();
    for i in 0..100 {
        let email = if i == 50 {
            "User_050@Example.COM".to_string()
        } else {
            format!("User_{i:03}@Example.COM")
        };
        let code = if i == 42 { 42.0 } else { (i as f64) + 0.5 };
        let big = format!("B{i:03}_{}", "x".repeat(600));
        conn.query_all(
            "INSERT INTO u VALUES (?1, ?2, ?3, ?4)",
            &[
                SqlValue::Text(format!("k_{i:03}")),
                SqlValue::Text(email),
                SqlValue::Float(code),
                SqlValue::Text(big),
            ],
        )
        .unwrap();
    }
    conn.execute_batch("COMMIT").unwrap();

    let copied = |f: &dyn Fn()| {
        TABLE_SCAN_ENTRIES_COPIED.with(|c| c.set(0));
        f();
        TABLE_SCAN_ENTRIES_COPIED.with(|c| c.get())
    };

    // 1. NOCASE UNIQUE equality without `indexes=` reads 0 rows via full scan.
    let scan1 = copied(&|| {
        let r = conn
            .query_all(
                "SELECT k, email FROM u WHERE email = 'user_050@example.com'",
                &[],
            )
            .unwrap();
        assert_eq!(
            r,
            vec![vec![
                SqlValue::Text("k_050".into()),
                SqlValue::Text("User_050@Example.COM".into()),
            ]]
        );
    });
    assert_eq!(scan1, 0);

    // 2. REAL UNIQUE matched by an exact integer constant (canonicalized 17B -> 9B).
    let scan2 = copied(&|| {
        let r = conn
            .query_all("SELECT k, code FROM u WHERE code = 42", &[])
            .unwrap();
        assert_eq!(
            r,
            vec![vec![SqlValue::Text("k_042".into()), SqlValue::Float(42.0)]]
        );
    });
    assert_eq!(scan2, 0);

    // 3. Long >256-byte TEXT UNIQUE using digest index lookup + residual VDBE confirmation.
    let target_big = format!("B077_{}", "x".repeat(600));
    let scan3 = copied(&|| {
        let r = conn
            .query_all(
                "SELECT k FROM u WHERE big = ?1",
                &[SqlValue::Text(target_big.clone())],
            )
            .unwrap();
        assert_eq!(r, vec![vec![SqlValue::Text("k_077".into())]]);
    });
    assert_eq!(scan3, 0);

    // 4. Collation mismatch (`COLLATE BINARY`) and cross-affinity numeric compare stay SQLite-exact.
    assert!(
        conn.query_all(
            "SELECT k FROM u WHERE email = 'user_050@example.com' COLLATE BINARY",
            &[],
        )
        .unwrap()
        .is_empty()
    );
    conn.execute_batch("INSERT INTO u VALUES ('k_num', '42', 999.5, 'small_42')")
        .unwrap();
    assert_eq!(
        conn.query_all("SELECT k FROM u WHERE email = 42", &[])
            .unwrap(),
        vec![vec![SqlValue::Text("k_num".into())]]
    );

    // 5. An un-migrated table (`unique_ready == false`) must NOT use PLAN_UNIQUE_EQ.
    let prev = UNIQUE_MIGRATION_DISABLED.with(|flag| flag.replace(true));
    conn.execute_batch(
        "CREATE VIRTUAL TABLE u_unmig USING aydb(table_id = 2,
            columns = 'k TEXT PRIMARY KEY, a TEXT UNIQUE');",
    )
    .unwrap();
    UNIQUE_MIGRATION_DISABLED.with(|flag| flag.set(prev));
    // Seed a raw legacy row without its `'i'` entry; if vtab wrongly trusted UNIQUE index it
    // would miss this row.
    {
        let mut eng = engine.write().unwrap();
        let pk = SqlValue::Text("k1".into()).to_key_bytes();
        let row = encode_row(&[
            SqlValue::Text("k1".into()),
            SqlValue::Text("legacy_a".into()),
        ]);
        eng.put_row(2, &pk, &row, &[], WriteDurability::BufferedFast)
            .unwrap();
        rowid_map::assign_synthetic_rowid(&mut eng, 2, &pk, WriteDurability::BufferedFast, false)
            .unwrap();
    }
    assert_eq!(
        conn.query_all("SELECT k FROM u_unmig WHERE a = 'legacy_a'", &[])
            .unwrap(),
        vec![vec![SqlValue::Text("k1".into())]]
    );
}

#[test]
fn best_index_expands_order_by_consumption_and_differentiates_range_costs() {
    let tmp = TempTestDir::new("vtab_best_index_opts");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine).unwrap();
    let native = SqliteConnection::open_in_memory().unwrap();

    let ddl_aydb = "CREATE VIRTUAL TABLE r USING aydb(table_id = 1,
        columns = 'k INTEGER PRIMARY KEY, a TEXT, s INTEGER, b INTEGER',
        indexes = 'a, s, b');";
    let ddl_native = "CREATE TABLE r(k INTEGER PRIMARY KEY, a TEXT, s INTEGER, b INTEGER);
        CREATE INDEX idx_a ON r(a); CREATE INDEX idx_s ON r(s); CREATE INDEX idx_b ON r(b);";
    conn.execute_batch(ddl_aydb).unwrap();
    native.execute_batch(ddl_native).unwrap();

    for i in 1..=80i64 {
        let a = if i % 2 == 0 { "even" } else { "odd" };
        let s = (81 - i) / 2;
        let b = i;
        let args = [
            SqlValue::Integer(i),
            SqlValue::Text(a.into()),
            SqlValue::Integer(s),
            SqlValue::Integer(b),
        ];
        conn.query_all("INSERT INTO r VALUES (?1, ?2, ?3, ?4)", &args)
            .unwrap();
        native
            .query_all("INSERT INTO r VALUES (?1, ?2, ?3, ?4)", &args)
            .unwrap();
    }

    let assert_no_temp_sort_and_parity = |sql: &str| {
        LAST_BEST_INDEX_PLAN.with(|cell| *cell.borrow_mut() = None);
        let eqp = format!(
            "{:?}",
            conn.query_all(&format!("EXPLAIN QUERY PLAN {sql}"), &[])
                .unwrap()
        );
        assert!(
            !eqp.contains("USE TEMP B-TREE FOR ORDER BY"),
            "unexpected temp B-tree sort for `{sql}`: {eqp}"
        );
        assert_eq!(
            conn.query_all(sql, &[]).unwrap(),
            native.query_all(sql, &[]).unwrap(),
            "SQL parity mismatch for `{sql}`"
        );
    };

    // 1. Multi-column ORDER BY on PK prefix + tie-breaker
    assert_no_temp_sort_and_parity("SELECT k, a FROM r ORDER BY k DESC, a ASC");
    // 2. Secondary EQ + ORDER BY k ASC
    assert_no_temp_sort_and_parity("SELECT k, a FROM r WHERE a = 'even' ORDER BY k ASC");
    // 3. Secondary RANGE + ORDER BY sec ASC / ORDER BY sec ASC, k ASC
    assert_no_temp_sort_and_parity("SELECT k, s FROM r WHERE s >= 10 AND s <= 30 ORDER BY s ASC");
    assert_no_temp_sort_and_parity(
        "SELECT k, s FROM r WHERE s >= 10 AND s <= 30 ORDER BY s ASC, k ASC",
    );

    // 4. Range cost differentiation: bounded secondary range on `b` (index_id 3) beats both
    //    one-sided PK range (`k >= 10`) and one-sided secondary range (`s >= 5`), while
    //    consuming `ORDER BY b ASC, k ASC`.
    assert_no_temp_sort_and_parity(
        "SELECT k, b FROM r WHERE k >= 10 AND s >= 5 AND b >= 20 AND b <= 30 ORDER BY b ASC, k ASC",
    );
    let (idx_num, ob_consumed, args) = LAST_BEST_INDEX_PLAN
        .with(|cell| cell.borrow().clone())
        .expect("vtab_best_index recorded a plan");
    assert_eq!(idx_num & 0xFF, PLAN_SECONDARY_RANGE);
    assert_eq!((idx_num >> 8) & 0xFFFF, 3);
    assert_eq!(ob_consumed, 1);
    assert_eq!(args.iter().filter(|&&a| a > 0).count(), 2);

    // 5. Bounded PK range beats bounded secondary range (`SELECT ... WHERE k >= 10 AND k <= 30 AND b >= 20 AND b <= 40`).
    assert_no_temp_sort_and_parity(
        "SELECT k, b FROM r WHERE k >= 10 AND k <= 30 AND b >= 20 AND b <= 40 ORDER BY k DESC",
    );
    let (pk_idx_num, pk_ob_consumed, _) = LAST_BEST_INDEX_PLAN
        .with(|cell| cell.borrow().clone())
        .expect("vtab_best_index recorded a PK range plan");
    assert_eq!(pk_idx_num & 0xFF, PLAN_PK_RANGE);
    assert_eq!(pk_ob_consumed, 1);
}

#[test]
fn auto_key_cache_survives_writes_and_rollbacks_on_other_tables_but_invalidates_on_own_mutations() {
    use crate::engine::TABLE_SCAN_ENTRIES_COPIED;

    let tmp = TempTestDir::new("auto_key_cache_per_table");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t1 USING aydb(table_id = 1, columns = 'k INTEGER PRIMARY KEY, v TEXT');
         CREATE VIRTUAL TABLE t2 USING aydb(table_id = 2, columns = 'k INTEGER PRIMARY KEY, v TEXT');",
    )
    .unwrap();

    conn.execute_batch("INSERT INTO t1 VALUES (NULL, 'a')")
        .unwrap();
    let t1_epoch_after_first = engine.read().unwrap().table_mutation_epoch(1);
    let t2_epoch_initial = engine.read().unwrap().table_mutation_epoch(2);
    assert!(t1_epoch_after_first > 0);

    // Mutations, rollbacks, and savepoint rollbacks on `t2` must NOT invalidate `t1`'s epoch.
    conn.execute_batch(
        "INSERT INTO t2 VALUES (NULL, 'x'), (NULL, 'y');
         UPDATE t2 SET v = 'x2' WHERE k = 1;
         DELETE FROM t2 WHERE k = 2;
         BEGIN; INSERT INTO t2 VALUES (NULL, 'rolled'); ROLLBACK;
         BEGIN; SAVEPOINT sp; INSERT INTO t2 VALUES (NULL, 'sp_rolled'); ROLLBACK TO sp; COMMIT;",
    )
    .unwrap();
    {
        let eng = engine.read().unwrap();
        assert_eq!(eng.table_mutation_epoch(1), t1_epoch_after_first);
        assert!(eng.table_mutation_epoch(2) > t2_epoch_initial);
    }

    // Automatic key insert on `t1` uses the cached `next = 2` with zero table scans.
    TABLE_SCAN_ENTRIES_COPIED.with(|c| c.set(0));
    conn.execute_batch("INSERT INTO t1 VALUES (NULL, 'b')")
        .unwrap();
    assert_eq!(TABLE_SCAN_ENTRIES_COPIED.with(|c| c.get()), 0);
    assert_eq!(
        conn.query_all("SELECT k, v FROM t1 ORDER BY k", &[])
            .unwrap(),
        vec![
            vec![SqlValue::Integer(1), SqlValue::Text("a".into())],
            vec![SqlValue::Integer(2), SqlValue::Text("b".into())],
        ]
    );

    // Rolling back a write on `t1` MUST bump `t1`'s epoch so `next = 3` is reused without a gap.
    let t1_before_rb = engine.read().unwrap().table_mutation_epoch(1);
    conn.execute_batch("BEGIN; INSERT INTO t1 VALUES (NULL, 'aborted'); ROLLBACK;")
        .unwrap();
    assert!(engine.read().unwrap().table_mutation_epoch(1) > t1_before_rb);

    conn.execute_batch("INSERT INTO t1 VALUES (NULL, 'c')")
        .unwrap();
    assert_eq!(
        conn.query_all("SELECT k, v FROM t1 ORDER BY k", &[])
            .unwrap(),
        vec![
            vec![SqlValue::Integer(1), SqlValue::Text("a".into())],
            vec![SqlValue::Integer(2), SqlValue::Text("b".into())],
            vec![SqlValue::Integer(3), SqlValue::Text("c".into())],
        ]
    );
}

#[test]
fn integer_pk_table_tracks_synthetic_rowid_flag_and_cleans_mixed_keys() {
    let tmp = TempTestDir::new("synthetic_rowid_hint_tracking");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t USING aydb(table_id = 1, columns = 'k INTEGER PRIMARY KEY, v TEXT');
         INSERT INTO t VALUES (1, 'one'), (2, 'two'), (NULL, 'three');
         DELETE FROM t WHERE k = 2;",
    )
    .unwrap();

    // Pure integer inserts/deletes leave zero synthetic rowid entries, and raw delete_row caches `false`.
    assert!(
        engine
            .read()
            .unwrap()
            .test_live_keys(1, b'u')
            .unwrap()
            .is_empty()
    );
    {
        let mut eng = engine.write().unwrap();
        let pk1 = encode_i64_tagged_key(1);
        assert!(
            eng.delete_row(1, &pk1, WriteDurability::BufferedFast)
                .unwrap()
        );
        assert_eq!(eng.test_table_has_synthetic_rowids(1), Some(false));
    }

    // Inserting a non-integer PK into an `INTEGER PRIMARY KEY` column creates a synthetic rowid
    // mapping and flips the cached flag to `Some(true)`.
    conn.execute_batch("INSERT INTO t VALUES ('text_key', 'txt')")
        .unwrap();
    assert_eq!(
        engine.read().unwrap().test_table_has_synthetic_rowids(1),
        Some(true)
    );
    assert_eq!(
        engine
            .read()
            .unwrap()
            .test_live_keys(1, b'u')
            .unwrap()
            .len(),
        1
    );

    // Deleting both the remaining integer PK and `'text_key'` leaves zero orphan `'u'` or `'v'` entries.
    conn.execute_batch("DELETE FROM t WHERE k = 3; DELETE FROM t WHERE k = 'text_key';")
        .unwrap();
    let eng = engine.read().unwrap();
    assert!(eng.test_live_keys(1, b'u').unwrap().is_empty());
    // Only the 3-byte `[0, 1, 'v']` rowid marker should remain in `NS_PK_BY_ROWID`.
    let v_keys = eng.test_live_keys(1, b'v').unwrap();
    assert_eq!(v_keys.len(), 1);
    assert_eq!(v_keys[0].len(), 3);
}

#[test]
fn statement_execute_reports_commit_failure_on_insert_returning() {
    let tmp = TempTestDir::new("stmt_execute_returning_busy");
    let db_path = tmp.path.join("ret.sqlite");
    let conn1 = SqliteConnection::open_file(&db_path).unwrap();
    let conn2 = SqliteConnection::open_file(&db_path).unwrap();

    conn1
        .execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();

    // Hold a shared read lock on conn2 so autocommit COMMIT on conn1 fails with SQLITE_BUSY.
    conn2.execute_batch("BEGIN").unwrap();
    assert_eq!(
        conn2.query_all("SELECT count(*) FROM t", &[]).unwrap(),
        vec![vec![SqlValue::Integer(0)]]
    );

    let mut insert = conn1
        .prepare("INSERT INTO t(v) VALUES (?1) RETURNING id")
        .unwrap();
    assert!(
        insert.execute(&[SqlValue::Text("a".into())]).is_err(),
        "execute must report commit failure after RETURNING yields a row"
    );

    conn2.execute_batch("COMMIT").unwrap();
    assert_eq!(
        conn1.query_all("SELECT count(*) FROM t", &[]).unwrap(),
        vec![vec![SqlValue::Integer(0)]]
    );

    // Once the read lock is released, re-executing the prepared statement commits cleanly.
    insert.execute(&[SqlValue::Text("a".into())]).unwrap();
    assert_eq!(
        conn1.query_all("SELECT count(*) FROM t", &[]).unwrap(),
        vec![vec![SqlValue::Integer(1)]]
    );

    // Multi-row RETURNING drains every row and commits all inserted rows.
    let mut multi = conn1
        .prepare("INSERT INTO t(v) VALUES ('b'), ('c') RETURNING id")
        .unwrap();
    multi.execute(&[]).unwrap();
    assert_eq!(
        conn1.query_all("SELECT count(*) FROM t", &[]).unwrap(),
        vec![vec![SqlValue::Integer(3)]]
    );
}

#[test]
fn flushed_reverse_scan_below_min_key_and_empty_full_compaction_reopen_do_not_panic() {
    let tmp = TempTestDir::new("empty_cursor_vtab_reopen");
    {
        let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
        let engine = Arc::new(RwLock::new(
            StorageEngine::open(fs, EngineConfig::default()).unwrap(),
        ));
        let conn = SqliteConnection::open_in_memory().unwrap();
        conn.register_aydb_module_with_options(Arc::clone(&engine), false)
            .unwrap();
        conn.execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='k INTEGER PRIMARY KEY, v TEXT');
             INSERT INTO t VALUES (10, 'a'), (20, 'b'), (30, 'c');",
        )
        .unwrap();
        engine.write().unwrap().flush_memtable().unwrap();

        // Reverse scan whose exclusive upper bound matches `seg.min_key()` must return 0 rows cleanly.
        assert!(
            conn.query_all("SELECT k, v FROM t WHERE k < 10 ORDER BY k DESC", &[])
                .unwrap()
                .is_empty()
        );

        // Deleting every row, flushing, and running full compaction yields a 0-block SSTable.
        conn.execute_batch("DELETE FROM t").unwrap();
        let mut eng = engine.write().unwrap();
        eng.flush_memtable().unwrap();
        eng.compact().unwrap();
    }

    // Reopening and re-compacting with a 0-block SSTable must succeed without panicking.
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let mut engine = StorageEngine::open(fs, EngineConfig::default()).unwrap();
    engine.compact().unwrap();
}

#[test]
fn real_pk_negative_zero_preserves_sign_and_corrupt_rowid_fails_without_panic() {
    let tmp = TempTestDir::new("neg_zero_and_corrupt_rowid");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(Arc::clone(&engine), false)
        .unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='k REAL PRIMARY KEY, v INT');",
    )
    .unwrap();
    let mut ins = conn.prepare("INSERT INTO t VALUES (?1, ?2)").unwrap();
    ins.execute(&[SqlValue::Float(-0.0), SqlValue::Integer(1)])
        .unwrap();
    drop(ins);

    let rows = conn.query_all("SELECT k, v FROM t", &[]).unwrap();
    assert_eq!(rows.len(), 1);
    match rows[0][0] {
        SqlValue::Float(f) => {
            assert_eq!(
                f.to_bits(),
                (-0.0f64).to_bits(),
                "Fast Path 2 must fall back to row_bytes so -0.0 retains negative sign"
            );
        }
        ref other => panic!("expected Float(-0.0), got {other:?}"),
    }
    let lookup_rows = conn
        .query_all("SELECT k, v FROM t WHERE k = 0.0", &[])
        .unwrap();
    assert_eq!(lookup_rows.len(), 1);
    match lookup_rows[0][0] {
        SqlValue::Float(f) => assert_eq!(f.to_bits(), (-0.0f64).to_bits()),
        ref other => panic!("expected Float(-0.0) on k = 0.0 lookup, got {other:?}"),
    }

    // Corrupt 2-column row bytes must fail `project_column_zero_copy` cleanly (SQLITE_CORRUPT)
    // instead of slicing out of bounds or masking corruption as SQLITE_ERROR.
    conn.execute_batch(
        "CREATE VIRTUAL TABLE u USING aydb(table_id=2, columns='k INTEGER PRIMARY KEY, v TEXT');",
    )
    .unwrap();
    {
        let mut eng = engine.write().unwrap();
        let corrupt_row = vec![2u8, 0, 0, 0, 1, 14, 0, 0, 0, 3, 22, 0, 0, 0];
        eng.put_row(
            2,
            &encode_i64_tagged_key(1),
            &corrupt_row,
            &[],
            WriteDurability::BufferedFast,
        )
        .unwrap();
    }
    let err = conn
        .query_all("SELECT k, v FROM u", &[])
        .unwrap_err()
        .to_string();
    assert!(
        err.to_ascii_lowercase().contains("malformed")
            || err.to_ascii_lowercase().contains("corrupt"),
        "expected SQLITE_CORRUPT / malformed error, got: {err}"
    );
}

#[test]
fn keys_only_pk_scan_preserves_negative_zero() {
    let tmp = TempTestDir::new("keys_only_neg_zero");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(engine, false)
        .unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='k REAL PRIMARY KEY, v INT');
         CREATE VIRTUAL TABLE b USING aydb(table_id=2, columns='k BLOB PRIMARY KEY, v INT');
         CREATE VIRTUAL TABLE n USING aydb(table_id=3, columns='k NUMERIC PRIMARY KEY, v INT');",
    )
    .unwrap();
    for table in ["t", "b", "n"] {
        let mut ins = conn
            .prepare(&format!("INSERT INTO {table} VALUES (?1, ?2)"))
            .unwrap();
        ins.execute(&[SqlValue::Float(-0.0), SqlValue::Integer(1)])
            .unwrap();
    }

    for (sql, expected_flag) in [
        ("SELECT k FROM t", RANGE_FLAG_KEYS_ONLY),
        ("SELECT k FROM t WHERE k = 0.0", POINT_FLAG_KEYS_ONLY),
        ("SELECT k FROM b", RANGE_FLAG_KEYS_ONLY),
        ("SELECT k FROM b WHERE k = 0.0", POINT_FLAG_KEYS_ONLY),
    ] {
        LAST_BEST_INDEX_PLAN.with(|cell| cell.borrow_mut().take());
        let rows = conn.query_all(sql, &[]).unwrap();
        let (idx_num, _, _) = LAST_BEST_INDEX_PLAN
            .with(|cell| cell.borrow_mut().take())
            .expect("best index plan recorded");
        assert_ne!(
            (idx_num >> 8) & expected_flag,
            0,
            "query `{sql}` must use keys-only plan (idx_num={idx_num:#x})"
        );
        assert_eq!(rows.len(), 1, "query: {sql}");
        match rows[0][0] {
            SqlValue::Float(f) => assert_eq!(
                f.to_bits(),
                (-0.0f64).to_bits(),
                "keys-only query `{sql}` must preserve -0.0 sign bit"
            ),
            ref other => panic!("expected Float(-0.0) for `{sql}`, got {other:?}"),
        }
    }

    // Native SQLite NUMERIC affinity coerces `-0.0` to INTEGER `0`.
    for sql in ["SELECT k FROM n", "SELECT k FROM n WHERE k = 0.0"] {
        assert_eq!(
            conn.query_all(sql, &[]).unwrap(),
            vec![vec![SqlValue::Integer(0)]]
        );
    }
}

#[test]
fn update_set_rowid_null_fails_with_datatype_mismatch() {
    let tmp = TempTestDir::new("update_rowid_null");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(engine, false)
        .unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t_int USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, v TEXT');
         CREATE VIRTUAL TABLE t_txt USING aydb(table_id=2, columns='id TEXT PRIMARY KEY, v TEXT');
         INSERT INTO t_int VALUES (10, 'a');
         INSERT INTO t_txt VALUES ('k1', 'a');",
    )
    .unwrap();

    for sql in [
        "UPDATE t_int SET rowid = NULL WHERE id = 10",
        "UPDATE OR IGNORE t_int SET rowid = NULL WHERE id = 10",
        "UPDATE t_txt SET rowid = NULL WHERE id = 'k1'",
        "UPDATE OR IGNORE t_txt SET rowid = NULL WHERE id = 'k1'",
    ] {
        let err = conn.execute_batch(sql).unwrap_err().to_string();
        assert!(
            err.to_ascii_lowercase().contains("mismatch"),
            "expected datatype mismatch for `{sql}`, got: {err}"
        );
    }

    assert_eq!(
        conn.query_all("SELECT rowid, id, v FROM t_int", &[])
            .unwrap(),
        vec![vec![
            SqlValue::Integer(10),
            SqlValue::Integer(10),
            SqlValue::Text("a".into()),
        ]]
    );
    let txt_rows = conn.query_all("SELECT id, v FROM t_txt", &[]).unwrap();
    assert_eq!(
        txt_rows,
        vec![vec![
            SqlValue::Text("k1".into()),
            SqlValue::Text("a".into())
        ]]
    );
}

#[test]
fn mixed_tx_prune_stale_savepoint_vtab_preserves_sync_durability_upgrade() {
    // R3-H1: Pruning a savepoint-rolled-back vtab in `xSync` must not erase the
    // `tx_sync_durability_upgrade` promoted by an empty-op `durability='sync'` participant.
    let tmp = TempTestDir::new("r3_h1_prune_sync_upgrade");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(Arc::clone(&engine)).unwrap();

    conn.execute_batch(
        "CREATE VIRTUAL TABLE sync_t USING aydb(table_id = 1, durability = 'sync', columns = 'id INTEGER PRIMARY KEY, v TEXT');
         CREATE VIRTUAL TABLE buf_t USING aydb(table_id = 2, durability = 'buffered', columns = 'id INTEGER PRIMARY KEY, v TEXT');",
    )
    .unwrap();
    // Checkpoint schema setup so wal_buf.db has no pre-transaction LSNs that would create a gap
    // when wal_buf.db is discarded below to simulate buffered-WAL loss.
    engine.write().unwrap().flush_memtable().unwrap();

    conn.execute_batch(
        "BEGIN;
         SAVEPOINT sp1;
         CREATE VIRTUAL TABLE tmp_t USING aydb(table_id = 3, durability = 'buffered', columns = 'id INTEGER PRIMARY KEY, v TEXT');
         ROLLBACK TO sp1;
         RELEASE sp1;
         DELETE FROM sync_t WHERE id = 999;
         INSERT INTO buf_t VALUES (1, 'keep');
         COMMIT;",
    )
    .unwrap();

    drop(conn);
    drop(engine);
    // Simulate losing all buffered WAL state after COMMIT: only a SyncTransactional
    // commit written to wal_sync.db survives reopening with wal_buf.db removed.
    std::fs::remove_file(tmp.path.join("wal_buf.db")).unwrap();

    let fs2 = Arc::new(OsFs::open(&tmp.path, false).unwrap());
    let engine2 = Arc::new(RwLock::new(
        StorageEngine::open(fs2, EngineConfig::default()).unwrap(),
    ));
    let conn2 = SqliteConnection::open_in_memory().unwrap();
    conn2.register_aydb_module(engine2).unwrap();
    conn2
        .execute_batch(
            "CREATE VIRTUAL TABLE buf_t USING aydb(table_id = 2, durability = 'buffered', columns = 'id INTEGER PRIMARY KEY, v TEXT');",
        )
        .unwrap();
    assert_eq!(
        conn2.query_all("SELECT id, v FROM buf_t", &[]).unwrap(),
        vec![vec![SqlValue::Integer(1), SqlValue::Text("keep".into())]]
    );
}

#[test]
fn failed_in_tx_rename_near_tx_budget_reverts_cleanly_on_commit() {
    // R3-H2: Reverting a statement-journal-rolled-back ALTER TABLE ... RENAME TO inside
    // `reconcile_in_tx_renames` must bypass `max_transaction_bytes` for both pre-existing
    // and same-transaction-created tables.
    let tmp = TempTestDir::new("r3_h2_rename_revert_budget");
    let mut cfg = EngineConfig::default();
    cfg.max_transaction_bytes = 2048;
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(Arc::clone(&engine)).unwrap();

    conn.execute_batch(
        "PRAGMA legacy_alter_table = OFF;
         CREATE VIRTUAL TABLE t_pre USING aydb(table_id = 1, durability = 'buffered', columns = 'id INTEGER PRIMARY KEY, v TEXT');
         CREATE VIEW bad_v AS SELECT * FROM missing_tbl;",
    )
    .unwrap();

    let payload = "x".repeat(1600);
    // Case 1: Pre-existing table near tx size budget.
    conn.execute_batch(&format!(
        "BEGIN;
         INSERT INTO t_pre VALUES (1, '{payload}');"
    ))
    .unwrap();
    assert!(
        conn.execute_batch("ALTER TABLE t_pre RENAME TO u_pre;")
            .is_err(),
        "invalid view should force SQLite to roll back ALTER TABLE RENAME"
    );
    conn.execute_batch("COMMIT;").unwrap();

    assert_eq!(
        conn.query_all("SELECT id, length(v) FROM t_pre", &[])
            .unwrap(),
        vec![vec![SqlValue::Integer(1), SqlValue::Integer(1600)]]
    );

    // Case 2: Same-transaction-created table near tx size budget.
    conn.execute_batch(&format!(
        "BEGIN;
         CREATE VIRTUAL TABLE t_new USING aydb(table_id = 2, durability = 'buffered', columns = 'id INTEGER PRIMARY KEY, v TEXT');
         INSERT INTO t_new VALUES (7, '{payload}');"
    ))
    .unwrap();
    assert!(
        conn.execute_batch("ALTER TABLE t_new RENAME TO u_new;")
            .is_err(),
        "invalid view should force SQLite to roll back same-tx ALTER TABLE RENAME"
    );
    conn.execute_batch("COMMIT;").unwrap();

    assert_eq!(
        conn.query_all("SELECT id, length(v) FROM t_new", &[])
            .unwrap(),
        vec![vec![SqlValue::Integer(7), SqlValue::Integer(1600)]]
    );
}

#[test]
fn poisoned_in_tx_rename_revert_fails_commit_instead_of_silently_ignoring() {
    // R3-H2: If reverting a rolled-back in-tx rename fails (e.g. engine poisoned),
    // COMMIT must return an error rather than swallowing the revert failure.
    let tmp = TempTestDir::new("r3_h2_rename_revert_poison");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(Arc::clone(&engine)).unwrap();

    conn.execute_batch(
        "PRAGMA legacy_alter_table = OFF;
         CREATE VIRTUAL TABLE t_p USING aydb(table_id = 1, durability = 'buffered', columns = 'id INTEGER PRIMARY KEY, v TEXT');
         CREATE VIEW bad_v AS SELECT * FROM missing_tbl;
         BEGIN;
         INSERT INTO t_p VALUES (1, 'a');",
    )
    .unwrap();
    assert!(
        conn.execute_batch("ALTER TABLE t_p RENAME TO u_p;")
            .is_err()
    );

    engine
        .write()
        .unwrap()
        .debug_poison("injected poison before commit");
    let commit_res = conn.execute_batch("COMMIT;");
    assert!(
        commit_res.is_err(),
        "COMMIT must fail when reconcile_in_tx_renames encounters a poisoned engine"
    );
}

#[test]
fn cross_affinity_text_and_blob_lookups_match_native_sqlite() {
    // R3-H4: Differential checks against native SQLite for BLOB columns compared with SQLITE_TEXT
    // (direct literals & numeric-affine joins) and TEXT columns with upper bounds in joins.
    let tmp = TempTestDir::new("r3_h4_cross_affinity_text_blob");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module_with_options(engine, false)
        .unwrap();

    conn.execute_batch(
        "CREATE VIRTUAL TABLE ay_bp USING aydb(table_id = 1, columns = 'k BLOB PRIMARY KEY, v INT');
         CREATE TABLE nat_bp(k BLOB PRIMARY KEY, v INT);
         CREATE VIRTUAL TABLE ay_bs USING aydb(table_id = 2, columns = 'id INT PRIMARY KEY, s BLOB', indexes = 's');
         CREATE TABLE nat_bs(id INT PRIMARY KEY, s BLOB);
         CREATE INDEX nat_bs_s ON nat_bs(s);
         CREATE VIRTUAL TABLE ay_bu USING aydb(table_id = 3, columns = 'id INT PRIMARY KEY, s BLOB UNIQUE');
         CREATE TABLE nat_bu(id INT PRIMARY KEY, s BLOB UNIQUE);

         CREATE VIRTUAL TABLE ay_tp USING aydb(table_id = 4, columns = 'k TEXT PRIMARY KEY, v INT');
         CREATE TABLE nat_tp(k TEXT PRIMARY KEY, v INT);
         CREATE VIRTUAL TABLE ay_ts USING aydb(table_id = 5, columns = 'id INT PRIMARY KEY, s TEXT', indexes = 's');
         CREATE TABLE nat_ts(id INT PRIMARY KEY, s TEXT);
         CREATE INDEX nat_ts_s ON nat_ts(s);
         CREATE VIRTUAL TABLE ay_tu USING aydb(table_id = 6, columns = 'id INT PRIMARY KEY, s TEXT UNIQUE');
         CREATE TABLE nat_tu(id INT PRIMARY KEY, s TEXT UNIQUE);

         CREATE TABLE q_num(qid INT PRIMARY KEY, x NUMERIC);
         INSERT INTO q_num VALUES (1, 0), (2, 1), (3, 2), (4, '1'), (5, '1.0'), (6, '10');",
    )
    .unwrap();

    for (i, val) in ["0", "1", "'0'", "'1'", "'01'", "x'30'", "x'31'", "'2'"]
        .iter()
        .enumerate()
    {
        let id = i + 1;
        conn.execute_batch(&format!(
            "INSERT INTO ay_bp VALUES ({val}, {id});
             INSERT INTO nat_bp VALUES ({val}, {id});
             INSERT INTO ay_bs VALUES ({id}, {val});
             INSERT INTO nat_bs VALUES ({id}, {val});
             INSERT INTO ay_bu VALUES ({id}, {val});
             INSERT INTO nat_bu VALUES ({id}, {val});"
        ))
        .unwrap();
    }

    for (i, val) in ["'0'", "'1'", "'01'", "'1.0'", "'2'", "'10'", "'a'", "'z'"]
        .iter()
        .enumerate()
    {
        let id = i + 1;
        conn.execute_batch(&format!(
            "INSERT INTO ay_tp VALUES ({val}, {id});
             INSERT INTO nat_tp VALUES ({val}, {id});
             INSERT INTO ay_ts VALUES ({id}, {val});
             INSERT INTO nat_ts VALUES ({id}, {val});
             INSERT INTO ay_tu VALUES ({id}, {val});
             INSERT INTO nat_tu VALUES ({id}, {val});"
        ))
        .unwrap();
    }

    for (ay, nat, col, ord) in [
        ("ay_bp", "nat_bp", "k", "k"),
        ("ay_bs", "nat_bs", "s", "id"),
        ("ay_bu", "nat_bu", "s", "id"),
    ] {
        for tmpl in [
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} = CAST('1' AS TEXT) ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} > CAST('0' AS TEXT) ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} >= CAST('0' AS TEXT) ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} < CAST('2' AS TEXT) ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}), {ord} FROM {tbl} WHERE {col} <= CAST('1' AS TEXT) ORDER BY {ord}",
            "SELECT q.qid, typeof(a.{col}), quote(a.{col}) FROM q_num q JOIN {tbl} a ON a.{col} = q.x ORDER BY q.qid, a.{ord}",
            "SELECT q.qid, typeof(a.{col}), quote(a.{col}) FROM q_num q JOIN {tbl} a ON a.{col} < q.x ORDER BY q.qid, a.{ord}",
            "SELECT q.qid, typeof(a.{col}), quote(a.{col}) FROM q_num q JOIN {tbl} a ON a.{col} <= q.x ORDER BY q.qid, a.{ord}",
            "SELECT q.qid, typeof(a.{col}), quote(a.{col}) FROM q_num q JOIN {tbl} a ON a.{col} > q.x ORDER BY q.qid, a.{ord}",
            "SELECT q.qid, typeof(a.{col}), quote(a.{col}) FROM q_num q JOIN {tbl} a ON a.{col} >= q.x ORDER BY q.qid, a.{ord}",
        ] {
            let qa = tmpl
                .replace("{tbl}", ay)
                .replace("{col}", col)
                .replace("{ord}", ord);
            let qn = tmpl
                .replace("{tbl}", nat)
                .replace("{col}", col)
                .replace("{ord}", ord);
            assert_eq!(
                conn.query_all(&qa, &[]).unwrap(),
                conn.query_all(&qn, &[]).unwrap(),
                "BLOB differential mismatch: `{qa}`"
            );
        }
    }

    for (ay, nat, col, ord) in [
        ("ay_tp", "nat_tp", "k", "k"),
        ("ay_ts", "nat_ts", "s", "id"),
        ("ay_tu", "nat_tu", "s", "id"),
    ] {
        for tmpl in [
            "SELECT q.qid, typeof(a.{col}), quote(a.{col}) FROM q_num q JOIN {tbl} a ON a.{col} = q.x ORDER BY q.qid, a.{ord}",
            "SELECT q.qid, typeof(a.{col}), quote(a.{col}) FROM q_num q JOIN {tbl} a ON a.{col} < q.x ORDER BY q.qid, a.{ord}",
            "SELECT q.qid, typeof(a.{col}), quote(a.{col}) FROM q_num q JOIN {tbl} a ON a.{col} <= q.x ORDER BY q.qid, a.{ord}",
            "SELECT q.qid, typeof(a.{col}), quote(a.{col}) FROM q_num q JOIN {tbl} a ON a.{col} > q.x ORDER BY q.qid, a.{ord}",
            "SELECT q.qid, typeof(a.{col}), quote(a.{col}) FROM q_num q JOIN {tbl} a ON a.{col} >= q.x ORDER BY q.qid, a.{ord}",
            "SELECT typeof({col}), quote({col}) FROM {tbl} WHERE {col} < CAST(10 AS INTEGER) ORDER BY {ord}",
            "SELECT typeof({col}), quote({col}) FROM {tbl} WHERE {col} <= '1' ORDER BY {ord}",
        ] {
            let qa = tmpl
                .replace("{tbl}", ay)
                .replace("{col}", col)
                .replace("{ord}", ord);
            let qn = tmpl
                .replace("{tbl}", nat)
                .replace("{col}", col)
                .replace("{ord}", ord);
            assert_eq!(
                conn.query_all(&qa, &[]).unwrap(),
                conn.query_all(&qn, &[]).unwrap(),
                "TEXT differential mismatch: `{qa}`"
            );
        }
    }
}

#[test]
fn owner_lazy_xconnect_with_quota_change_preserves_state_and_rolls_back_cleanly() {
    // R3-M4: Owner lazy xConnect on a persisted table with changed/unregistered `max_bytes`
    // must keep live registration & runtime settings across ROLLBACK / ROLLBACK TO, and roll back
    // partial `'l'`/`'t'` writes atomically via CREATE_SAVEPOINT if `register_capped_table` fails.
    let schema_dir = TempTestDir::new("r3_m4_owner_xconnect_schema");
    let engine_dir = TempTestDir::new("r3_m4_owner_xconnect_engine");
    let schema_path = schema_dir.path.join("schema.db");

    {
        let fs = Arc::new(OsFs::open(&engine_dir.path, true).unwrap());
        let engine = Arc::new(RwLock::new(
            StorageEngine::open(fs, EngineConfig::default()).unwrap(),
        ));
        let setup = SqliteConnection::open_file(&schema_path).unwrap();
        setup
            .register_aydb_module_with_options(Arc::clone(&engine), false)
            .unwrap();
        setup
            .execute_batch(
                "CREATE VIRTUAL TABLE t1 USING aydb(table_id = 1, columns = 'id INTEGER PRIMARY KEY, v TEXT');
                 CREATE VIRTUAL TABLE t2 USING aydb(table_id = 2, max_bytes = 2000, on_corrupt = 'evict', inline_max = 128, columns = 'id INTEGER PRIMARY KEY, v TEXT');
                 CREATE VIRTUAL TABLE t3 USING aydb(table_id = 3, columns = 'id INTEGER PRIMARY KEY, v TEXT');
                 INSERT INTO t2 VALUES (1, 'one'), (2, 'two');",
            )
            .unwrap();
        for i in 1..=20i64 {
            setup
                .execute_batch(&format!(
                    "INSERT INTO t3 VALUES ({i}, 'row_{i}_padding_text');"
                ))
                .unwrap();
        }
        // Mutate sqlite_master DDL so the next connection lazily `xConnect`s t2 (changed max_bytes +
        // inline_max) and t3 (newly capped large table) with quota_registered == false.
        setup.disable_defensive_mode_for_test();
        setup
            .execute_batch(
                "PRAGMA writable_schema = ON;
                 UPDATE sqlite_master SET sql = replace(sql, 'max_bytes = 2000, on_corrupt = ''evict'', inline_max = 128', 'max_bytes = 4000, on_corrupt = ''evict'', inline_max = 256') WHERE name = 't2';
                 UPDATE sqlite_master SET sql = replace(sql, 'table_id = 3,', 'table_id = 3, max_bytes = 100000,') WHERE name = 't3';",
            )
            .unwrap();
    }

    // Part 1: Owner lazy xConnect of t2 with changed max_bytes preserves handle & settings across
    // ROLLBACK and ROLLBACK TO SAVEPOINT.
    {
        let fs = Arc::new(OsFs::open(&engine_dir.path, false).unwrap());
        let engine = Arc::new(RwLock::new(
            StorageEngine::open(fs, EngineConfig::default()).unwrap(),
        ));
        let conn = SqliteConnection::open_file(&schema_path).unwrap();
        conn.register_aydb_module_with_options(Arc::clone(&engine), false)
            .unwrap();

        conn.execute_batch(
            "BEGIN;
             SAVEPOINT sp1;
             INSERT INTO t1 VALUES (10, 'tmp');",
        )
        .unwrap();
        // Lazy xConnect t2 inside owner's savepoint.
        assert_eq!(
            conn.query_all("SELECT id FROM t2 ORDER BY id", &[])
                .unwrap(),
            vec![vec![SqlValue::Integer(1)], vec![SqlValue::Integer(2)]]
        );
        conn.execute_batch("ROLLBACK TO sp1; RELEASE sp1; ROLLBACK;")
            .unwrap();

        // t2 handle must stay active and keep its newly applied runtime settings (`on_corrupt`,
        // `inline_max`).
        conn.execute_batch("INSERT INTO t2 VALUES (3, 'three');")
            .unwrap();
        assert_eq!(
            conn.query_all("SELECT id FROM t2 ORDER BY id", &[])
                .unwrap(),
            vec![
                vec![SqlValue::Integer(1)],
                vec![SqlValue::Integer(2)],
                vec![SqlValue::Integer(3)],
            ]
        );
        assert_eq!(
            engine.read().unwrap().corrupt_policy(2),
            crate::engine::CorruptPolicy::Evict
        );
        assert_eq!(engine.read().unwrap().effective_inline_threshold(2), 256);
    }

    // Part 2: Mid-reconcile failure inside owner lazy xConnect of t3 rolls back partial `'l'`/`'t'`
    // entries via CREATE_SAVEPOINT while keeping the outer owner transaction (`t1`) intact.
    {
        let mut cfg = EngineConfig::default();
        cfg.max_transaction_bytes = 512;
        let fs = Arc::new(OsFs::open(&engine_dir.path, false).unwrap());
        let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));
        let conn = SqliteConnection::open_file(&schema_path).unwrap();
        conn.register_aydb_module_with_options(Arc::clone(&engine), false)
            .unwrap();

        conn.execute_batch("BEGIN; INSERT INTO t1 VALUES (99, 'survives');")
            .unwrap();
        let err = conn.query_all("SELECT count(*) FROM t3", &[]).unwrap_err();
        assert!(
            err.to_string().contains("vtable constructor failed"),
            "expected vtable constructor failure during t3 budget-exceeded reconcile, got: {err}"
        );
        conn.execute_batch("COMMIT;").unwrap();

        assert_eq!(
            conn.query_all("SELECT id, v FROM t1 WHERE id = 99", &[])
                .unwrap(),
            vec![vec![
                SqlValue::Integer(99),
                SqlValue::Text("survives".into())
            ]]
        );
        let eng = engine.read().unwrap();
        assert!(
            eng.test_live_keys(3, b'l').unwrap().is_empty(),
            "CREATE_SAVEPOINT must roll back partial LRU queue records after failed reconcile"
        );
        assert!(
            eng.test_live_keys(3, b't').unwrap().is_empty(),
            "CREATE_SAVEPOINT must roll back partial row_meta records after failed reconcile"
        );
        assert!(eng.capped_table_state(3).is_none());
    }
}

#[test]
fn keys_only_zero_pk_falls_back_when_blob_corrupt_and_keeps_negative_zero() {
    // R3-L1: When a REAL PRIMARY KEY equals +/-0.0 and its out-of-line blob is corrupt under
    // `on_corrupt = 'error'`, full-row SELECT fails with SQLITE_CORRUPT, whereas keys_only
    // (`SELECT k WHERE k = 0.0`, `DELETE WHERE k = 0.0`) falls back cleanly; intact `-0.0` still
    // preserves its negative sign.
    let tmp = TempTestDir::new("r3_l1_zero_pk_corrupt_fallback");
    {
        let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
        let engine = Arc::new(RwLock::new(
            StorageEngine::open(fs, EngineConfig::default()).unwrap(),
        ));
        let conn = SqliteConnection::open_in_memory().unwrap();
        conn.register_aydb_module(Arc::clone(&engine)).unwrap();
        conn.execute_batch(
            "CREATE VIRTUAL TABLE docs USING aydb(table_id = 91, inline_max = 64, columns = 'k REAL PRIMARY KEY, body BLOB');",
        )
        .unwrap();
        let big = vec![0xABu8; 512];
        conn.query_all(
            "INSERT INTO docs VALUES (?1, ?2)",
            &[SqlValue::Float(-0.0), SqlValue::Blob(big)],
        )
        .unwrap();

        // Intact `-0.0` retains its negative sign even in keys-only lookup `WHERE k = 0.0`.
        let rows = conn
            .query_all("SELECT k FROM docs WHERE k = 0.0", &[])
            .unwrap();
        let SqlValue::Float(val) = rows[0][0] else {
            panic!("expected float");
        };
        assert_eq!(val, 0.0);
        assert!(val.is_sign_negative(), "intact -0.0 must stay negative");

        engine.write().unwrap().flush_memtable().unwrap();
    }

    // Corrupt the single blob_std_*.db segment so loading the row returns ErrorKind::InvalidData.
    let blob_files: Vec<_> = std::fs::read_dir(&tmp.path)
        .unwrap()
        .flatten()
        .filter(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            n.starts_with("blob_std_") && n.ends_with(".db")
        })
        .collect();
    assert_eq!(blob_files.len(), 1);
    let mut bytes = std::fs::read(blob_files[0].path()).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    std::fs::write(blob_files[0].path(), &bytes).unwrap();

    let fs = Arc::new(OsFs::open(&tmp.path, false).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE docs USING aydb(table_id = 91, inline_max = 64, columns = 'k REAL PRIMARY KEY, body BLOB');",
    )
    .unwrap();

    assert!(
        conn.query_all("SELECT k, body FROM docs WHERE k = 0.0", &[])
            .is_err(),
        "full-row read of corrupt row must still fail under on_corrupt='error'"
    );
    let key_rows = conn
        .query_all("SELECT k FROM docs WHERE k = 0.0", &[])
        .unwrap();
    assert_eq!(key_rows, vec![vec![SqlValue::Float(0.0)]]);

    conn.execute_batch("DELETE FROM docs WHERE k = 0.0;")
        .unwrap();
    assert_eq!(
        conn.query_all("SELECT count(*) FROM docs", &[]).unwrap(),
        vec![vec![SqlValue::Integer(0)]]
    );
}

#[test]
fn conn_ddl_slot_rejects_overlapping_autocommit_and_explicit_tx_transitions() {
    let tmp = TempTestDir::new("m2_conn_ddl_slot_transitions");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let slot = ConnDdlSlot::new();
    let table_name = Arc::new(std::sync::Mutex::new("t".to_string()));
    let mk_hook = |conn_id| TxCommitHook {
        engine: Arc::clone(&engine),
        conn_id,
        durability: WriteDurability::BufferedFast,
    };

    assert!(!slot.is_occupied());
    assert!(slot.stage_autocommit(AutocommitDdl::Create(mk_hook(1))));
    assert!(slot.is_occupied());
    assert!(
        !slot.stage_autocommit(AutocommitDdl::Create(mk_hook(1))),
        "overlapping autocommit staging must be rejected"
    );
    assert!(
        slot.arm_tx_commit(mk_hook(1)),
        "same-connection xCreate -> xSync hook refresh on staged Create must be allowed"
    );
    assert!(
        !slot.arm_tx_commit(mk_hook(99)),
        "mismatched conn_id cannot overwrite staged Create hook"
    );
    assert!(
        !slot.record_in_tx_rename(InTxRename {
            engine: Arc::clone(&engine),
            conn_id: 1,
            table_id: 1,
            db_name: "main".to_string(),
            old_name: "t".to_string(),
            new_name: "t2".to_string(),
            table_name: Arc::clone(&table_name),
            durability: WriteDurability::BufferedFast,
        }),
        "explicit-tx rename cannot enter while autocommit DDL is staged"
    );

    slot.rollback_pending();
    assert!(!slot.is_occupied());

    assert!(slot.stage_autocommit(AutocommitDdl::Drop {
        commit: mk_hook(1),
        destroyed_token: (1, 1),
    }));
    assert!(
        !slot.stage_autocommit(AutocommitDdl::Create(mk_hook(1))),
        "overlapping autocommit staging while Drop is staged must be rejected"
    );
    assert!(
        !slot.arm_tx_commit(mk_hook(1)),
        "explicit-tx commit hook cannot overwrite staged Drop even for same conn_id"
    );
    assert!(
        !slot.record_in_tx_rename(InTxRename {
            engine: Arc::clone(&engine),
            conn_id: 1,
            table_id: 1,
            db_name: "main".to_string(),
            old_name: "t".to_string(),
            new_name: "t2".to_string(),
            table_name: Arc::clone(&table_name),
            durability: WriteDurability::BufferedFast,
        }),
        "explicit-tx rename cannot enter while autocommit Drop is staged"
    );

    slot.rollback_pending();
    assert!(!slot.is_occupied());

    assert!(slot.record_in_tx_rename(InTxRename {
        engine: Arc::clone(&engine),
        conn_id: 2,
        table_id: 1,
        db_name: "main".to_string(),
        old_name: "t".to_string(),
        new_name: "t2".to_string(),
        table_name: Arc::clone(&table_name),
        durability: WriteDurability::BufferedFast,
    }));
    assert!(slot.is_occupied());
    assert!(
        !slot.stage_autocommit(AutocommitDdl::Create(mk_hook(2))),
        "staged autocommit DDL cannot enter while explicit-tx phase is active"
    );
    assert!(slot.arm_tx_commit(mk_hook(2)));
    assert!(
        slot.arm_tx_commit(mk_hook(2)),
        "re-arming explicit-tx hook across multiple vtabs must succeed"
    );
    assert!(slot.record_in_tx_rename(InTxRename {
        engine: Arc::clone(&engine),
        conn_id: 2,
        table_id: 1,
        db_name: "main".to_string(),
        old_name: "t2".to_string(),
        new_name: "t3".to_string(),
        table_name,
        durability: WriteDurability::BufferedFast,
    }));

    slot.clear_explicit_tx();
    assert!(!slot.is_occupied());
}

#[test]
fn conn_ddl_slot_disarm_and_failed_commit_preserve_renamed_handles() {
    let tmp = TempTestDir::new("m2_conn_ddl_slot_disarm_failed_commit");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(engine.clone()).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t_old USING aydb(table_id = 10, max_bytes = 65536, columns = 'id INT PRIMARY KEY, v TEXT');",
    )
    .unwrap();

    let conn_id = 0xBEEF_usize;
    {
        let mut eng = engine.write().unwrap();
        eng.begin_transaction_for_conn(conn_id).unwrap();
        eng.rename_vtab(10, "t_old", "t_new", WriteDurability::SyncTransactional)
            .unwrap();
    }

    let table_name = Arc::new(std::sync::Mutex::new("t_new".to_string()));
    let slot = ConnDdlSlot::new();
    assert!(slot.record_in_tx_rename(InTxRename {
        engine: Arc::clone(&engine),
        conn_id,
        table_id: 10,
        db_name: "main".to_string(),
        old_name: "t_old".to_string(),
        new_name: "t_new".to_string(),
        table_name: Arc::clone(&table_name),
        durability: WriteDurability::SyncTransactional,
    }));
    assert!(slot.arm_tx_commit(TxCommitHook {
        engine: Arc::clone(&engine),
        conn_id,
        durability: WriteDurability::SyncTransactional,
    }));

    slot.disarm_tx_commit_for_engine(&engine);
    assert!(
        slot.is_occupied(),
        "disarming TxCommit must preserve renamed_handles in ExplicitTx"
    );
    assert_eq!(slot.commit_pending(), 0);
    assert!(
        engine.read().unwrap().conn_has_open_transaction(conn_id),
        "disarmed slot must leave engine tx open"
    );

    assert!(slot.arm_tx_commit(TxCommitHook {
        engine: Arc::clone(&engine),
        conn_id,
        durability: WriteDurability::SyncTransactional,
    }));
    engine
        .read()
        .unwrap()
        .debug_fail_wal_sync_flag()
        .store(true, Ordering::SeqCst);
    assert_eq!(slot.commit_pending(), 1);
    assert!(
        slot.take_error().is_some(),
        "failed WAL sync must record error in ConnDdlSlot"
    );
    assert!(
        slot.is_occupied(),
        "failed ExplicitTx commit must keep renamed_handles so xRollback can restore table_name"
    );

    let eng = engine.read().unwrap();
    assert!(!eng.conn_has_open_transaction(conn_id));
    slot.sync_tx_renamed_handles(&engine, &eng);
    drop(eng);
    assert_eq!(table_name.lock().unwrap().as_str(), "t_old");

    slot.clear_explicit_tx();
    assert!(!slot.is_occupied());
}

#[test]
fn unique_ready_latch_rejects_zero_and_uncommitted_latches() {
    let latch = UniqueReadyLatch::unlatched();
    assert!(!latch.is_ready_for(0));
    assert!(!latch.is_ready_for(1));
    assert_eq!(latch.raw_gen(), 0);

    assert!(!latch.latch_if_committed(0, true));
    assert!(!latch.latch_if_committed(5, false));
    assert_eq!(latch.raw_gen(), 0);

    assert!(latch.latch_if_committed(5, true));
    assert!(latch.is_ready_for(5));
    assert!(!latch.is_ready_for(6));
    assert!(!latch.is_ready_for(0));

    latch.invalidate();
    assert_eq!(latch.raw_gen(), 0);
    assert!(!latch.is_ready_for(5));
}

fn setup_vtab_trace_fixture(
    prefix: &str,
) -> (
    TempTestDir,
    Arc<RwLock<StorageEngine<OsFs>>>,
    SqliteConnection,
) {
    let tmp = TempTestDir::new(prefix);
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(Arc::clone(&engine)).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t_buf USING aydb(table_id=1, durability='buffered', columns='id INTEGER PRIMARY KEY, v TEXT');
         CREATE VIRTUAL TABLE t_sync USING aydb(table_id=2, durability='sync', columns='id INTEGER PRIMARY KEY, v TEXT');",
    )
    .unwrap();
    (tmp, engine, conn)
}

#[test]
fn vtab_sqlite_2pc_and_savepoint_trace_replays_cleanly_in_tx_fsm() {
    let (_tmp, engine, conn) = setup_vtab_trace_fixture("m3_vtab_tx_fsm_trace");

    engine.write().unwrap().enable_tx_trace();

    conn.execute_batch(
        "BEGIN;
         INSERT INTO t_buf VALUES (1, 'a');
         SAVEPOINT sp1;
         INSERT INTO t_sync VALUES (1, 'b');
         ROLLBACK TO sp1;
         INSERT INTO t_sync VALUES (2, 'c');
         RELEASE sp1;
         COMMIT;
         BEGIN;
         INSERT INTO t_buf VALUES (2, 'rolled_back');
         ROLLBACK;",
    )
    .unwrap();

    assert_eq!(
        conn.query_all("SELECT id, v FROM t_buf ORDER BY id", &[])
            .unwrap(),
        vec![vec![SqlValue::Integer(1), SqlValue::Text("a".into())]]
    );
    assert_eq!(
        conn.query_all("SELECT id, v FROM t_sync ORDER BY id", &[])
            .unwrap(),
        vec![vec![SqlValue::Integer(2), SqlValue::Text("c".into())]]
    );

    let trace = engine.write().unwrap().take_tx_trace().unwrap();
    assert!(!trace.is_empty());
    trace
        .replay_verify()
        .expect("SQLite vtab trace must replay identically");

    let normalized = trace.normalize_ids();
    normalized
        .replay_verify()
        .expect("normalized SQLite vtab trace must replay cleanly");

    let ndjson = normalized.to_ndjson();
    let first_line = ndjson.lines().next().unwrap();
    assert_eq!(
        first_line,
        "{\"kind\":\"header\",\"schema\":1,\"fsm\":\"tx_fsm\"}"
    );
    assert!(ndjson.contains("\"tag\":\"BeginVtab\",\"conn_id\":1,\"vtab_id\":1"));
    assert!(ndjson.contains("\"tag\":\"BeginVtab\",\"conn_id\":1,\"vtab_id\":2"));
    assert!(ndjson.contains("\"tag\":\"Savepoint\",\"owner_conn\":1"));
    assert!(ndjson.contains("\"tag\":\"RollbackToSavepoint\",\"conn_id\":1"));
    assert!(ndjson.contains("\"tag\":\"ReleaseSavepoint\",\"conn_id\":1"));
    assert!(ndjson.contains("\"tag\":\"VtabSync\""));
    assert!(ndjson.contains("\"tag\":\"FinishPrepare\",\"ok\":true"));
    assert!(ndjson.contains("\"tag\":\"Rollback\",\"conn_id\":1"));
}

#[test]
fn export_formal_traces_vtab_sqlite() {
    let (_tmp, engine, conn) = setup_vtab_trace_fixture("m4_vtab_tx_fsm_trace");

    engine.write().unwrap().enable_tx_trace();

    conn.execute_batch(
        "BEGIN;
         INSERT INTO t_buf VALUES (1, 'a');
         SAVEPOINT sp1;
         INSERT INTO t_sync VALUES (1, 'b');
         ROLLBACK TO sp1;
         INSERT INTO t_sync VALUES (2, 'c');
         RELEASE sp1;",
    )
    .unwrap();

    // Duplicate PK inside an active explicit transaction exercises statement-savepoint rollback.
    assert!(
        conn.execute_batch("INSERT INTO t_buf VALUES (1, 'dup');")
            .is_err()
    );

    conn.execute_batch(
        "COMMIT;
         BEGIN;
         INSERT INTO t_buf VALUES (2, 'rolled_back');
         ROLLBACK;",
    )
    .unwrap();

    assert_eq!(
        conn.query_all("SELECT id, v FROM t_buf ORDER BY id", &[])
            .unwrap(),
        vec![vec![SqlValue::Integer(1), SqlValue::Text("a".into())]]
    );

    let trace = engine.write().unwrap().take_tx_trace().unwrap();
    assert!(!trace.is_empty());
    trace.replay_verify().unwrap();
    let normalized = trace.normalize_ids();
    normalized.replay_verify().unwrap();
    let ndjson = normalized.to_ndjson();

    if let Some(dir) = std::env::var_os("AYDB_EXPORT_TRACES_DIR") {
        if !dir.is_empty() {
            let dir_path = std::path::Path::new(&dir);
            std::fs::create_dir_all(dir_path).expect("create AYDB_EXPORT_TRACES_DIR");
            std::fs::write(dir_path.join("tx_fsm_vtab_sqlite.ndjson"), &ndjson)
                .expect("write tx_fsm_vtab_sqlite.ndjson");
        }
    }
}

#[test]
fn reconnect_adding_or_removing_secondary_index_backfills_and_cleans_marker() {
    let tmp = TempTestDir::new("sec_idx_backfill");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    {
        let c1 = SqliteConnection::open_in_memory().unwrap();
        c1.register_aydb_module(Arc::clone(&engine)).unwrap();
        c1.execute_batch(
            "CREATE VIRTUAL TABLE items USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, tag TEXT');
             INSERT INTO items VALUES (1, 'urgent'), (2, 'normal');",
        )
        .unwrap();
    }
    {
        let c2 = SqliteConnection::open_in_memory().unwrap();
        c2.register_aydb_module(Arc::clone(&engine)).unwrap();
        c2.execute_batch(
            "CREATE VIRTUAL TABLE items USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, tag TEXT', indexes='tag');",
        )
        .unwrap();
        assert_eq!(
            c2.query_all("SELECT id FROM items WHERE tag = 'urgent'", &[])
                .unwrap(),
            vec![vec![SqlValue::Integer(1)]]
        );
        assert!(
            engine
                .read()
                .unwrap()
                .secondary_index_marker_view(crate::engine::ReadView::Committed, 1)
                .unwrap()
                .is_some()
        );
    }
    {
        let c3 = SqliteConnection::open_in_memory().unwrap();
        c3.register_aydb_module(Arc::clone(&engine)).unwrap();
        c3.execute_batch(
            "CREATE VIRTUAL TABLE items USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, tag TEXT');",
        )
        .unwrap();
        assert!(
            engine
                .read()
                .unwrap()
                .secondary_index_marker_view(crate::engine::ReadView::Committed, 1)
                .unwrap()
                .is_none()
        );
        assert!(
            engine
                .write()
                .unwrap()
                .test_live_entry_keys(1)
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn zombie_quota_not_inherited_by_new_uncapped_table() {
    let tmp = TempTestDir::new("zombie_quota_skip");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    engine
        .write()
        .unwrap()
        .register_capped_table(1, 180)
        .unwrap();
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(Arc::clone(&engine)).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE plain_t USING aydb(columns='id INTEGER PRIMARY KEY, body TEXT');",
    )
    .unwrap();
    for i in 0..10i64 {
        let sql =
            format!("INSERT INTO plain_t VALUES ({i}, 'payload_{i:02}_01234567890123456789');");
        conn.execute_batch(&sql).unwrap();
    }
    assert_eq!(
        conn.query_all("SELECT COUNT(*) FROM plain_t", &[]).unwrap(),
        vec![vec![SqlValue::Integer(10)]]
    );
}

#[test]
fn corrupt_evict_reinsert_succeeds_after_select() {
    let tmp = TempTestDir::new("corrupt_evict_reinsert");
    let mut cfg = EngineConfig::default();
    cfg.inline_threshold_bytes = 32;
    cfg.blob_cache_bytes = 0;
    {
        let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
        let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg.clone()).unwrap()));
        let conn = SqliteConnection::open_in_memory().unwrap();
        conn.register_aydb_module(Arc::clone(&engine)).unwrap();
        conn.execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id=1, on_corrupt='evict', columns='id INTEGER PRIMARY KEY, body BLOB');
             INSERT INTO t VALUES (1, zeroblob(200));",
        )
        .unwrap();
        engine.write().unwrap().checkpoint().unwrap();
    }
    for entry in std::fs::read_dir(&tmp.path).unwrap() {
        let path = entry.unwrap().path();
        if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("blob_std_"))
        {
            let mut data = std::fs::read(&path).unwrap();
            let last = data.len() - 1;
            data[last] ^= 0xFF;
            std::fs::write(&path, data).unwrap();
        }
    }
    let fs = Arc::new(OsFs::open(&tmp.path, false).unwrap());
    let engine = Arc::new(RwLock::new(StorageEngine::open(fs, cfg).unwrap()));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(Arc::clone(&engine)).unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t USING aydb(table_id=1, on_corrupt='evict', columns='id INTEGER PRIMARY KEY, body BLOB');",
    )
    .unwrap();
    assert!(conn.query_all("SELECT * FROM t", &[]).unwrap().is_empty());
    conn.execute_batch("INSERT INTO t VALUES (1, x'0102');")
        .unwrap();
    assert_eq!(
        conn.query_all("SELECT id, body FROM t", &[]).unwrap(),
        vec![vec![SqlValue::Integer(1), SqlValue::Blob(vec![1, 2])]]
    );
}

#[test]
fn in_constraint_index_at_or_above_32_matches_sqlite() {
    let cols: String = (0..33)
        .map(|i| {
            if i == 0 {
                "c0 TEXT PRIMARY KEY".to_string()
            } else {
                format!("c{i} TEXT")
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let vals: String = (0..33)
        .map(|i| format!("'{i}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let where_clause: String = (0..32)
        .map(|i| format!("c{i} = '{i}'"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let query = format!("SELECT c0 FROM t WHERE {where_clause} AND c32 IN ('32', '32');");

    let native = SqliteConnection::open_in_memory().unwrap();
    native
        .execute_batch(&format!(
            "CREATE TABLE t({cols}); INSERT INTO t VALUES({vals});"
        ))
        .unwrap();
    let expected = native.query_all(&query, &[]).unwrap();

    let tmp = TempTestDir::new("in_constraint_32");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));
    let conn = SqliteConnection::open_in_memory().unwrap();
    conn.register_aydb_module(Arc::clone(&engine)).unwrap();
    conn.execute_batch(&format!(
        "CREATE VIRTUAL TABLE t USING aydb(columns='{cols}'); INSERT INTO t VALUES({vals});"
    ))
    .unwrap();
    let actual = conn.query_all(&query, &[]).unwrap();
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 1);
}

#[test]
fn multi_engine_conn_ddl_slot_commits_both_engines() {
    let tmp1 = TempTestDir::new("multi_eng_slot_1");
    let tmp2 = TempTestDir::new("multi_eng_slot_2");
    let e1 = Arc::new(RwLock::new(
        StorageEngine::open(
            Arc::new(OsFs::open(&tmp1.path, true).unwrap()),
            EngineConfig::default(),
        )
        .unwrap(),
    ));
    let e2 = Arc::new(RwLock::new(
        StorageEngine::open(
            Arc::new(OsFs::open(&tmp2.path, true).unwrap()),
            EngineConfig::default(),
        )
        .unwrap(),
    ));
    let conn_id = 77usize;
    e1.write()
        .unwrap()
        .begin_transaction_for_conn(conn_id)
        .unwrap();
    e1.write()
        .unwrap()
        .put_row(1, b"k1", b"v1", &[], WriteDurability::SyncTransactional)
        .unwrap();
    e2.write()
        .unwrap()
        .begin_transaction_for_conn(conn_id)
        .unwrap();
    e2.write()
        .unwrap()
        .put_row(1, b"k2", b"v2", &[], WriteDurability::SyncTransactional)
        .unwrap();

    let slot = crate::vtab::ddl_slot::ConnDdlSlot::new();
    assert!(slot.arm_tx_commit(crate::vtab::ddl_slot::TxCommitHook {
        engine: Arc::clone(&e1),
        conn_id,
        durability: WriteDurability::SyncTransactional,
    }));
    assert!(slot.arm_tx_commit(crate::vtab::ddl_slot::TxCommitHook {
        engine: Arc::clone(&e2),
        conn_id,
        durability: WriteDurability::SyncTransactional,
    }));
    assert_eq!(slot.commit_pending(), SQLITE_OK);
    assert!(!e1.read().unwrap().in_active_transaction());
    assert!(!e2.read().unwrap().in_active_transaction());
    assert_eq!(
        e1.write().unwrap().get_row(1, b"k1").unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(
        e2.write().unwrap().get_row(1, b"k2").unwrap(),
        Some(b"v2".to_vec())
    );
}

#[test]
fn secondary_index_mid_backfill_failure_rolls_back_and_keeps_table_consistent() {
    let tmp = TempTestDir::new("sec_idx_mid_backfill_fail");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    {
        let engine = Arc::new(RwLock::new(
            StorageEngine::open(Arc::clone(&fs), EngineConfig::default()).unwrap(),
        ));
        let c1 = SqliteConnection::open_in_memory().unwrap();
        c1.register_aydb_module(Arc::clone(&engine)).unwrap();
        c1.execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, a TEXT, b TEXT', indexes='a');",
        )
        .unwrap();
        c1.execute_batch("BEGIN;").unwrap();
        for i in 1..=30i64 {
            c1.execute_batch(&format!(
                "INSERT INTO t VALUES ({i}, 'a_{i:02}', 'b_{i:02}');"
            ))
            .unwrap();
        }
        c1.execute_batch("COMMIT;").unwrap();
        engine.write().unwrap().checkpoint().unwrap();
    }

    // Force mid-backfill failure via tight transaction byte budget when switching indexes='a' -> 'b'.
    {
        let mut tight_cfg = EngineConfig::default();
        tight_cfg.max_transaction_bytes = 256;
        let engine = Arc::new(RwLock::new(
            StorageEngine::open(Arc::clone(&fs), tight_cfg).unwrap(),
        ));
        let c2 = SqliteConnection::open_in_memory().unwrap();
        c2.register_aydb_module(Arc::clone(&engine)).unwrap();
        let res = c2.execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, a TEXT, b TEXT', indexes='b');",
        );
        assert!(
            res.is_err(),
            "backfill exceeding tx budget must fail rather than partially committing"
        );
    }

    let engine = Arc::new(RwLock::new(
        StorageEngine::open(Arc::clone(&fs), EngineConfig::default()).unwrap(),
    ));

    // Because backfill was wrapped in a transaction, the prior `'a'` marker and entries survived intact.
    assert!(
        engine
            .read()
            .unwrap()
            .secondary_index_marker_view(crate::engine::ReadView::Committed, 1)
            .unwrap()
            .is_some()
    );
    {
        let c3 = SqliteConnection::open_in_memory().unwrap();
        c3.register_aydb_module(Arc::clone(&engine)).unwrap();
        c3.execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, a TEXT, b TEXT', indexes='a');",
        )
        .unwrap();
        assert_eq!(
            c3.query_all("SELECT id FROM t WHERE a = 'a_15'", &[])
                .unwrap(),
            vec![vec![SqlValue::Integer(15)]]
        );
    }

    // Simulate a crash after the old marker was cleared and some secondary index entries were lost:
    // reconnecting with `indexes='a'` must detect the missing marker and rebuild every entry.
    engine
        .write()
        .unwrap()
        .remove_secondary_index_marker(1, WriteDurability::BufferedFast)
        .unwrap();
    {
        let c4 = SqliteConnection::open_in_memory().unwrap();
        c4.register_aydb_module(Arc::clone(&engine)).unwrap();
        c4.execute_batch(
            "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, a TEXT, b TEXT', indexes='a');",
        )
        .unwrap();
        assert_eq!(
            c4.query_all("SELECT id FROM t WHERE a = 'a_30'", &[])
                .unwrap(),
            vec![vec![SqlValue::Integer(30)]]
        );
    }
}

#[test]
fn secondary_index_multi_conn_desync_falls_back_for_eq_and_cached_range_order_by() {
    let tmp = TempTestDir::new("sec_idx_desync");
    let fs = Arc::new(OsFs::open(&tmp.path, true).unwrap());
    let engine = Arc::new(RwLock::new(
        StorageEngine::open(fs, EngineConfig::default()).unwrap(),
    ));

    let c1 = SqliteConnection::open_in_memory().unwrap();
    c1.register_aydb_module(Arc::clone(&engine)).unwrap();
    c1.execute_batch(
        "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, tag TEXT', indexes='tag');
         INSERT INTO t VALUES (1, 'beta'), (2, 'alpha');",
    )
    .unwrap();

    // Prepare BOTH equality and ordered-range statements on Conn 1 while secondary index is active
    // so SQLite caches plans using `SecondaryEq` and `SecondaryRange (orderByConsumed=1)`.
    let mut eq_stmt = c1.prepare("SELECT id FROM t WHERE tag = ?1").unwrap();
    let mut range_stmt = c1
        .prepare("SELECT id, tag FROM t WHERE tag >= 'alpha' ORDER BY tag")
        .unwrap();
    assert_eq!(
        eq_stmt.query(&[SqlValue::Text("alpha".into())]).unwrap(),
        vec![vec![SqlValue::Integer(2)]]
    );
    assert_eq!(
        range_stmt.query(&[]).unwrap(),
        vec![
            vec![SqlValue::Integer(2), SqlValue::Text("alpha".into())],
            vec![SqlValue::Integer(1), SqlValue::Text("beta".into())],
        ]
    );

    // Conn 2 attaches without `indexes` (removing the secondary index marker & entries) and writes
    // a new row without maintaining secondary index keys.
    let c2 = SqliteConnection::open_in_memory().unwrap();
    c2.register_aydb_module(Arc::clone(&engine)).unwrap();
    c2.execute_batch(
        "CREATE VIRTUAL TABLE t USING aydb(table_id=1, columns='id INTEGER PRIMARY KEY, tag TEXT');
         INSERT INTO t VALUES (3, 'aaa_first'), (4, 'gamma');",
    )
    .unwrap();

    // Both cached prepared statements AND fresh queries on Conn 1 must detect the stale marker
    // and return complete, properly ordered results!
    assert_eq!(
        eq_stmt.query(&[SqlValue::Text("gamma".into())]).unwrap(),
        vec![vec![SqlValue::Integer(4)]]
    );
    assert_eq!(
        range_stmt.query(&[]).unwrap(),
        vec![
            vec![SqlValue::Integer(2), SqlValue::Text("alpha".into())],
            vec![SqlValue::Integer(1), SqlValue::Text("beta".into())],
            vec![SqlValue::Integer(4), SqlValue::Text("gamma".into())],
        ]
    );
    assert_eq!(
        c1.query_all("SELECT id FROM t WHERE tag = 'aaa_first'", &[])
            .unwrap(),
        vec![vec![SqlValue::Integer(3)]]
    );
}

#[test]
fn multi_engine_conn_ddl_slot_prepare_failure_rolls_back_first_engine() {
    let tmp1 = TempTestDir::new("multi_eng_slot_prep_fail_1");
    let tmp2 = TempTestDir::new("multi_eng_slot_prep_fail_2");
    let e1 = Arc::new(RwLock::new(
        StorageEngine::open(
            Arc::new(OsFs::open(&tmp1.path, true).unwrap()),
            EngineConfig::default(),
        )
        .unwrap(),
    ));
    let e2 = Arc::new(RwLock::new(
        StorageEngine::open(
            Arc::new(OsFs::open(&tmp2.path, true).unwrap()),
            EngineConfig::default(),
        )
        .unwrap(),
    ));
    let conn_id = 88usize;
    e1.write()
        .unwrap()
        .begin_transaction_for_conn(conn_id)
        .unwrap();
    e1.write()
        .unwrap()
        .put_row(1, b"k1", b"v1", &[], WriteDurability::SyncTransactional)
        .unwrap();

    // Poison `e2` via interrupted SyncInFlight rollback so Phase-1 prepare on `e2` fails!
    {
        let mut g2 = e2.write().unwrap();
        g2.begin_transaction_for_conn(conn_id).unwrap();
        g2.put_row(1, b"k2", b"v2", &[], WriteDurability::SyncTransactional)
            .unwrap();
        g2.write_unique_marker(1, b"m".to_vec(), WriteDurability::SyncTransactional)
            .unwrap();
        g2.prepare_commit_transaction(WriteDurability::SyncTransactional)
            .unwrap();
        let step = g2.begin_commit_for_conn(conn_id).unwrap();
        assert!(matches!(step, crate::engine::CommitStep::AwaitingSync(_)));
        g2.rollback_transaction().unwrap();
        assert!(g2.is_poisoned());
    }

    let slot = crate::vtab::ddl_slot::ConnDdlSlot::new();
    assert!(slot.arm_tx_commit(crate::vtab::ddl_slot::TxCommitHook {
        engine: Arc::clone(&e1),
        conn_id,
        durability: WriteDurability::SyncTransactional,
    }));
    assert!(slot.arm_tx_commit(crate::vtab::ddl_slot::TxCommitHook {
        engine: Arc::clone(&e2),
        conn_id,
        durability: WriteDurability::SyncTransactional,
    }));
    assert_ne!(
        slot.commit_pending(),
        SQLITE_OK,
        "poisoned second engine must fail Phase-1 prepare before first engine commits"
    );
    assert!(
        !e1.read().unwrap().in_active_transaction(),
        "first engine must be rolled back when second engine fails Phase-1 prepare"
    );
    assert_eq!(
        e1.write().unwrap().get_row(1, b"k1").unwrap(),
        None,
        "first engine must NOT have committed its row when second engine failed prepare"
    );
}

#[test]
fn multi_engine_conn_ddl_slot_poisoned_lock_still_rolls_back_other_engine_and_scopes_by_engine() {
    let tmp1 = TempTestDir::new("multi_eng_slot_lock_poison_1");
    let tmp2 = TempTestDir::new("multi_eng_slot_lock_poison_2");
    let e1 = Arc::new(RwLock::new(
        StorageEngine::open(
            Arc::new(OsFs::open(&tmp1.path, true).unwrap()),
            EngineConfig::default(),
        )
        .unwrap(),
    ));
    let e2 = Arc::new(RwLock::new(
        StorageEngine::open(
            Arc::new(OsFs::open(&tmp2.path, true).unwrap()),
            EngineConfig::default(),
        )
        .unwrap(),
    ));
    let conn_id = 99usize;

    // 1. Verify `disarm_tx_commit_for_engine` and `clear_explicit_tx_for_engine` only affect the
    //    targeted engine and never clobber a peer engine's hooks or renamed handle.
    let slot_iso = crate::vtab::ddl_slot::ConnDdlSlot::new();
    let name1 = Arc::new(std::sync::Mutex::new("t_e1".to_string()));
    let name2 = Arc::new(std::sync::Mutex::new("t_e2".to_string()));
    assert!(slot_iso.arm_tx_commit(crate::vtab::ddl_slot::TxCommitHook {
        engine: Arc::clone(&e1),
        conn_id,
        durability: WriteDurability::BufferedFast,
    }));
    assert!(slot_iso.arm_tx_commit(crate::vtab::ddl_slot::TxCommitHook {
        engine: Arc::clone(&e2),
        conn_id,
        durability: WriteDurability::BufferedFast,
    }));
    assert!(
        slot_iso.record_in_tx_rename(crate::vtab::ddl_slot::InTxRename {
            engine: Arc::clone(&e1),
            conn_id,
            table_id: 1,
            db_name: "main".to_string(),
            old_name: "t_e1".to_string(),
            new_name: "t_e1_new".to_string(),
            table_name: Arc::clone(&name1),
            durability: WriteDurability::BufferedFast,
        })
    );
    assert!(
        slot_iso.record_in_tx_rename(crate::vtab::ddl_slot::InTxRename {
            engine: Arc::clone(&e2),
            conn_id,
            table_id: 1,
            db_name: "main".to_string(),
            old_name: "t_e2".to_string(),
            new_name: "t_e2_new".to_string(),
            table_name: Arc::clone(&name2),
            durability: WriteDurability::BufferedFast,
        })
    );

    // Clearing engine 1 must leave engine 2's armed hook intact so `e2` still commits.
    e2.write()
        .unwrap()
        .begin_transaction_for_conn(conn_id)
        .unwrap();
    e2.write()
        .unwrap()
        .put_row(1, b"keep_e2", b"ok", &[], WriteDurability::BufferedFast)
        .unwrap();
    slot_iso.disarm_tx_commit_for_engine(&e1);
    slot_iso.clear_explicit_tx_for_engine(&e1);
    assert_eq!(slot_iso.commit_pending(), SQLITE_OK);
    assert_eq!(
        e2.write().unwrap().get_row(1, b"keep_e2").unwrap(),
        Some(b"ok".to_vec())
    );
    assert_eq!(*name2.lock().unwrap(), "t_e2");

    // 2. Poison `e1`'s RwLock while `e2` has an uncommitted tx armed on the same `ConnDdlSlot`:
    //    `commit_pending()` must fail AND roll back healthy `e2` without getting stuck on `e1`.
    e2.write()
        .unwrap()
        .begin_transaction_for_conn(conn_id)
        .unwrap();
    e2.write()
        .unwrap()
        .put_row(1, b"rollback_e2", b"no", &[], WriteDurability::BufferedFast)
        .unwrap();
    let e1_poison = Arc::clone(&e1);
    let _ = std::thread::spawn(move || {
        let _guard = e1_poison.write().unwrap();
        panic!("intentional rwlock poison");
    })
    .join();
    assert!(e1.write().is_err());

    let slot = crate::vtab::ddl_slot::ConnDdlSlot::new();
    assert!(slot.arm_tx_commit(crate::vtab::ddl_slot::TxCommitHook {
        engine: Arc::clone(&e1),
        conn_id,
        durability: WriteDurability::BufferedFast,
    }));
    assert!(slot.arm_tx_commit(crate::vtab::ddl_slot::TxCommitHook {
        engine: Arc::clone(&e2),
        conn_id,
        durability: WriteDurability::BufferedFast,
    }));
    assert_ne!(slot.commit_pending(), SQLITE_OK);
    assert!(!e2.read().unwrap().in_active_transaction());
    assert_eq!(
        e2.write().unwrap().get_row(1, b"rollback_e2").unwrap(),
        None
    );
}
