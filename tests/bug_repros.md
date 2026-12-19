# aydb の不具合調査記録

初回調査は f1984f9、Windows、SQLite 3.53.4 で実施。同一接続の通常テーブルと aydb 仮想テーブルを比較した。容量制限だけはネイティブ API の登録順を比較した。

```sh
cargo test --test bug_repros
cargo test --test bug_repros returning_auto_key -- --ignored
```

[回帰テスト](bug_repros.rs) は11件を通常実行する。1は既存行を変更せずエラーにする仕様で検証し、2〜5は修正後の結果を検証する。6は SQLite の返却値の制約を再現するために残している。以下は初回調査の観測結果。

## 1. 主キーと rowid の同時指定で別の行を置換する

対象は `k INTEGER PRIMARY KEY, v TEXT`。キー 10 に first、20 に second がある状態で次を実行する。

```sql
INSERT OR REPLACE INTO t(k,rowid,v) VALUES(20,10,'new');
```

通常テーブルでは 10 が new になり、20 は second のまま。aydb では 10 が first のままで、20 が new になる。どちらも成功を返す。単純な INSERT と UPDATE でも右側の rowid 指定が反映されない。両方の別名を指定した場合に限って確認した。

テストは `alias_replace_victim`、`alias_insert`、`alias_update`。[dml.rs](../src/vtab/dml.rs#L526) の明示キー優先規則と、SQLite の xUpdate で元の代入順を識別できるかを確認したい。

## 2. 数値列の IN サブクエリで更新・削除対象が抜ける

右辺は NUMERIC 列に 1 と '1' を入れた表。左辺の '01' と '1' は通常テーブルではどちらも一致する。

* `in_numeric_pk_update` では TEXT 主キーの '01' が更新されない。
* `in_numeric_blob_pk_delete` では BLOB 主キーに文字列として保存した2行が両方とも削除されない。
* `in_numeric_secondary` では索引なしで2行、同じ列を索引付きにすると1行になる。
* `in_numeric_unique` でも UNIQUE 列から '01' が抜ける。

調査箇所は [等価条件の計画](../src/vtab/planner.rs#L421) と [型をまたぐ検索の切り替え](../src/vtab/cursor.rs#L152)。IN の各要素を等価条件として検索するときに、元の右辺列の型情報が保持されるかを確認したい。

## 3. IN が同じ行を2回返す

`in_blob_duplicate` では右辺を BLOB 列に変え、整数 1 と文字列 '1' を格納する。左辺の TEXT 主キー '1' が通常テーブルでは1回、aydb では2回返る。集計の過大計上につながる。2と同じ計画経路が関係する可能性がある。

## 4. NUL を含む数値文字列で UNIQUE と検索が異なる

`numeric_nul_unique` では NUMERIC UNIQUE に 1 がある状態で、`INSERT OR IGNORE` により `'1'||char(0)||'x'` を追加する。通常テーブルでは1行、aydb では2行になり、追加値は TEXT のまま残る。`numeric_nul_rowid` では同じ式で rowid 1 を検索すると aydb だけ0行になる。[数値文字列の解析](../src/vtab/row_codec.rs#L194) と [rowid 変換](../src/vtab/dml.rs#L91) が調査対象。埋め込み NUL の扱いはホスト SQLite に依存し得る。

## 5. 容量上限と同じサイズの行を拒否する

`quota_exact_fit` はキー1バイト、値9バイト、上限10バイト。先に書いてから上限を設定すると計上は10バイトで行が残る。先に上限を設定すると InvalidInput になる。[書き込み前の検査](../src/engine/mod.rs#L1346) だけが3バイトを加算し、[再集計](../src/engine/eviction.rs#L807) はキーと値の長さを使う。

## 6. INSERT RETURNING が実際に保存したキーを返さない

`returning_auto_key` は空の表でキーを省略し、`RETURNING rowid,k` を実行する。保存後の SELECT はどちらも (1,1)。返却値は通常テーブルが (1,1)、aydb が (-1,NULL)。保存内容の破損は確認されていない。SQLite 仮想テーブル側の制約か、アダプター内で対応可能かは未確定。
