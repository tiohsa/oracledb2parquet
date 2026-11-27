# 実装計画書（Phased Implementation SPECs）: `oracle2parquet`

- **基準仕様書**: [docs/SPEC.md](file:///home/glorydays/projects/src/python/oracle2parquet/docs/SPEC.md)（v1.5 確定版）
- **アーキテクチャ制約**: [AGENTS.md](file:///home/glorydays/projects/src/python/oracle2parquet/AGENTS.md)（Clean Architecture: `infrastructure -> adapters -> application -> domain`）
- **単一検証ゲート**: `uv run python verification/verify_cli.py`

## 全体フェーズ構成と依存関係

`docs/SPEC.md` は 4 つの独立した技術領域（ドメイン/計画、永続化/Parquet、Oracle 抽出/並列制御、CLI/検証）にまたがるため、PR 単位でレビュー・検証が収束するよう 4 フェーズの `SPEC` に分割します。

```mermaid
flowchart LR
    P1["Phase 1: ドメイン・設定・型検証・チャンク計画"] --> P2["Phase 2: SQLite状態管理・Parquet出力・ディスクガード"]
    P2 --> P3["Phase 3: Oracle抽出アダプタ・並列実行・協調停止"]
    P3 --> P4["Phase 4: CLI統合・マニフェスト・階層化検証・仕上げ"]
```

| Phase | 対象レイヤー | 主な成果物 | 完了条件 |
| :--- | :--- | :--- | :--- |
| **Phase 1** | `domain/`, `application/planning/`, `adapters/outbound/config_loader.py` | TOML/環境変数設定、許可リスト型マッピング、設定ハッシュ、チャンク計画 | 外部 DB なしで全単体テスト・`verify_cli.py` 通過 |
| **Phase 2** | `contracts/`, `adapters/outbound/sqlite_*.py`, `adapters/outbound/parquet_*.py`, `infrastructure/fs.py` | SQLite リポジトリ、`.staging` アトミック昇格、Parquet 出力＋フッター照合、ディスクガード、リカバリ | ローカル SQLite + 一時 FS で全結合テスト・`verify_cli.py` 通過 |
| **Phase 3** | `adapters/outbound/oracle_*.py`, `application/extraction/`, `infrastructure/signals.py` | Oracle Thin アダプタ、並列オーケストレータ（デフォルト 1）、リトライ、協調停止 | Fake/インメモリポート＋シグナル模擬テスト・`verify_cli.py` 通過 |
| **Phase 4** | `adapters/inbound/cli.py`, `application/manifest/`, `verification/feature-map.json` | CLI 全オプション、テーブルマニフェスト、`--validate`/`--reset-table`/`--verify-count` | E2E フロー・受け入れ基準 1〜7 検証・`verify_cli.py` 通過 |

---

## Phase 1 SPEC: ドメインモデル・設定読込・許可リスト型検証・チャンク計画

### 1. Goal
- `docs/SPEC.md`（6.1〜6.3, 6.5）に基づき、外部 DB や Parquet ライブラリに依存しない純粋なドメインモデル・TOML/環境変数設定ローダ・決定論的型マッピング・設定ハッシュ・チャンク計画ユースケースを実装する。

### 2. Non-goals / Out-of-scope
- `python-oracledb`・`pyarrow`・`sqlite3` の実装コード（Phase 2〜3 で実装）。
- CLI エントリポイント（`cli.py`）のサブコマンド／オプション配線（Phase 4 で実装）。
- `docs/SPEC.md` 2.2 記載の対象外データ型および TOML 明示境界による部分抽出。
- `_reference_example` の削除（既存リファレンス・テストは後方互換として維持）。

### 3. Acceptance Criteria
- [ ] **Happy Path（設定読込・ハッシュ）:** 有効な TOML 設定と環境変数（`ORACLE_USER`, `ORACLE_PASSWORD`, `ORACLE_DSN`）を与えたとき、テーブル定義（`owner`, `table_name`, `enabled`, `mode`, `split_key`, `chunk_width`, `include_null_chunk`）と決定論的な SHA-256 設定ハッシュが生成される。
- [ ] **Happy Path（型マッピング）:** `NUMBER(p, 0)`（`p <= 18` → `int64`、`19 <= p <= 38` → `decimal128(p, 0)`）、`NUMBER(NULL, 0)`（`INTEGER` 相当 → `decimal128(38, 0)`）、`NUMBER(p, s)`（`1 <= s <= p <= 38` → `decimal128(p, s)`）、`DATE`/`TIMESTAMP(0..6)`（→ `timestamp[us]`）、`VARCHAR2`/`CHAR`/`NVARCHAR2`/`NCHAR`（→ `string`）がすべて大文字カラム名で決定論的にマップされる。
- [ ] **Happy Path（チャンク計画）:** `chunked` モードで `MIN`/`MAX` と `chunk_width` を与えたとき、隙間・重複のない半開区間 `[start, end)` と最終閉区間 `[start, end]` のチャンク列（`c000001`〜）が生成され、`include_null_chunk = true` の場合は `null` チャンクが別フェーズ対象として追加される。
- [ ] **Error / Boundary Case（未対応型）:** `LOB` 型、精度・スケール未指定 `NUMBER`、`s < 0` または `s > p` の `NUMBER`、`TIMESTAMP(7..9)`、タイムゾーン付き日時型、`BINARY_FLOAT`/`RAW`/`INTERVAL` 等を含む場合、`UnsupportedOracleTypeError` を送出する。
- [ ] **Error / Boundary Case（計画上限・空テーブル）:** 算出チャンク数が `max_chunks` を超過した場合は `MaxChunksExceededError` を送出する。`MIN`/`MAX` がともに `None`（0 件または全行 `NULL`）の場合はレンジチャンク 0 件（`include_null_chunk = true` なら `null` チャンクのみ）として正常に計画される。
- [ ] **Error / Boundary Case（認証情報混入防止）:** TOML ファイル内に `ORACLE_PASSWORD` 等の認証情報キーが含まれていた場合、`ConfigurationError` で即時拒否する。
- [ ] **Backward Compatibility:** 既存の `_reference_example` テストおよび `uv run python verification/verify_cli.py` がすべて通過する。

### 4. Public API / DB Schema
- `oracle2parquet.domain.config`: `AppConfig`, `TableConfig`, `OracleCredentials`（`__repr__` でパスワードをマスク）
- `oracle2parquet.domain.schema`: `TableIdentifier(owner, table_name)`, `ColumnSpec`, `ArrowColumnType`, `map_oracle_column_type()`
- `oracle2parquet.domain.chunking`: `ChunkSpec(chunk_id, kind, start, end, is_final)`, `ChunkPlan`, `build_chunk_plan()`, `verify_chunk_continuity()`, `compute_table_config_hash()`
- `oracle2parquet.domain.ports`: `SchemaCatalogPort`, `MinMaxProviderPort`, `ConfigLoaderPort`（`Protocol` 定義）
- `oracle2parquet.application.planning`: `PlanTableUseCase`（`__init__.py` のみ公開）
- `[ASSUMPTION]` TOML 設定スキーマは `[global]` セクションと `[[tables]]` 配列テーブル形式を採用する。

### 5. Constraints
- **Architecture:** `domain/` および `application/planning/` から `oracledb`, `pyarrow`, `sqlite3`, `adapters/`, `infrastructure/` を一切 import しない（`import-linter` 準拠）。
- **Security:** `OracleCredentials` の文字列表現・例外メッセージにパスワードを含めない。
- **Performance:** チャンク計画生成は O(チャンク数)、`max_chunks` 超過時はチャンク配列を全展開する前に即時エラーとする。

### 6. Required Tests
- **Unit:** 型マッピング全許可型＋全未対応型、`NUMBER(NULL, 0)`、`s < 0` / `s > p`、チャンク境界連続性（`datetime` / `int` / `INT64_MAX` / `9999-12-31` / 1 チャンクのみ / 0 件 / 全行 `NULL`）、`max_chunks` 超過、設定ハッシュの決定性とフィールド変更検知。
- **Integration / E2E:** インメモリポート（`adapters/outbound/`）を注入した `PlanTableUseCase` の結合テスト（TOML 実ファイル読込含む）。
- **Regression:** `tests/application/test_reference_example.py`, `tests/adapters/test_cli.py`, `uv run python verification/verify_cli.py`。

---

## Phase 2 SPEC: SQLite 状態管理・Parquet 出力・ディスクガード・クラッシュリカバリ

### 1. Goal
- `docs/SPEC.md`（5, 6.4, 6.5, 6.6）に基づき、ローカル SQLite 状態リポジトリ、`.staging/<チャンクID>/` 経由のアトミック Parquet 書き出し＋フッター照合、ディスク空き容量ガード、および未完了チャンクの冪等クラッシュリカバリを実装する。

### 2. Non-goals / Out-of-scope
- Oracle 19c への実 DB 接続および並列ワーカー制御（Phase 3 で実装）。
- CLI オプション配線（Phase 4 で実装）。
- `zstd` 以外の圧縮方式（`snappy`, `uncompressed`）および `runs/run_<run_id>.json` マニフェスト。

### 3. Acceptance Criteria
- [ ] **Happy Path（永続化・Resume）:** 初回計画した `ChunkPlan`・初期 `MIN`/`MAX`・設定ハッシュが SQLite（WAL モード）に永続化され、同一設定ハッシュでの再実行時は永続化済み計画が再利用され `completed` チャンクがスキップ、`pending`/`failed` が抽出対象となる。
- [ ] **Happy Path（アトミック出力・フッター照合）:** バッチデータを `.staging/<chunk_id>/<owner>_<table_name>_<chunk_id>_part000001.parquet.tmp`（ZSTD・Parquet v2.6）へ書き出し、行数または圧縮サイズ上限でローテーション後、確定前フッター `num_rows == fetched_rows` を検証してから親ディレクトリへ移動し SQLite を `completed` に更新する。
- [ ] **Error / Boundary Case（フッター不一致）:** Parquet フッターの `num_rows` 合計と `fetched_rows` が不一致の場合、親ディレクトリへ移動せず即座に `RowCountMismatchError`（リトライ不可）を送出する。
- [ ] **Error / Boundary Case（プロモート中断リカバリ）:** SQLite 上で `completed` 以外のチャンクについて、`.staging/<chunk_id>/` と親ディレクトリ側の `<owner>_<table_name>_<chunk_id>_part*.parquet` の両方が残存している状態でリカバリを実行すると、双方の未確定ファイルがすべて削除され状態が `pending` に戻る。
- [ ] **Error / Boundary Case（ディスク空き容量ガード）:** 空き容量が `設定閾値 + 並列度 × ローテーションサイズ上限` を下回った場合、`DiskSpaceExhaustedError` を送出し、新規パート書き出しを行わない。
- [ ] **Error / Boundary Case（設定ハッシュ不一致・0 件チャンク）:** Resume 時に設定ハッシュが異なる場合は `ConfigHashMismatchError` を送出する。0 件チャンクでは `.parquet` ファイルを生成せず `row_count = 0`・`completed` として記録する。
- [ ] **Backward Compatibility:** 完了済みチャンクの `.parquet` ファイルをローカル削除しても SQLite の `completed` 状態とファイルメタデータが維持され、既存テスト・`verify_cli.py` が通過する。

### 4. Public API / DB Schema
- **SQLite スキーマ（`adapters/outbound/sqlite_state_repository.py`）**:
  - `table_runs(owner, table_name, config_hash, status, initial_min, initial_max, started_at, finished_at, PRIMARY KEY (owner, table_name))`
  - `chunks(owner, table_name, chunk_id, chunk_kind, range_start, range_end, is_final, status, row_count, error_message, updated_at, PRIMARY KEY (owner, table_name, chunk_id))`
  - `chunk_files(owner, table_name, chunk_id, file_name, byte_size, row_count, PRIMARY KEY (owner, table_name, chunk_id, file_name))`
- **Outbound Ports / Adapters**:
  - `StateRepositoryPort` / `SqliteStateRepository`（単一ライター `threading.Lock` + `busy_timeout` + WAL）
  - `ParquetWriterPort` / `PyArrowParquetWriter`（ZSTD, `version="2.6"`, 行数/圧縮サイズローテーション, フッター `num_rows` 検証, チャンク間 `pa.default_memory_pool().release_unused()`）
  - `DiskSpaceMonitorPort` / `PosixDiskSpaceMonitor`（`infrastructure/fs.py` の `statvfs` / `fsync` / `os.replace` ラッパー利用）
- `[ASSUMPTION]` `pyproject.toml` の `[project.optional-dependencies]` にある `pyarrow` / `oracledb` の扱いと `python_version = "3.11"` 整合は Phase 2 着手前に人間承認を得て調整する。

### 5. Constraints
- **Security:** 出力ファイル作成時は `umask 027`（`0640` 相当）を適用する。SQLite DB ファイルは `0600` を目標とする。
- **Performance:** SQLite トランザクションはチャンク単位の短い更新に留め、バッチ単位で不要メモリを解放する。

### 6. Required Tests
- **Unit:** ローテーション判定、フッター照合不一致、ディスク空き容量閾値境界（`ちょうど閾値` vs `閾値 - 1 byte`）、`completed` 以外のプロモート途中残骸削除。
- **Integration / E2E:** 一時ディレクトリ上で実 SQLite + 実 PyArrow Parquet 書き出し → ローテーション → 退避（ファイル削除） → Resume スキップ → `--reset-table` 相当の初期化までを検証。
- **Regression:** Phase 1 全テストおよび `uv run python verification/verify_cli.py`。

---

## Phase 3 SPEC: Oracle 抽出アダプタ・並列オーケストレーション・協調停止

### 1. Goal
- `docs/SPEC.md`（4, 6.2〜6.5, 7.1, 7.2）に基づき、`python-oracledb` Thin モード抽出アダプタ、デフォルト逐次（1〜4 設定可能）の抽出オーケストレータ、一時エラーリトライ、および `SIGTERM`/`SIGINT`/ディスクガード共通の協調停止を実装する。

### 2. Non-goals / Out-of-scope
- CLI 引数パース・終了コード変換・JSON マニフェストファイル出力（Phase 4 で実装）。
- Oracle Thick モード（Instant Client）および適応的分位点チャンク分割。
- 実 Oracle 19c サーバへの自動 CI 接続（単体・結合テストは Fake アダプタで実行し、実機疎通は受け入れテスト手順で実施）。

### 3. Acceptance Criteria
- [ ] **Happy Path（抽出パイプライン）:** `ExtractTableUseCase` がリカバリ → レンジチャンク実行（並列度 `1..4`、デフォルト `1`）→ `IS NULL` チャンク別フェーズ逐次実行の順に処理し、全チャンクを `completed` へ遷移させる。
- [ ] **Happy Path（厳密数値・識別子安全性）:** Oracle アダプタは `ALL_TAB_COLUMNS` を `OWNER = :owner AND TABLE_NAME = :table_name` で取得し、辞書突合済み識別子をダブルクォートでエスケープした SQL を生成、`NUMBER` を `float` 経由せず `Decimal` 取得（`int64` 対象は明示 `int` 変換）する。
- [ ] **Error / Boundary Case（変換エラー・非リトライ）:** 紀元前日付（`< 0001-01-01`）、`UnicodeDecodeError`、桁あふれ、`ORA-00942` 等の恒久エラーではリトライせず即座に `failed` 記録のうえ失敗する。
- [ ] **Error / Boundary Case（一時エラーリトライ）:** `ORA-03113`/`ORA-03114`/タイムアウト等の一時エラー時は、リトライ前に `.staging/<chunk_id>/` と親ディレクトリ側未確定パートを削除し、注入されたバックオフポート経由で設定回数リトライする。
- [ ] **Error / Boundary Case（協調停止と終了優先度）:** `SIGTERM`/`SIGINT` またはディスク空き容量ガード発動時、共通の停止イベントがセットされ、全アクティブコネクションのクエリキャンセル・ステージング削除・中断チャンクの `pending` 戻しが実行される。ディスクガード起点の場合はシグナルより優先して `DiskSpaceExhaustedError` として終了する。
- [ ] **Backward Compatibility:** Phase 1〜2 の全テストおよび `uv run python verification/verify_cli.py` が通過する。

### 4. Public API / DB Schema
- `oracle2parquet.adapters.outbound.oracle_extractor`: `OracleThinAdapter`（`SchemaCatalogPort`, `MinMaxProviderPort`, `ChunkReaderPort` 実装。`outputtypehandler` による `Decimal` 取得、TLS/NNE 設定、接続・呼び出しタイムアウト設定）
- `oracle2parquet.infrastructure.signals`: `StopCoordinator`（`threading.Event`、アクティブコネクション登録・キャンセル、キャンセルタイムアウト時の強制クローズ）
- `oracle2parquet.infrastructure.backoff`: `BackoffPort` / `SleepBackoff`（`application/` から `time.sleep` を直接呼ばない `pyproject.toml` ルール準拠）
- `oracle2parquet.application.extraction`: `ExtractTableUseCase`（`__init__.py` のみ公開）

### 5. Constraints
- **Security:** 動的 SQL の識別子はすべて Oracle 辞書突合済み許可リスト＋ダブルクォートでエスケープし、バインド変数（`:start`, `:end`）のみを使用する。例外ログ・トレースバックに認証情報を出力しない。
- **Performance:** `fetch_size` はテーブル単位上書き可能とし、チャンク完了ごとにメモリプール解放フックを呼ぶ。`IS NULL` チャンクはレンジチャンクワーカープール完了後に単独フェーズで実行する。

### 6. Required Tests
- **Unit:** 識別子エスケープ・インジェクション文字列拒否、一時エラー vs 恒久エラー分類、`Decimal` → `int64` 変換と桁あふれ、紀元前日付・不正 UTF-8 拒否、停止優先度（ディスクガード > シグナル）。
- **Integration / E2E:** Fake `ChunkReaderPort` + 実 SQLite + 実 PyArrow を用いた並列度 1 / 2 抽出、`IS NULL` 分離フェーズ、途中キャンセル模擬（`SIGTERM` 相当）→ Resume 完走、途中リトライ模擬 → 重複なし検証。
- **Regression:** Phase 1〜2 全テストおよび `uv run python verification/verify_cli.py`。

---

## Phase 4 SPEC: CLI 統合・マニフェスト出力・階層化検証・運用仕上げ

### 1. Goal
- `docs/SPEC.md`（6.1, 6.6, 7.2, 10）に基づき、全 CLI オプション、テーブル完了 JSON マニフェスト出力、階層化件数検証（前後 `MIN`/`MAX` 比較および `--verify-count`）、構造化ログ／機密マスク、および `verification/feature-map.json` 登録を完了する。

### 2. Non-goals / Out-of-scope
- Snowflake へのファイルアップロード／`COPY INTO` 実行。
- 実行単位マニフェスト（`runs/run_<run_id>.json`）および `--verify-spot`。
- RHEL 8 向け RPM パッケージ化や `systemd` ユニットファイル作成（運用ドキュメント領域）。

### 3. Acceptance Criteria
- [ ] **Happy Path（CLI 全操作）:** `oracle2parquet --config <path>`（省略時 `/etc/oracle2parquet/config.toml`）、`--table <owner>.<table_name>`（複数指定・カンマ区切り両対応）、`--validate`、`--reset-table <owner>.<table_name>`、`--verify-count` が動作し、正常完了時に終了コード `0` を返す。
- [ ] **Happy Path（マニフェスト・退避耐性）:** テーブル完了時に `<出力ルート>/_manifests/tables/<owner>_<table_name>.json` が生成され、完了済みチャンクの `.parquet` ファイルをローカル削除した後に再実行しても再抽出されず、SQLite メタデータから完全なマニフェストが出力される。
- [ ] **Happy Path（階層化検証）:** `chunked` モードで初回永続化 `MIN`/`MAX` と完了時 `MIN`/`MAX` の一致（0 件／全行 `NULL` の `None == None` 含む）を検証し、`--verify-count` 指定時は Oracle `COUNT(*)` との一致（誤差 0 件）をマニフェストへ記録する。
- [ ] **Error / Boundary Case（終了コード契約）:** CLI 引数構文エラー（`argparse` 既定の `2` を含む）・設定不備・未対応型・ハッシュ不一致・前後 `MIN`/`MAX` 不一致・`COUNT(*)` 不一致はすべて終了コード `1`、`SIGTERM`/`SIGINT` は `2`、ディスク空き容量ガードは `3` を返す。
- [ ] **Error / Boundary Case（`--reset-table` 隔離）:** `--reset-table OWNER.T1` 実行後、`OWNER.T1` の SQLite 状態・出力ディレクトリ（`.staging/` 含む）・テーブルマニフェストのみが削除され、`OWNER.T2` には一切影響しない。
- [ ] **Error / Boundary Case（機密マスク）:** `DEBUG` ログ出力および例外発生時のログ・マニフェストに `ORACLE_PASSWORD` 等の認証情報が含まれない。
- [ ] **Backward Compatibility:** `verification/feature-map.json` に全 CLI フローが登録され、`uv run python verification/verify_cli.py` がすべて通過する。

### 4. Public API / DB Schema
- **CLI（`adapters/inbound/cli.py`）**:
  - `oracle2parquet [--config PATH] [--table OWNER.TABLE ...] [--validate] [--reset-table OWNER.TABLE] [--verify-count] [--log-level LEVEL] [--version]`
  - 終了コード: `0`（成功）, `1`（エラー・引数構文エラー含む）, `2`（シグナル中断）, `3`（ディスク空き容量ガード）
- **Manifest Contract（`contracts/manifest.py`）**:
  - `TableManifest`: `table_name`, `config_hash`, `status`, `total_rows`, `chunks`, `files`（パス・サイズ）, `verification`（`footer_matched`, `min_max_matched`, `verify_count_executed`, `db_count`）, `started_at`, `finished_at`
- **完了通知リスト（任意連携）**: `<出力ルート>/_manifests/tables/<owner>_<table_name>.ready.jsonl`（チャンク完了時に確定ファイルパスを追記） `[ASSUMPTION]`

### 5. Constraints
- **Security:** 起動時に `umask 027` を設定する。ロガーフォーマッタで登録済みシークレット値を `[REDACTED]` に置換する。
- **Performance:** `--version` および `--validate` の起動遅延は `verification/feature-map.json` の予算（5000ms）以内に収める。

### 6. Required Tests
- **Unit:** CLI 引数パース（複数 `--table`・カンマ区切り・構文エラー終了コード `1`）、終了コードマッピング（0/1/2/3）、ログ機密マスク、`TableManifest` JSON シリアライズ。
- **Integration / E2E:** Fake Oracle + 実 SQLite + 実 Parquet を用いた `docs/SPEC.md` 第 10 章 受け入れ基準 1〜7 の自動 E2E テスト（`--validate`、通常実行、退避後 Resume、`--reset-table`、ディスクガード模擬、前後 `MIN`/`MAX` 不一致、フッター不一致）。
- **Regression:** 全テストスイートおよび `uv run python verification/verify_cli.py`。

---

## 着手前の確認事項（`[ASSUMPTION]`）

1. **TOML 設定スキーマ**: `[global]` と `[[tables]]` の配列テーブル形式でよいか（Phase 1）。
2. **`pyproject.toml` の調整承認（`AGENTS.md` §3 準拠）**:
   - `mypy.python_version` / `ruff.target-version` を `3.11` へ合わせるか（現状 `3.12`、`docs/SPEC.md` は `3.11+`）。
   - `oracledb` / `pyarrow` を `[project.optional-dependencies]` のまま維持するか、`dependencies` へ昇格するか。
3. **完了通知リスト形式**: チャンク完了時の外部退避連携用ファイルは JSONL（`<owner>_<table_name>.ready.jsonl`）でよいか（Phase 4）。
