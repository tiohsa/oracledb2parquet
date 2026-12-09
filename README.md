# oracle2parquet

**Oracle Database 19c から Snowflake 互換の Apache Parquet 形式へデータを一括抽出する汎用 CLI ツール**

![Python](https://img.shields.io/badge/python-3.11%2B-blue)
![Architecture](https://img.shields.io/badge/architecture-Clean%20Architecture-brightgreen)
![Type%20Check](https://img.shields.io/badge/mypy-strict-blue)
![Linter](https://img.shields.io/badge/ruff-enabled-orange)

[概要](#-概要) · [インストール](#-インストール) · [設定方法](#️-設定方法) · [実行方法](#️-実行方法) · [テスト方法](#-テスト方法品質検証) · [ドキュメント](#-ドキュメント)

---

## 📖 概要

`oracle2parquet` は、RHEL 8 などの閉域網・限られたリソース環境（4 CPU / 16GB RAM / 500GB ローカルディスク想定）において、商用ライセンスや Oracle Instant Client を使用せず OSS のみで Oracle Database 19c からデータを抽出し、Snowflake `COPY INTO` 互換の Apache Parquet（ZSTD 圧縮）ファイル群として出力する CLI ツールです。

### ✨ 主な特徴

- **ドライバ不要の DB 接続**: `python-oracledb`（Thin モード）と `pyarrow` を採用し、Oracle Instant Client なしで動作します。
- **柔軟な抽出モード**: 小〜中規模向けの全件抽出（`full`）と、大規模テーブル向けの固定幅レンジ分割＋`IS NULL` 専用チャンク抽出（`chunked`）に対応します。
- **耐障害性と Resume**: SQLite（WAL モード）によるチャンク進捗永続化・設定ハッシュガード・`SIGTERM`/`SIGINT` グレースフル停止・`SIGKILL`/OOM 後の自動クラッシュリカバリを備えています。
- **アトミック出力とディスク保護**: `.staging/<チャンクID>/` での `*.parquet.tmp` 書き出しと完了後アトミック移動に加え、ディスク空き容量ガード（閾値未満で安全停止）を搭載しています。
- **決定論的な型マッピングと検証**: `ALL_TAB_COLUMNS` による事前型チェック（未対応型の拒否）、Parquet フッター件数照合、前後 `MIN`/`MAX` 比較、マニフェスト JSON 出力を行います。
- **列選択・テーブル結合**: `columns` による抽出列の絞り込み・別名出力、および `joins`（`inner` / `left`）による構造化テーブル結合に対応しています。

---

## 🚀 インストール

### 前提条件

- **Python**: 3.11 以上
- **パッケージマネージャ**: [uv](https://docs.astral.sh/uv/)（推奨）
- **対象 DB**: Oracle Database 19c（`python-oracledb` Thin モードで接続可能であること）

### セットアップ

```bash
git clone <repository-url>
cd oracle2parquet

# 本番・実行用の依存関係のみインストール
uv sync --no-dev

# 開発・テスト用ツール（pytest, ruff, mypy, import-linter）を含めてインストール
uv sync
```

インストール後、以下のコマンドで動作確認できます。

```bash
uv run oracle2parquet --version
```

---

## ⚙️ 設定方法

`oracle2parquet` は **接続認証情報（環境変数）** と **抽出設定（TOML ファイル）** を分離して管理します。

### 1. 接続認証情報（環境変数）

セキュリティ要件により、DB 認証情報は TOML ファイルや CLI 引数には記載できません（TOML 内に機密キーが含まれている場合は起動時にエラーになります）。以下の環境変数を設定してください。

| 環境変数 | 必須 | 説明 |
| :--- | :---: | :--- |
| `ORACLE_USER` | ✅ | 抽出用の読み取り専用 Oracle ユーザー名 |
| `ORACLE_PASSWORD` | ✅ | Oracle ユーザーのパスワード |
| `ORACLE_DSN` | ✅ | 接続先 DSN（例: `dbhost.example.com:1521/ORCLPDB1`） |

#### 認証ファイル例（`credentials.env`）

運用環境では権限 `600` のファイルに保存し、シェルや `systemd`（`EnvironmentFile=`）から読み込みます。

```bash
# /etc/oracle2parquet/credentials.env (chmod 600)
ORACLE_USER=extract_ro
ORACLE_PASSWORD=change_me
ORACLE_DSN=192.0.2.10:1521/ORCLPDB1
```

```bash
set -a
source /etc/oracle2parquet/credentials.env
set +a
```

### 2. 設定ファイル（TOML）

デフォルトの設定ファイルパスは `/etc/oracle2parquet/config.toml` です（`--config` オプションで任意パスを指定可能）。

#### 設定ファイル例（`config.toml`）

```toml
[global]
output_dir = "/var/lib/oracle2parquet/output"
state_db_path = "/var/lib/oracle2parquet/state.db"
parallelism = 1
fetch_size = "10K"                   # 整数または件数文字列 ("10K", "1.5M", "1G")
batch_rows = "100K"
max_batch_bytes = "64MB"            # 整数またはサイズ文字列 ("64MB", "200MiB", "50GB", "1.5G")
max_part_bytes = "200MB"
max_part_rows = "1M"
disk_free_threshold_bytes = "50GB"
max_chunks = "10K"
max_retries = 3
retry_backoff_seconds = 5.0
log_level = "INFO"
# log_file = "/var/log/oracle2parquet/extract.log"
# log_max_bytes = "50MB"
# log_backup_count = 5

[[tables]]
owner = "APP"
table_name = "M_CUSTOMERS"
enabled = true
mode = "full"
verify_count = true

[[tables]]
owner = "APP"
table_name = "T_ORDERS"
enabled = true
mode = "chunked"
split_key = "CREATED_AT"
split_key_type = "datetime"
chunk_width = "1d"                  # "1d", "6h", "30m", "60s" (^\d+[dhms]$) または正の整数秒
range_start = "2026-11-20 00:00:00" # 任意: naive な日時/日付 (ISO-8601 文字列または TOML 日時リテラル)
range_end = "2026-11-21 23:59:59"   # 任意: 閉区間 (range_start <= col <= range_end)
include_null_chunk = true
fetch_size = 5000
batch_rows = 50000
```

#### `[global]` セクション項目一覧

| キー | デフォルト値 | 説明 |
| :--- | :--- | :--- |
| `output_dir` | `/var/lib/oracle2parquet/output` | Parquet ファイルおよびマニフェストの出力ルート |
| `state_db_path` | `/var/lib/oracle2parquet/state.db` | 進捗管理用 SQLite DB のパス（ローカルディスク推奨） |
| `parallelism` | `1` | レンジチャンク並列実行数（`1`〜`4` の整数） |
| `fetch_size` | `10000` | Oracle カーソルのフェッチ行数（正の整数または件数文字列 `K`/`M`/`G`、変換後 `>= 1`） |
| `batch_rows` | `100000` | Arrow バッチあたりの最大行数（正の整数または件数文字列 `K`/`M`/`G`、変換後 `>= 1`、※予約設定: 現行は `fetch_size` 単位で直接ストリーミング書き出し） |
| `max_batch_bytes` | `67108864` (64 MiB) | Arrow バッチあたりの最大バイト数（正の整数またはバイトサイズ文字列、変換後 `>= 1`、※予約設定: 現行のストリーミング書き出しでは未使用） |
| `max_part_bytes` | `209715200` (200 MiB) | Parquet パートファイルのローテーションサイズ上限（正の整数またはバイトサイズ文字列、変換後 `>= 1`） |
| `max_part_rows` | `1000000` | Parquet パートファイルあたりの最大行数（正の整数または件数文字列 `K`/`M`/`G`、変換後 `>= 1`） |
| `disk_free_threshold_bytes` | `53687091200` (50 GiB) | ディスク空き容量ガードの閾値（非負整数またはバイトサイズ文字列、変換後 `>= 0`） |
| `max_chunks` | `10000` | 1 テーブルあたりの最大許容チャンク数（正の整数または件数文字列 `K`/`M`/`G`、変換後 `>= 1`） |
| `max_retries` | `3` | 一時的 DB/ネットワークエラー時のリトライ回数（非負整数 `>= 0`） |
| `retry_backoff_seconds` | `5.0` | リトライ間隔の基本秒数（非負数値 `>= 0.0`） |
| `log_level` | `"INFO"` | ログレベル（`DEBUG` / `INFO` / `WARN` / `ERROR`、大文字小文字不問） |
| `log_file` | なし（標準出力のみ） | ログ出力先ファイルパス文字列（任意） |
| `log_max_bytes` | `52428800` (50 MiB) | ログファイルのローテーションサイズ上限（非負整数またはバイトサイズ文字列、変換後 `>= 0`、`0` 指定で無効） |
| `log_backup_count` | `5` | ログファイル保持世代数（`log_max_bytes > 0` 時は `1` 以上必須） |

#### `[[tables]]` セクション項目一覧

| キー | 必須 | デフォルト値 | 説明 |
| :--- | :---: | :--- | :--- |
| `owner` | ✅ | — | Oracle スキーマ名（大文字正規化、`.` / `"` / 改行 / NUL 不可） |
| `table_name` | ✅ | — | Oracle テーブル名（大文字正規化、`.` / `"` / 改行 / NUL 不可） |
| `alias` | — | `table_name` | SQL 結合／列参照用の主テーブルエイリアス（大文字正規化） |
| `enabled` | — | `true` | `--table` 未指定時の抽出対象フラグ |
| `mode` | — | `"full"` | 抽出モード（`"full"` または `"chunked"`） |
| `split_key` | 条件付 | なし | `mode = "chunked"` 時の分割キー列名（`"COL"` または主テーブルエイリアス修飾 `"ALIAS.COL"`） |
| `split_key_type` | 条件付 | なし | 分割キー型（`"int"` または `"datetime"`） |
| `chunk_width` | 条件付 | なし | チャンク幅（`int`: 正の整数または件数文字列 `K`/`M`/`G`、`datetime`: `^\d+[dhms]$` 形式の期間文字列または正の整数秒） |
| `range_start` | — | なし | `mode = "chunked"` 時の抽出下限（閉区間・片側指定可。`int`: 整数、`datetime`: naive な ISO-8601 文字列または TOML 日付/日時） |
| `range_end` | — | なし | `mode = "chunked"` 時の抽出上限（閉区間・片側指定可。書式は `range_start` と同一） |
| `include_null_chunk` | — | `false` | `split_key IS NULL` 専用チャンクを生成するか（`mode = "chunked"` 専用） |
| `verify_count` | — | `false` | テーブル完了時に `SELECT COUNT(*)` 突合を行うか |
| `fetch_size` | — | `[global]` 継承 | テーブル単位のフェッチ行数上書き（正の整数または件数文字列 `K`/`M`/`G`、変換後 `>= 1`） |
| `batch_rows` | — | `[global]` 継承 | テーブル単位の Arrow バッチ行数上書き（正の整数または件数文字列 `K`/`M`/`G`、変換後 `>= 1`、※予約設定） |
| `columns` | — | なし（主テーブル全列） | 抽出対象列リスト（`"COL"` / `"ALIAS.COL"` または `{ source = "...", alias = "..." }`） |
| `joins` | — | なし | 構造化結合定義リスト（`type`, `owner`, `table_name`, `alias`, `on`） |

#### 書式・制約の詳細

- **バイトサイズ文字列（`max_batch_bytes`, `max_part_bytes`, `disk_free_threshold_bytes`, `log_max_bytes`）**:
  - 通常の整数（バイト）に加え、`^\d+(?:\.\d+)?\s*(b|k|kb|kib|m|mb|mib|g|gb|gib|t|tb|tib)$` に一致する文字列を指定できます（大文字小文字不問、数値と単位間の任意空白可、小数対応・`Decimal` 演算の整数切り捨て）。
  - 係数は **1024 進数**です: `B = 1`, `K/KB/KiB = 1024`, `M/MB/MiB = 1024^2`, `G/GB/GiB = 1024^3`, `T/TB/TiB = 1024^4`（例: `"10MB"`, `"1.5G"`, `"50 GiB"`）。
  - `max_batch_bytes` と `max_part_bytes` は変換後 `>= 1` 必須、`disk_free_threshold_bytes` と `log_max_bytes` は変換後 `>= 0` を許容します（`"0B"` 等可）。
- **行数・件数文字列（`[global]` の `fetch_size`, `batch_rows`, `max_part_rows`, `max_chunks` および `[[tables]]` の `fetch_size`, `batch_rows`, `int` 型 `chunk_width`）**:
  - 通常の整数に加え、`^\d+(?:\.\d+)?\s*(k|m|g)$` に一致する文字列を指定できます（大文字小文字不問、数値と単位間の任意空白可、小数対応・`Decimal` 演算の整数切り捨て）。
  - 係数は **1000 進数**です: `K = 1,000`, `M = 1,000,000`, `G = 1,000,000,000`（例: `"10K"`, `"1.5M"`, `"0.5 k"`）。すべて変換後 `>= 1` 必須です。
- **`range_start` / `range_end`（`mode = "chunked"` 専用）**:
  - 閉区間（`range_start <= split_key <= range_end`）として評価されます。片側のみの指定（`range_start` のみ、または `range_end` のみ）および `range_start == range_end` も有効です（`range_start > range_end` や `mode = "full"` での指定は設定エラー・終了コード `1`）。
  - **`split_key_type = "int"` の場合**: 整数（真偽値・文字列は不可）。例: `range_start = 1000`、`range_end = 50000`。
  - **`split_key_type = "datetime"` の場合**: **タイムゾーンなし（naive）** の日付または日時を指定します。以下の形式が利用できます。
    - **ISO-8601 形式の文字列**: `"YYYY-MM-DD"`, `"YYYY-MM-DDTHH:MM:SS"`, `"YYYY-MM-DD HH:MM:SS"`（Python `datetime.fromisoformat()` 準拠、マイクロ秒 `.ffffff` も可）。例: `"2026-11-20 00:00:00"`, `"2026-11-21T23:59:59"`。
    - **TOML ネイティブの日付 / ローカル日時リテラル**（クォートなし）: `2026-11-20` や `2026-11-20T00:00:00`。
    - **タイムゾーン不可**: `Z` や `+09:00` 等のタイムゾーン付き日時は拒否され、設定エラー（終了コード `1`）となります。
    - **日付のみの扱い**: `"2026-11-21"` や `2026-11-21` のように時刻を省略した場合は `00:00:00` として解釈されます。その日の末尾まで含める場合は `"2026-11-21T23:59:59"`（必要に応じて `.999999`）のように時刻を明示してください。
- **`chunk_width`（`mode = "chunked"` 時必須）**:
  - **`split_key_type = "int"` の場合**: 正の整数（`> 0`）または件数文字列 `K`/`M`/`G`（変換後 `> 0`）。例: `chunk_width = 10000` または `chunk_width = "100K"`。
  - **`split_key_type = "datetime"` の場合**: 正規表現 `^\d+[dhms]$` に一致する期間文字列（大文字小文字不問。単位は `d`=日, `h`=時, `m`=分, `s`=秒、正の期間。例: `"1d"`, `"6h"`, `"30m"`, `"60s"`）、または正の整数秒（`> 0`、例: `86400`）。
- **`columns` / `joins` / `alias`（列選択・構造化結合）**:
  - **`alias`**: 主テーブルのエイリアスを指定します（省略時は大文字正規化した `table_name`）。結合先テーブルの `alias` との重複は不可です。
  - **`joins`**: `[[tables.joins]]` 形式で `INNER` / `LEFT` 結合を定義します。各要素には `type`（`"inner"` または `"left"`）、`owner`、`table_name`、`alias`、`on`（`{ left = "ALIAS.COL", right = "ALIAS.COL" }` の配列）を指定します。`right` はその join 自身の `alias`、`left` は主テーブルまたは先行する join の `alias` を参照する必要があります。
  - **`columns`**: 抽出する列を配列で指定します（省略時は主テーブルの全列）。各要素は `"COL"` / `"ALIAS.COL"` 文字列、または `{ source = "ALIAS.COL", alias = "OUTPUT_NAME" }` 形式で指定します（出力列名の重複は不可）。`columns` で除外された非抽出列に未対応型があってもエラーになりません（ただし結合キーと `split_key` は検証対象です）。`alias`・`columns`・`joins` は設定ハッシュ（`config_hash`）に含まれます。
  - **複数テーブル定義と記述順の制約**:
    - 1 つの TOML ファイルに複数の `[[tables]]` を定義できます（記述順に 1 テーブルずつ抽出され、出力ディレクトリ・SQLite 状態・`config_hash`・マニフェストは主テーブル単位で独立管理されます）。ただし、同一の `owner` + `table_name` を重複定義することはできません（同一主テーブルで異なる `joins` パターンを出したい場合は設定ファイルを分けてください）。
    - **TOML 構文上の位置**: `[[tables.joins]]` は**直前に定義された `[[tables]]`** に紐づくため、必ず対象の `[[tables]]` の直後（次の `[[tables]]` が始まる前）に記述してください（または `[[tables]]` 内にインライン配列 `joins = [...]` で記述します）。
    - **`[[tables.joins]]` の並び順**: 記述した順番で `INNER JOIN` / `LEFT JOIN` が展開され、`on.left` は主テーブルまたは**それより前に定義済みの `join` の `alias`** のみ参照できます（前方参照はエラー）。また `split_key` に指定できるのは主テーブルの列のみです。

  ```toml
  [[tables]]
  owner = "APP"
  table_name = "T_ORDERS"
  alias = "O"
  mode = "chunked"
  split_key = "O.CREATED_AT"
  split_key_type = "datetime"
  chunk_width = "1d"
  columns = [
    "O.ORDER_ID",
    "O.CREATED_AT",
    { source = "C.CUSTOMER_NAME", alias = "CUSTOMER_NAME" },
  ]

  [[tables.joins]] # 直前の [[tables]] (T_ORDERS) に紐づく
  type = "left"
  owner = "APP"
  table_name = "M_CUSTOMERS"
  alias = "C"
  on = [{ left = "O.CUSTOMER_ID", right = "C.CUSTOMER_ID" }]

  [[tables]]
  owner = "APP"
  table_name = "M_PRODUCTS"
  mode = "full"
  ```
- **テーブル識別子（`--table` / `--reset-table`）**:
  - CLI 引数の `--table` と `--reset-table` は `<OWNER>.<TABLE_NAME>` 形式で指定します（大文字正規化、`.` で区切られた 2 要素のみ許容）。`--table` は複数回指定およびカンマ区切り（例: `--table APP.M_CUSTOMERS,APP.T_ORDERS`）が可能です。

---

## ▶️ 実行方法

CLI は `oracle2parquet` コマンド、または `python -m oracle2parquet.adapters.inbound.cli` として実行できます。

### 1. 事前検証（`--validate`）

実データを抽出せずに、TOML 構文、DB 接続、許可データ型チェック、SQL 識別子検証、チャンク計画（`max_chunks` 上限含む）、ディスク空き容量を検査します。本番抽出前に必ず実行してください。

```bash
uv run oracle2parquet --config /etc/oracle2parquet/config.toml --validate
```

### 2. データ抽出の実行・再開（Resume）

設定ファイルで `enabled = true` のテーブルをすべて抽出します。中断後に同じコマンドを再実行すると、SQLite に記録された完了済みチャンク（`completed`）をスキップして未完了チャンクから再開します。

```bash
# 有効な全テーブルを抽出
uv run oracle2parquet --config /etc/oracle2parquet/config.toml

# 特定テーブルのみ抽出（複数回指定またはカンマ区切りが可能）
uv run oracle2parquet --config config.toml --table APP.M_CUSTOMERS --table APP.T_ORDERS
uv run oracle2parquet --config config.toml --table APP.M_CUSTOMERS,APP.T_ORDERS

# 全件 COUNT(*) 突合を有効化し、DEBUG ログで実行
uv run oracle2parquet --config config.toml --table APP.M_CUSTOMERS --verify-count --log-level DEBUG
```

### 3. テーブル状態のリセット（`--reset-table`）

設定変更や再抽出が必要な場合、指定テーブルの SQLite 状態・出力ディレクトリ・`.staging/`・マニフェスト JSON のみを削除して初期化します（他テーブルには影響しません）。

```bash
uv run oracle2parquet --config /etc/oracle2parquet/config.toml --reset-table APP.T_ORDERS
```

### CLI オプション一覧

| オプション | 説明 |
| :--- | :--- |
| `--config <PATH>` | TOML 設定ファイルパス（デフォルト: `/etc/oracle2parquet/config.toml`） |
| `--table <OWNER.TABLE>` | 抽出対象テーブルを指定（複数回指定・カンマ区切り可） |
| `--validate` | 事前検証のみ実行し、抽出は行わない |
| `--reset-table <OWNER.TABLE>` | 指定テーブルの状態・出力ファイル・マニフェストをリセット |
| `--verify-count` | Oracle 側 `SELECT COUNT(*)` による件数突合を有効化 |
| `--log-level {DEBUG,INFO,WARN,ERROR}` | 設定ファイルの `log_level` を上書き |
| `--version` | バージョン情報を表示して終了 |

### 出力ディレクトリ構成

```text
<output_dir>/
├── _manifests/
│   └── tables/
│       ├── <OWNER>_<TABLE_NAME>.json         # 抽出結果・件数・検証結果マニフェスト
│       └── <OWNER>_<TABLE_NAME>.ready.jsonl  # 完了チャンクごとの通知ログ（JSON Lines）
└── <OWNER>.<TABLE_NAME>/
    ├── <OWNER>_<TABLE_NAME>_full_part000001.parquet
    ├── <OWNER>_<TABLE_NAME>_c000001_part000001.parquet
    ├── <OWNER>_<TABLE_NAME>_null_part000001.parquet
    └── .staging/                        # 実行中チャンクの一時出力先（完了時に削除）
```

### 終了コード

| コード | 意味 |
| :---: | :--- |
| `0` | 指定対象テーブルがすべて正常完了 |
| `1` | CLI 引数エラー、設定不備、型/スキーマ検証エラー、設定ハッシュ不一致、変換エラー等の異常終了 |
| `2` | `SIGTERM` / `SIGINT` によるグレースフル停止 |
| `3` | 出力先ディスク空き容量不足（ディスク空き容量ガード発動）による安全停止 |

---

## 🧪 テスト方法・品質検証

### 単一コマンドによる全体検証（推奨ゲート）

リポジトリの品質・アーキテクチャ境界・テスト・CLI スモークテストを一括で実行します。

```bash
uv run python verification/verify_cli.py
```

このコマンドは以下の 6 つのゲートを順番に実行し、結果を JSON 形式で出力します（失敗時に即座に停止したい場合は `VERIFY_FAIL_FAST=1` を指定してください）。

1. **Ruff (`ruff check`)**: コードスタイル、バグパターン、テストアンチパターン（`PT`）、禁止 API（`unittest.mock.patch` や直接の `time.sleep`）の検査
2. **Mypy (`mypy --strict`)**: `src`, `tests`, `verification` の厳格な型チェック
3. **Import Linter (`lint-imports`)**: Clean Architecture の依存方向および Feature 間 `internal` パッケージ隔離の検査
4. **AST ガードレール (`verification/check_guardrails.py`)**: 禁止抑制コメント（`# type: ignore`, `# noqa` 等）の検査
5. **Pytest (`pytest`)**: 全単体・結合テストスイートの実行
6. **CLI スモークテスト**: `oracle2parquet --version` の起動確認

### 個別テスト・チェックの実行

```bash
# 全テストを実行（デフォルトでは E2E テスト `-m e2e` は除外されます）
uv run pytest

# E2E テストを実行（Docker が必要。compose.yml を用いて使い捨て Oracle Free コンテナを自動起動）
uv run pytest -m e2e tests/e2e/

# レイヤーや機能単位でテストを実行
uv run pytest tests/domain/
uv run pytest tests/application/test_extraction.py

# 静的解析・アーキテクチャチェックを個別に実行
uv run ruff check src tests verification
uv run mypy src tests verification
uv run lint-imports
uv run python verification/check_guardrails.py
```

### 手動テスト用データセットの投入と実行

同梱の [sample.credentials.env](sample.credentials.env) と上記の設定例をベースにローカル用の `credentials.env` / `config.toml` を作成し、手動テスト用データ（`APP.M_CUSTOMERS`: 100 件、`APP.T_ORDERS`: 510 件 / うち `CREATED_AT IS NULL` 10 件）を Oracle DB へ投入して動作確認できます（`credentials.env` と `config.toml` は `.gitignore` 対象です）。

```bash
# 1. 接続環境変数ファイルを準備して読み込み、テストデータを投入
cp sample.credentials.env credentials.env
source credentials.env
uv run python scripts/seed_manual_test.py

# 2. 事前検証と抽出の実行（上記設定例をもとにローカルの config.toml を作成済みとする）
uv run oracle2parquet --config config.toml --validate
uv run oracle2parquet --config config.toml

# 3. 出力と状態をリセットして再テストする場合
rm -rf target/output target/state.db*
uv run python scripts/seed_manual_test.py
```

---

## 📁 アーキテクチャとディレクトリ構成

Clean Architecture（`infrastructure -> adapters -> application -> domain`）を採用しています。

```text
src/oracle2parquet/
├── domain/           # エンティティ、値オブジェクト、ドメインエラー、Port 定義（外部依存なし）
├── application/      # ユースケース（planning, extraction, manifest, _reference_example）
├── adapters/
│   ├── inbound/      # CLI エントリーポイント
│   └── outbound/     # Oracle Thin / PyArrow / SQLite / TOML / DiskMonitor 実装
├── infrastructure/   # ロギング、シグナル協調停止、バックオフ、umask 制御
└── contracts/        # マニフェスト等のクロスバウンダリ DTO
```

## 📚 ドキュメント

- [docs/SPEC.md](docs/SPEC.md) — 要件定義書（スコープ、型マッピング、終了コード、受け入れ基準）
- [AGENTS.md](AGENTS.md) — 開発・AI エージェント向け運用ガイドライン
