# Oracle 19c データ抽出ツール（Parquet出力）仕様書

- **版数**: v1.6（現行実装整合版）
- **ステータス**: 確定（現行実装を反映した単一仕様書）

---

## 1. 背景・課題と目的

- **背景・課題**:
  - Oracle Database 19c Standard Edition 2（SE2）上の約 15 テーブル（大規模トランザクションテーブル約 5 テーブルを含む総容量約 5TB）を Snowflake へ一括移行する必要がある。
  - 移行作業に利用可能な中継ホストは閉域網の RHEL 8 サーバ（4 CPU、16GB RAM、ローカルディスク 500GB）であり、商用 ETL ツール・商用ドライバのライセンスは使用できない。
  - 単体テーブルでローカルディスク容量に迫る規模のデータを、メモリ上限（16GB RAM）およびローカルディスク制約（500GB）を超過・枯渇させずに、欠損・重複なく Snowflake 互換の Apache Parquet ファイル群として段階的に抽出・退避する手段が必要である。
- **目的**: RHEL 8 上で動作し、商用ライセンスを使用せずオープンソース（OSS）技術のみを用いて Oracle Database 19c からデータを抽出し、後続の Snowflake ロード互換の Apache Parquet 形式ファイルとして出力するデータ抽出ツールの要件を定義する。
- **対象移行方式**: 対象業務・更新停止中に行う一括移行（継続的な CDC / リアルタイム同期は対象外）。
- **想定規模・汎用性**: 小規模マスタテーブルから大規模トランザクションテーブルまで、同一のツール・設定体系で扱えること。

---

## 2. スコープ

### 2.1 対象範囲

- Oracle 19c からのデータ抽出（非分割の全件抽出およびチャンク分割抽出）
- CLI オプションによるテーブル単位の選択実行（外部でのテーブル単位・チャンク単位の段階的退避およびローカル削除を許容する状態管理を含む）
- Snowflake 取り込み互換の Apache Parquet 出力（ZSTD 圧縮）およびファイルサイズ制御（ファイルローテーション）
- Oracle 主要データ型（`LOB` 型を除く）の Parquet 型への決定論的マッピングおよび未対応型の事前検知
- 半開区間 `[start, end)`（最終チャンクのみ閉区間 `[start, end]`）および `IS NULL` 専用チャンクによる分割制御
- RHEL 8 ローカル SQLite DB による進捗管理・チャンク計画永続化、設定ハッシュガードによる Resume 整合性検証、明示的リセット
- 同一ファイルシステム内のチャンク専用ステージングディレクトリ（`.staging/<チャンクID>/`）での `*.parquet.tmp` 書き出しと完了後アトミック移動による出力保証
- 出力先ディスク空き容量の監視と閾値未満時の安全停止（ディスク空き容量ガード）
- `SIGTERM` / `SIGINT` 受信時のクエリキャンセルを伴うグレースフル停止、および `SIGKILL` / OOM 後のクラッシュリカバリ
- 移行後突合のための抽出結果マニフェスト（件数・ファイル一覧・サイズ・検証結果のメタデータ JSON）出力
- RHEL 8 上での CLI 実行、ログ出力、明確な終了コード返却

### 2.2 対象外

- Snowflake ステージへのファイルアップロード、および `COPY INTO` / Snowpipe による Snowflake へのデータロード
- 継続的な変更データキャプチャ（CDC）および稼働中テーブルに対するリアルタイム差分同期
- `LOB` 型（`CLOB`、`BLOB`、`NCLOB`、`BFILE` 等）、精度・スケールともに未指定の `NUMBER`、`s < 0` または `s > p` の `NUMBER(p, s)`、`TIMESTAMP(7..9)`、タイムゾーン付き日時型、`BINARY_FLOAT` / `BINARY_DOUBLE` / `RAW` / `LONG` / `INTERVAL`、およびオブジェクト型・空間型等の未対応データ型（抽出対象カラムに含まれた場合は事前検証で明示的エラーとする）
- Oracle パーティション単位分割および `ROWID` 範囲分割（Oracle SE2 環境であり設定された分割キー列にインデックスが存在する前提のため対象外）
- Oracle 側および Snowflake 側の DDL 自動生成・スキーマ移行
- Snowflake ロード後のデータ突合・BI 検証の自動実行

---

## 3. 技術スタック・前提条件・環境制約

### 3.1 技術スタック・OSS 活用方針

- **商用ライセンス不使用**: OSS ライブラリおよび Python 標準ライブラリのみで構成する。
- **ランタイム**: Python 3.11 以上（オフラインパッケージ導入により RHEL 8 へ配置。リポジトリのビルド／静的解析設定も対象バージョンと整合させる）。
- **中核ライブラリ**:
  - DB 接続・抽出: `python-oracledb`（Thin モード使用。Oracle Instant Client 不要）
  - Parquet 生成: `pyarrow`（Arrow バッチ処理および ZSTD 圧縮出力）
  - 設定・状態管理: Python 標準ライブラリ（`tomllib`、`sqlite3`）および `tomlkit`（`--validate --apply-recommendations` 時のコメント保持 TOML 更新）
- **実装境界**: DB 通信・Arrow 変換・Parquet 書き出しは上記 OSS に委譲し、自前実装は「設定検証・チャンク計画・SQLite 状態管理・並列制御・リトライ/リカバリ・マニフェスト出力」を担うオーケストレーション層のみに限定する。また、Clean Architecture に従い、アプリケーション層はポート／アダプタ境界を介して外部ドライバ・ライブラリを利用する。

### 3.2 移行元 DB（Oracle Database 19c）の前提

- **エディション**: Oracle Database 19c Standard Edition 2（SE2、パーティション機能および Parallel Query なし）。
- **接続・タイムアウト**: 設定された並列数（1〜4）および制御用の同時接続数を受け入れられ、抽出クエリが DB 側のセッション／クエリタイムアウトで強制中断されないこと、および `python-oracledb` Thin モードでの接続が可能であることを前提とする（移行前に実機または検証環境で認証方式・暗号化方式を含め事前確認を行う）。
- **抽出時点の一貫性**: 移行ウィンドウ中は対象テーブルへの更新（INSERT / UPDATE / DELETE）を停止した状態で一括抽出を行う。
- **インデックス前提**: チャンク分割対象テーブルで設定される分割キー列（登録日時列・連番列等）にはインデックスが存在する前提とする。ただし Oracle の B-tree インデックスは全列 `NULL` のキーを格納しないため、`IS NULL` 専用チャンクはフルテーブルスキャンとなる点を前提として扱う。

### 3.3 実行環境（RHEL 8）・ストレージ制約

- **ハードウェア仕様**: 4 CPU、16GB RAM、ローカルディスク 500GB。
- **オフライン環境対応**: 閉域網でも導入できるよう、RHEL 8（glibc 互換）向け wheel 一式を事前バンドルして仮想環境（`venv`）へオフラインインストールできる構成とする。
- **ローカルディスク配置制約（必須）**:
  - 進捗管理用 SQLite DB はロック破損防止のため、必ず RHEL 8 のローカルディスク上に配置する。さらに、出力先の容量逼迫が SQLite 書き込みを阻害しないよう、`state.db` は出力ルート（`output/`）とは別のファイルシステムまたは別クォータ配下への配置を推奨する。
  - チャンク専用ステージングディレクトリ（`.staging/<チャンクID>/`）および一時ファイル（`*.parquet.tmp`）はリネームのアトミック性を保証するため、必ず確定後の `.parquet` ファイルと**同一ファイルシステムかつ対象テーブルの出力ディレクトリ配下**に作成する。
- **段階的退避運用との両立（テーブル単位・チャンク単位）**:
  - ローカル 500GB 制約下でも総容量 5TB 規模（および圧縮後容量が 500GB に迫る大規模テーブル）の移行を完了できるよう、完了済みテーブルおよび**完了済みチャンク**の `.parquet` ファイルを外部へ退避・ローカル削除しても、SQLite 上の完了状態とファイルメタデータ（ファイル名・件数・サイズ）を維持し、再実行時に重複抽出せずテーブル完了マニフェストを生成できる設計とする。

---

## 4. 提案アーキテクチャ

1. **CLI / 設定検証・計画層**: TOML 設定と環境変数認証情報を読み込み、Oracle 辞書（`ALL_TAB_COLUMNS`）との突合・型検証・識別子検証・チャンク計画（初回のみ `MIN`/`MAX` から生成し SQLite へ永続化）を実行する。
2. **実行オーケストレータ（デフォルト逐次 / スレッドプール 1〜4 設定可能）**: デフォルト並列度 1（逐次実行。1〜4 設定可能）でチャンク単位の抽出ワーカーを実行する。各ワーカーは独立した Oracle コネクションを保持する。`IS NULL` チャンクはレンジチャンクのワーカープールとは独立した別フェーズで逐次実行する。
3. **ストリーミング抽出・変換・書き出しパイプライン（アダプタ境界）**:
   - ポート／アダプタ境界配下で、Oracle からの厳密数値取得（浮動小数点丸めなし、`fetch_size` 単位のバッチ取得）→ Arrow 変換 → Parquet 出力 → `<出力ルート>/<owner>.<table_name>/.staging/<チャンクID>/*.parquet.tmp` を実行する（`batch_rows` / `max_batch_bytes` は設定上予約されているが、現行実装は `fetch_size` バッチごとに直接ストリーミング書き出しを行う）。
   - チャンク開始前および各パートファイルのオープン・書き出し時にディスク空き容量ガードを検査する。
   - チャンク内全パート完了後、各パートファイルの永続化フラッシュと改名・親ディレクトリ（`<出力ルート>/<owner>.<table_name>/`）への同一ファイルシステム内アトミック移動・親ディレクトリ永続化フラッシュを行い、SQLite へ `completed` をコミットする。
   - 中断・リカバリ時は、`completed` 未到達チャンクの `.staging/<チャンクID>/` および親ディレクトリ側の当該チャンクパートファイルをすべて削除する単一不変条件により重複を防止する。
4. **SQLite 単一ライター制御**: ワーカーからの状態更新は状態リポジトリの単一ライターロック（`threading.Lock()`）＋短いトランザクションで直列化し、`database is locked` エラーを防止する。
5. **協調停止制御（`StopCoordinator`）**: `SIGTERM` / `SIGINT` およびディスク空き容量ガード発動時は共通の停止イベントをセットし（優先順位: `disk_guard > signal`）、リトライ待機（`SleepBackoff`）を即時中断するとともに、実行中の全 Oracle コネクションに対してクエリキャンセル（`conn.cancel()`、タイムアウト 5 秒超過時は `conn.close()`）・ステージング削除・`pending` 戻しを一貫して実行する。

---

## 5. 後続システム（Snowflake）とのインターフェース契約

| 項目 | 仕様・方針 |
| :--- | :--- |
| **ファイル形式** | Apache Parquet（`version="2.6"` 等、Snowflake `COPY INTO` で `TIMESTAMP_NTZ` を含め標準読込可能な互換仕様） |
| **圧縮方式** | `zstd` 固定（Snowflake `COPY INTO` 標準対応かつ 500GB ローカルディスク制約への適合） |
| **目標ファイルサイズ** | 圧縮後 **100MB〜250MB** を目標とし、設定した行数上限または RowGroup フラッシュ後に観測した圧縮済み出力サイズ上限（ローテーションサイズ上限、いずれか先に到達した条件）でファイルローテーションを行う |
| **出力ディレクトリ構成** | `<出力ルート>/<owner>.<table_name>/` のスキーマ修飾テーブル別サブディレクトリ配下へ配置する（進行中ファイルは `<出力ルート>/<owner>.<table_name>/.staging/<チャンクID>/` へ隔離） |
| **ファイル命名規則** | `<owner>_<table_name>_<チャンクID>_part<6桁連番>.parquet`（書き出し中は末尾 `.tmp` を付与した `*.parquet.tmp`）。`<チャンクID>` は非分割モード時 `full`、`IS NULL` チャンク時 `null`、レンジ分割時 `c<6桁連番>`（例: `c000001`）とする |
| **マニフェスト出力先** | Parquet 退避ディレクトリと分離し、テーブル完了時に `<出力ルート>/_manifests/tables/<OWNER>_<TABLE_NAME>.json` へアトミックに出力する。あわせてチャンク完了ごとに `<出力ルート>/_manifests/tables/<OWNER>_<TABLE_NAME>.ready.jsonl` へ完了通知を追記する |
| **カラム名方針** | Oracle 辞書定義の**大文字統一（UPPERCASE）**をそのまま保持する |

---

## 6. 機能要件

### 6.1 CLI インターフェース・設定管理

- **CLI エントリポイント**: `oracle2parquet`（`adapters/inbound/cli.py`）。起動時に `umask 0o027`（`apply_secure_umask`）を適用する。
- **CLI オプション**:
  - `--config PATH`: TOML 設定ファイルパス（省略時デフォルト: `/etc/oracle2parquet/config.toml`）
  - `--table OWNER.TABLE`: 抽出対象テーブルの指定（複数回指定およびカンマ区切り指定可）
  - `--validate`: 実データを抽出せず、設定構文・DB 接続・対象スキーマ型チェック・識別子検証・チャンク計画（`max_chunks` 上限チェックおよび既存 `config_hash` 照合を含む）・ディスク空き容量を確認し、ホストリソース（CPU・メモリ・出力先ディスク容量）および Oracle メタデータ／`ALL_TABLES` 統計（未収集・権限不足時は `ALL_TAB_COLUMNS` ベースへフォールバック）に基づく `[global]`（`parallelism`・`disk_free_threshold_bytes`・`max_part_bytes`・`max_part_rows`）および対象 `[[tables]]`（`fetch_size`、`chunked` 時の `chunk_width`、`split_key` が `NULLABLE` な場合の参考案内）の推奨値を出力する
  - `--apply-recommendations`: `--validate` と併用時のみ有効（単独指定時は終了コード `1`）。検証通過後に元設定ファイルを `<config>.bak`（既存時は `<config>.bak1`, `<config>.bak2`, ...）へ退避したうえで、`tomlkit` を用いてコメントを保持しつつ推奨値を設定ファイルへアトミック反映する。なお、SQLite 状態 DB に既存の実行履歴（`table_runs`）があるテーブルの `chunk_width` は `config_hash` 保護のため上書きをスキップし、`--reset-table` 案内を警告出力する（`mode`・`split_key`・`split_key_type`・`include_null_chunk` および予約パラメータ `batch_rows`・`max_batch_bytes` は変更しない）
  - `--reset-table OWNER.TABLE`: 指定テーブルの SQLite 状態（`chunk_files` / `chunks` / `table_runs`）、`<出力ルート>/<OWNER>.<TABLE_NAME>/`（`.staging/` 含む）、`<出力ルート>/_manifests/tables/<OWNER>_<TABLE_NAME>.json`、および `<出力ルート>/_manifests/tables/<OWNER>_<TABLE_NAME>.ready.jsonl` のみを削除・初期化し、他テーブルへ影響せず再抽出可能にする
  - `--verify-count`: 全件 `COUNT(*)` 突合を有効化する（テーブル設定 `verify_count = true` でも指定可、デフォルト `false`）
  - `--log-level {DEBUG,INFO,WARN,ERROR}`: ログレベルを上書き指定する
  - `--version`: バージョン（`0.1.0`）を表示して終了する
- なお、CLI 引数構文エラー（`_SpecArgumentParser`）を含むすべての設定・検証系異常終了は終了コード `1` とし、シグナル中断（終了コード `2`）と衝突させない。
- **環境変数（Oracle 接続時必須）**: `ORACLE_USER`、`ORACLE_PASSWORD`（`OracleCredentials.__repr__` およびログ上でマスク）、`ORACLE_DSN`。TOML 設定ファイル内への認証情報キーの埋め込みは拒否される（`ConfigurationError`）。
- **TOML 設定スキーマとデフォルト値（`domain/config.py`, `adapters/outbound/config_loader.py`）**:
  - 単位付きサイズ／件数表記の共通仕様（大文字小文字不問、数値・単位間の任意空白可、小数対応・`Decimal` 演算の整数切り捨て）:
    - **バイトサイズ文字列**（`^\d+(?:\.\d+)?\s*(b|k|kb|kib|m|mb|mib|g|gb|gib|t|tb|tib)$`、1024 進数: `B=1`, `K/KB/KiB=1024`, `M/MB/MiB=1024^2`, `G/GB/GiB=1024^3`, `T/TB/TiB=1024^4`）: `max_batch_bytes`, `max_part_bytes`, `disk_free_threshold_bytes`, `log_max_bytes` で整数と併用可。
    - **行数・件数文字列**（`^\d+(?:\.\d+)?\s*(k|m|g)$`、1000 進数: `K=10^3`, `M=10^6`, `G=10^9`）: `fetch_size`, `batch_rows`, `max_part_rows`, `max_chunks`, および `[[tables]].chunk_width`（`split_key_type = "int"` 時）で整数と併用可。
  - **`[global]`**:
    - `output_dir`: `"/var/lib/oracle2parquet/output"`
    - `state_db_path`: `"/var/lib/oracle2parquet/state.db"`
    - `parallelism`: `1`（許容範囲 `1..4`）
    - `fetch_size`: `10_000`（整数または件数文字列、変換後 `>= 1`）
    - `batch_rows`: `100_000`（整数または件数文字列、変換後 `>= 1`。※予約・未配線: パース／検証および `ExtractTableInput` への引き渡しまで実装済みだが、現行の `ExtractTableUseCase` / `PyArrowParquetWriter` では未使用）
    - `max_batch_bytes`: `67_108_864`（`64 MiB`、整数またはバイトサイズ文字列、変換後 `>= 1`。※予約・未配線: パース／検証済みだが、現行のストリーミング書き出しでは未使用）
    - `max_part_bytes`: `209_715_200`（`200 MiB`、整数またはバイトサイズ文字列、変換後 `>= 1`）
    - `max_part_rows`: `1_000_000`（整数または件数文字列、変換後 `>= 1`）
    - `disk_free_threshold_bytes`: `53_687_091_200`（`50 GiB`、整数またはバイトサイズ文字列、変換後 `>= 0`）
    - `max_chunks`: `10_000`（整数または件数文字列、変換後 `>= 1`）
    - `max_retries`: `3`
    - `retry_backoff_seconds`: `5.0`
    - `log_level`: `"INFO"`
    - `log_file`: `None`（未設定時はファイル出力なし）
    - `log_max_bytes`: `52_428_800`（`50 MiB`、整数またはバイトサイズ文字列、変換後 `>= 0`、`0` 指定でローテーション無効）
    - `log_backup_count`: `5`（`log_max_bytes > 0` 時は `1` 以上必須）
  - **`[[tables]]`**:
    - `owner`（必須）、`table_name`（必須）
    - `alias`（任意。SQL 結合／列参照用の主テーブルエイリアス。省略時は大文字正規化した `table_name`）
    - `enabled`: `true`
    - `mode`: `"full"` | `"chunked"`
    - `split_key`（`chunked` 時必須。主テーブル列、または主テーブルエイリアス修飾 `"ALIAS.COL"`）、`split_key_type`: `"int"` | `"datetime"`（`chunked` 時必須）
    - `chunk_width`（`chunked` 時必須。`int` 型時は正の整数または件数文字列 `K/M/G`、`datetime` 型時は期間文字列 `\d+[dhms]`／整数秒数）
    - `range_start`, `range_end`（`chunked` 専用・任意。naive `datetime`/`date` または `int`）
    - `include_null_chunk`: `false`
    - `verify_count`: `false`
    - `fetch_size`（任意。`[global]` 上書き、整数または件数文字列、変換後 `>= 1`）
    - `batch_rows`（任意。`[global]` 上書き、整数または件数文字列、変換後 `>= 1`。※予約・未配線）
    - `columns`（任意。抽出対象列リスト。要素は `"COL"` / `"ALIAS.COL"` 文字列または `{ source = "...", alias = "..." }` テーブル。省略時は主テーブルの全列）
    - `joins`（任意。構造化結合定義リスト。各要素は `type = "inner" | "left"`, `owner`, `table_name`, `alias`, `on = [{ left = "ALIAS.COL", right = "ALIAS.COL" }]`）
- **通常実行 / Resume**: 設定上の有効テーブル（`enabled = true`、または `--table` 指定テーブル）を抽出し、完了済みチャンク（`completed`）は自動スキップ、`pending` / `failed` チャンクを実行する。`columns`・`joins`・`alias` は `config_hash` に含まれ、変更時は Resume 整合性エラー（終了コード `1`）となる。

### 6.2 抽出モードとチャンク分割

- テーブルごとに以下のモードを選択できること。
  - **非分割モード（`full`）**: 小規模〜中規模テーブル（マスタ等）向け。分割条件なしで抽出する（サイズ／行数超過時はファイルローテーションを適用）。`range_start` / `range_end` はサポートしない（指定時は設定検証エラー・終了コード `1`）。
  - **チャンク分割モード（`chunked`）**: 大規模テーブル向け。テーブルごとに設定指定した分割キー列名（例: 登録日時列、整数連番列）と型（`datetime` / `int`）・チャンク幅に基づき分割する。
- **チャンク計画と永続化**:
  - 全体の抽出範囲（`start`, `end`）は初回計画時に Oracle の `MIN(col)` / `MAX(col)` から算出し、生成したチャンク一覧と初期 `MIN`/`MAX` 値を SQLite に永続化する。Oracle 19c で単一 `SELECT MIN(col), MAX(col)` が `INDEX FULL SCAN (MIN/MAX)` を利用できず低速化するのを避けるため、`MIN(col)` と `MAX(col)` は単一コネクション上で別々の `SELECT` 文として実行する（初回計画時および完了時の整合性検証の双方に適用し、`MIN(col)` が `NULL` を返した場合は `MAX(col)` をスキップして `(None, None)` とする）。Resume 時は再計算せず永続化済み計画をそのまま再利用する（`range_start` / `range_end` 未指定時は全範囲 `[MIN, MAX]` を対象とする）。`joins` が指定されている場合、初回・完了時 `MIN`/`MAX` および `--verify-count` の `COUNT(*)` も同一 `FROM ... JOIN ...` 条件で評価する。
  - **任意の抽出範囲指定（`chunked` モード専用）**: TOML `[[tables]]` にて任意の `range_start` / `range_end` を指定できる。
    - 閉区間セマンティクス（`range_start <= col <= range_end`）とし、片側のみの指定（`range_start` のみ、または `range_end` のみ）および `range_start == range_end` を許可する（`range_start > range_end` は検証エラー・終了コード `1`）。指定時は当該範囲フィルタを適用した状態で初回 `MIN(col)` / `MAX(col)` 取得およびチャンク計画を行う。
    - 分割キー型が `datetime` の場合、`range_start` / `range_end` には日付（date）または日時（datetime）を指定できる。日付のみのリテラルは `00:00:00` として正規化されるため、日末まで含める場合は `2026-01-01T23:59:59` のように時刻を明示する。タイムゾーン付き日時（tz-aware）は拒否し、設定検証エラー（終了コード `1`）とする。
  - 極端な異常値（例: `1900-01-01` や `9999-12-31`）による大量空チャンク生成を防ぐため、設定可能な最大チャンク数上限（`max_chunks`）を超過した場合は `--validate` および実行開始前検証で**明示的エラー（終了コード `1`）**として停止する（極端な異常値を含むテーブルは `full` モードまたは別分割キーを使用する）。
- **チャンク境界ルール**:
  - 更新停止および `NULL` 分離の前提下で、通常チャンクは半開区間 `col >= :start AND col < :end` とし、最終チャンクのみ明示的に最大値包含の `col >= :start AND col <= :end` とする単一ルールに統一する（`9999-12-31` や `INT64_MAX` での終端値加算オーバーフローを防止しつつ、境界の重複・行抜けを防ぐ）。
  - 分割キーに `NULL` が入り得るテーブルでは、設定（`include_null_chunk = true`）により範囲チャンクとは独立した `col IS NULL` 専用チャンクを生成・抽出できること。`IS NULL` チャンクはフルテーブルスキャン負荷を抑えるため、レンジチャンクのワーカープールとは独立した別フェーズで逐次実行する。
- **0 件テーブル・空チャンク・全行 `NULL` テーブルの扱い**:
  - 抽出対象が 0 件のテーブルまたは空チャンク（全行 `NULL` のテーブル／レンジ範囲を含む）では `.parquet` ファイルを生成せず、SQLite およびマニフェスト上に `row_count = 0`・ステータス `completed` として記録する。全行 `NULL` または 0 件により初回 `MIN`/`MAX` がともに `NULL` の場合、完了時 `MIN`/`MAX` も同様に `NULL` であれば一致とみなす。

### 6.3 データ型マッピング（決定論的許可リストルール）

- **事前スキーマ検証**: 抽出開始前に主テーブルおよび `joins` 先テーブルについて `ALL_TAB_COLUMNS` を必ず `OWNER = :owner AND TABLE_NAME = :table_name` で検索し、抽出対象列（`columns` 指定時は指定列のみ、未指定時は主テーブル全列）および `joins` の結合キー・`split_key` について許可リスト外・未存在の列を検証する。許可リスト外の未対応型（`LOB` 型、精度・スケールともに未指定の `NUMBER`、精度またはスケールが `None` の非 `(*, 0)` `NUMBER`、`s < 0` または `s > p` の `NUMBER(p, s)`、`TIMESTAMP(7..9)`、タイムゾーン付き日時型、`BINARY_FLOAT` / `BINARY_DOUBLE` / `RAW` / `LONG` / `INTERVAL`、オブジェクト型・空間型等）が対象カラムに含まれる場合は明示的エラー（`UnsupportedOracleTypeError`、終了コード `1`）で停止すること（`columns` で除外された非抽出列に未対応型が含まれる場合はエラーとしない）。
- **厳密数値取得ルール**: `NUMBER` 型は IEEE 754 `float` を経由せず、10 進数精度を保持したまま取得すること。`int64` マッピング対象（`NUMBER(p, 0)`, `1 <= p <= 18`）は Arrow 構築前に明示的に整数型へ変換する。
- **許可リスト・マッピング定義**:

| Oracle データ型 | Parquet / Arrow 型 | 備考・制約 |
| :--- | :--- | :--- |
| `NUMBER(p, 0)`（`1 <= p <= 18`） | `int64` | 明示的整数変換。桁あふれ時は明示的エラー |
| `NUMBER(p, 0)`（`19 <= p <= 38`） | `decimal128(p, 0)` | `float` 経由禁止 |
| `NUMBER(*, 0)`（`precision=None` かつ `scale=0`） | `decimal128(38, 0)` | Oracle の `INT` / `INTEGER` / `SMALLINT` DDL 相当 |
| `NUMBER(p, s)`（`1 <= s <= p <= 38`） | `decimal128(p, s)` | `s < 0`・`s > p`・`p > 38`・精度／スケール未指定（`(*, 0)` 除く）は `UnsupportedOracleTypeError` |
| `FLOAT` / `FLOAT(p)`（`ALL_TAB_COLUMNS.DATA_TYPE = 'FLOAT'`、`1 <= precision <= 126` または `precision = None`、`scale = None`。`REAL` / `DOUBLE PRECISION` を含む） | `float64`（Parquet `DOUBLE`） | IEEE 754 `float64` 変換時の丸めを許容し、`NaN` / `±Infinity` もそのまま出力する。`precision < 1`・`precision > 126`・`scale != None` は `UnsupportedOracleTypeError` |
| `DATE` / `TIMESTAMP` / `TIMESTAMP(0..6)`（タイムゾーンなし） | `timestamp[us]` | マイクロ秒精度・naive。時刻成分を保持。紀元前日付（`< 0001-01-01`）および tz-aware 値は `PermanentOracleError`、`TIMESTAMP(7..9)` は `UnsupportedOracleTypeError` |
| `VARCHAR2` / `CHAR` / `NVARCHAR2` / `NCHAR` | UTF-8 `string` | 不正文字バイト列（`UnicodeDecodeError`）は暗黙置換せず明示的エラー |
| Oracle `NULL`（空文字 `''` を含む） | Parquet `null` | — |

- `NUMBER`・`DATE`・`TIMESTAMP`・文字列の変換において桁あふれや意図しない丸めは暗黙的に処理せず、明示的エラー（終了コード `1`）とする（`FLOAT` の IEEE 754 `float64` への丸めを除く）。

### 6.4 アトミック出力・ファイルローテーション・ディスク空き容量ガード

- `fetch_size` 単位のストリーミング取得と PyArrow による Parquet（`version="2.6"` / `zstd`）直接書き出しにより、Python 側フェッチバッファを含めたメモリ使用量を目標上限（7.1 項の 8GB 目安）以内に抑え、チャンク間で不要になった Arrow メモリプールを解放する。`max_part_rows` または `max_part_bytes` に到達した時点でパートファイルをローテーションする（※`batch_rows` および `max_batch_bytes` は設定上予約されているが、現行の `ExtractTableUseCase` / `PyArrowParquetWriter` には未配線）。
- 実行中チャンクの出力は `<出力ルート>/<OWNER>.<TABLE_NAME>/.staging/<chunk_id>/<OWNER>_<TABLE_NAME>_<chunk_id>_partNNNNNN.parquet.tmp` へ書き込み、パート確定ごとにフラッシュ・クローズ・フッター行数照合・永続化フラッシュのうえステージング内で `*.parquet` へ改名する。チャンク内の全パートが完了した時点で、親ディレクトリ（`<出力ルート>/<OWNER>.<TABLE_NAME>/`）へ同一ファイルシステム内でアトミック移動（`os.replace`）し、親ディレクトリを `fsync` した後に SQLite 上の当該チャンクを `completed` に更新する。
- **ディスク空き容量ガード**: `os.statvfs` を用い、検証・抽出開始前、各チャンク試行前、および各パートファイルのオープン・書き出し時に出力先ファイルシステムの空き容量を検査する。並列ワーカー数を考慮した必要空き容量（`disk_free_threshold_bytes + parallelism * max_part_bytes`、閾値デフォルト `50 GiB`）を下回った場合は協調停止イベント（`StopCoordinator`）を発火し、全アクティブワーカーのクエリキャンセル・ステージング削除・中断チャンクの `pending` 戻しを行ったうえで安全停止（`DiskSpaceExhaustedError`、終了コード `3`。シグナル終了コード `2` より優先）する。

### 6.5 進捗管理・Resume 整合性・グレースフル停止・クラッシュリカバリ

- ローカル SQLite DB（WAL モード、ファイル権限 `0o600`、`threading.Lock()` による単一ライター直列化、ロック待機タイムアウト設定）の `table_runs`、`chunks`、`chunk_files` テーブルに、テーブル設定ハッシュ、永続化済みチャンク計画、テーブル／チャンクごとの状態（`pending` / `running` / `completed` / `failed`）、出力ファイル一覧（ファイル名・サイズ）、出力件数、エラー詳細を記録する。
- **設定ハッシュガード**: `owner`、テーブル名、抽出モード、分割キー、チャンク幅・境界、`range_start` / `range_end`、`include_null_chunk`、および指定時の `alias` / `columns` / `joins` からテーブルごとの決定論的 SHA-256 設定ハッシュ（`compute_table_config_hash`）を算出し、`--validate` 時および `save_plan`（Resume）時に前回と不一致の場合はデータ重複・欠損防止のため `ConfigHashMismatchError`（終了コード `1`）で停止する。
- **グレースフル停止（`SIGTERM` / `SIGINT`）**: `StopCoordinator` が `SIGINT` / `SIGTERM` を捕捉して停止イベントをセットし、リトライ待機（`SleepBackoff`）を中断するとともに、実行中 Oracle コネクションのクエリキャンセル（`conn.cancel()`、タイムアウト 5 秒超過時は `conn.close()`）を実行する。中断したチャンクの `.staging/<chunk_id>/` および親ディレクトリ側の未確定ファイルを削除し、SQLite 上の当該チャンク状態を `pending` へ戻して終了する（`ExtractionAbortedError` / `KeyboardInterrupt`、終了コード `2`）。
- **クラッシュリカバリ（`SIGKILL` / OOM 復旧）およびリトライ時クリーンアップ**: 次回起動時（`recover_incomplete_chunks`）およびチャンク単位リトライ前に、SQLite 上で `completed` 以外のすべてのチャンク（`pending` / `running` / `failed`）について、`.staging/<chunk_id>/` ディレクトリおよび親ディレクトリ（`<出力ルート>/<OWNER>.<TABLE_NAME>/`）に残存する当該チャンクの未確定パートファイル（`<OWNER>_<TABLE_NAME>_<chunk_id>_part*.parquet`）をすべて削除し、`pending` へ戻してから再実行する。プロモート途中で中断した場合もこの単一不変条件により冪等にロールバックでき、完了済みチャンク（`completed`）はローカル Parquet ファイルが退避・削除済みでも再抽出せずスキップする。

### 6.6 検証用マニフェスト出力・階層化検証・エラー種別・終了コード

- **マニフェスト出力（`contracts/manifest.py`, `application/manifest/internal/table_manifest.py`）**:
  - テーブル完了時に `<出力ルート>/_manifests/tables/<OWNER>_<TABLE_NAME>.json` へ、`table_name`、`config_hash`、`status`、`total_rows`、`chunks[]`、`files[]`、`verification`（`footer_matched`, `min_max_matched`, `verify_count_executed`, `db_count`）、`started_at`、`finished_at` を記録した JSON マニフェストをアトミックに出力する。完了済みチャンクの `.parquet` がローカル退避・削除済みであっても SQLite メタデータからマニフェストを生成できる。
  - 外部の段階的退避プロセスとの連携のため、チャンク完了時に `<出力ルート>/_manifests/tables/<OWNER>_<TABLE_NAME>.ready.jsonl` へ完了通知レコードを追記する。
- **階層化件数・整合性検証**:
  - **常時実行（DB 負荷極小・必須）**:
    1. **出力実ファイル照合**: チャンク確定時（`.staging/<chunk_id>/` からの移動および SQLite `completed` 更新前）に各 Parquet ファイルのフッターメタデータ（`num_rows`）を読み取り、`fetched_rows == output_rows` を検証する。不一致時はリトライせず即時エラー終了（終了コード `1`）とする。
    2. **チャンク計画連続性＋前後 `MIN`/`MAX` 比較（`chunked` モード）**: 計画生成時にチャンク境界の隙間・重複がないことを検証し、初回計画時に SQLite へ永続化した `MIN`/`MAX` とテーブル完了時の `MIN`/`MAX` を比較する。`range_start` / `range_end` が指定されている場合は、初回および完了時の `MIN`/`MAX` ともに同一の範囲フィルタ（`start <= col <= end` 等）のもとで評価する。不一致を検知した場合は更新停止前提の違反とみなし、マニフェストへ記録のうえエラー終了（終了コード `1`）とする（注: 既存行の削除・中間範囲の更新・`NULL` 行の変化は本チェックでは検知不可）。
  - **任意実行（オプトイン・デフォルト OFF）**:
    1. **全件 `COUNT(*)` 突合（`verify_count = true` / `--verify-count`）**: 小規模テーブルや明示指定時のみ実行する。`range_start` / `range_end` が指定されている場合は同一の範囲フィルタを適用して `COUNT(*)` を評価し、さらに `include_null_chunk = true` の場合は `OR col IS NULL` を含めて集計する。不一致時は `RowCountMismatchError`（終了コード `1`）となる。Oracle SE2 上の TB 級テーブルで全件 `COUNT(*)` 突合が必要な場合は、PK または `NOT NULL` 列インデックスによる `INDEX FAST FULL SCAN` の可否を事前に実行計画で確認したうえで、ツール本体と分離した外部検証ステップとして実行する。なお `ALL_TABLES.NUM_ROWS` は統計概算値であり、1 件単位の整合性検証には使用しない。
- **ログ出力**: 標準出力および設定された `log_file` へ進捗・件数・経過時間・エラー詳細を出力し、ログレベル（`DEBUG` / `INFO` / `WARN` / `ERROR`）を TOML `[global].log_level` または `--log-level` で設定できる。`log_file` 指定時かつ `log_max_bytes > 0` の場合はサイズベースでローテーションし、ローカルタイムゾーン日時付きバックアップ `<log_file>.<YYYYMMDDHHMMSS>`（同一秒重複時は `.<連番>`）へ退避して最大 `log_backup_count` 世代を保持する（全世代で機密マスク適用）。
- **ドメインエラー種別（`domain/errors.py`）**:
  - 基底例外 `DomainError` の配下に以下の例外型を定義する:
    - `UnsupportedOracleTypeError`、`InvalidTableNameError`、`ConfigurationError`、`MaxChunksExceededError`、`ConfigHashMismatchError`、`RowCountMismatchError`、`PermanentOracleError`（終了コード `1`）
    - `TransientOracleError`（一時エラー: リトライ対象、上限超過時終了コード `1`）
    - `ExtractionAbortedError`（終了コード `2`）
    - `DiskSpaceExhaustedError`（終了コード `3`）
- **終了コード**:

| 終了コード | 定数名 | 意味 |
| :---: | :--- | :--- |
| `0` | `EXIT_OK` | 指定対象テーブルがすべて正常完了 |
| `1` | `EXIT_ERROR` | CLI 引数エラー（`_SpecArgumentParser`）・設定不備・スキーマ検証エラー・設定ハッシュ不一致・変換エラー・件数不一致・チャンク失敗による異常終了 |
| `2` | `EXIT_SIGNAL` | `SIGTERM` / `SIGINT` によるグレースフル停止 |
| `3` | `EXIT_DISK_FULL` | 出力先ディスク空き容量不足（ディスク空き容量ガード発動）による安全停止 |

---

## 7. 非機能要件・セキュア運用ルール

### 7.1 性能・リソース制御（4 CPU / 16GB RAM 基準）

- 許容移行時間の制約はないため、実行速度よりも処理の安定性とメモリ使用量の抑制（OOM 回避）を優先する。
- デフォルト並列度は **1（設定で 1〜4 調整可能）**、ツール全体のピークメモリ使用目安は **8GB 以内**（目安式: `並列度 × (Python フェッチバッファ + Arrow バッファ + Parquet RowGroup バッファ) <= 8GB`）に収まるよう、テーブル単位で上書き可能な `fetch_size` を設定・調整できる（`batch_rows` / `max_batch_bytes` は予約・未配線であり、現行は `fetch_size` 単位で直接ストリーミング書き出しを行い、チャンク間でメモリプールを解放する）。
- 一時的な DB / ネットワークエラー（`TransientOracleError`: `ORA-03113`/`03114`/`03135`/`12170`/`12514`/`12541`/`01013`、`DPY-4011`/`6005`、`TimeoutError`、`ConnectionError`）に対してのみ、チャンク単位で指数バックオフ（`retry_backoff_seconds * 2**attempt`、最大 `max_retries` 回）による自動リトライを行う。恒久的エラー（`PermanentOracleError`: 例 `ORA-00942`、権限エラー、紀元前日付や tz-aware 日時、型変換・桁あふれエラー等）はリトライせず即時失敗とする。

### 7.2 セキュリティ・標準配置ルール（FHS 準拠・最小権限）

- **実行ユーザー・DB 最小権限**: OS 側は専用の非特権システムユーザー（例: `oracle2parquet`）で実行する。Oracle DB 側も抽出専用の読み取り専用アカウントとし、最小権限（対象テーブルの `SELECT` 権限および `ALL_TAB_COLUMNS` 参照権限のみ）を付与する。
- **通信経路の保護**: `python-oracledb` Thin モードでの TLS/TCPS または Oracle Native Network Encryption（NNE）接続に対応する（`oracle_extractor.py` に `OracleConnectionOptions`（`tcp_connect_timeout`, `call_timeout_ms`, `ssl_server_dn_match`, `wallet_location`, `wallet_password`）が定義されているが、現行の `cli.py` は `OracleThinAdapter` をデフォルト引数で生成するため、TOML / CLI からは未公開・予約状態である。閉域網で平文接続を採用する場合は、第 9 章のリスク受容条件として運用承認を得る）。
- **SQL 識別子検証**: TOML 設定や CLI 引数から受け取るスキーマ名・テーブル名・カラム名・分割キー名は、実行前に Oracle 辞書（`ALL_TAB_COLUMNS`）と照合した許可リストのみを受け入れ、動的 SQL 生成時はダブルクォートで適切にエスケープする。
- **認証情報管理と機密マスク**: DB 認証情報（`ORACLE_USER`, `ORACLE_PASSWORD`, `ORACLE_DSN`）は環境変数または `chmod 600` の専用認証ファイル（`systemd` の `EnvironmentFile=` 等）経由で渡し、TOML 設定ファイルや CLI 引数には一切記載しない。また、ログ・マニフェスト・例外トレースバックへ出力されないようマスク処理を行う。
- **ファイル権限（`umask`）**: 実行時は `umask 027` を適用し、生成される `.parquet` およびマニフェスト JSON ファイルの権限を `640` 相当（グループ読み取り可、その他不可）に制限する。
- **標準配置パス（推奨デフォルト）**:
  - アプリケーション本体: `/opt/oracle2parquet/`
  - 設定ファイル（TOML）: `/etc/oracle2parquet/config.toml`（権限 `640`）
  - 認証ファイル: `/etc/oracle2parquet/credentials.env`（権限 `600`）
  - 進捗管理 SQLite DB: `/var/lib/oracle2parquet/state.db`（ディレクトリ `700` / ファイル `600`。`output/` と別ファイルシステム／別クォータ配置を推奨）
  - 出力ルート: `/var/lib/oracle2parquet/output/`（権限 `750`）
  - ログ出力先: `/var/log/oracle2parquet/`（または `journald` 標準出力連携）

---

## 8. 検討した代替案

| 設計領域 | 採用案 | 検討した代替案 | 却下理由 |
| :--- | :--- | :--- | :--- |
| **抽出エンジン** | `python-oracledb`（Thin モード）+ `pyarrow` | Thick モード（Oracle Instant Client）、Spark + JDBC、DuckDB / ConnectorX | Instant Client は閉域網 RHEL 8 への追加配布・ライセンス管理負荷が高い。Spark/JVM は 16GB RAM 環境でメモリオーバーヘッドが大きい。ConnectorX 等は Oracle 型厳密制御・キャンセル制御・RHEL 8 オフライン wheel 実績の面でリスクがある。 |
| **進捗・状態管理** | ローカル SQLite DB（WAL + 単一ライターロック） | 出力ディレクトリ内のファイルマーカー／マニフェスト単独管理 | 完了済み `.parquet` ファイルを外部退避・ローカル削除する段階的退避運用では、ファイル存在ベースの状態管理は再抽出防止と整合性保証（設定ハッシュ・チャンク計画永続化）を維持できない。 |
| **並列実行モデル** | スレッドプール（デフォルト逐次 1、1〜4 設定可能） | マルチプロセス実行 | マルチプロセスは PyArrow メモリプールがプロセス数倍に膨らみ 8GB 上限を超過しやすく、`SIGTERM` 伝播と SQLite 排他制御も複雑化する。スレッドプールであれば逐次（1）から並列（2〜4）まで同一構成で制御できる。 |
| **チャンク分割方式** | 固定幅キーレンジ分割 + `IS NULL` 専用チャンク | Oracle パーティション / `ROWID` 分割、適応的・分位点ベース分割 | SE2 はパーティション機能非搭載であり、`ROWID` 分割は非標準・検証負荷が高い。適応的分位点分割は事前プローブクエリと計画ロジックが複雑化するため、既存インデックスを活かした固定幅＋`max_chunks` ガードを採用する。 |

---

## 9. リスクと緩和策

| リスク | 影響 | 緩和策 |
| :--- | :--- | :--- |
| **データ偏り（Skew）・異常日付による極端なチャンク数／巨大チャンク** | 異常日付で数百万の空チャンク生成、または特定期間にデータが集中し 1 チャンクが数十 GB に膨らんでディスク空き容量ガード（終了コード `3`）との間で進行不能になる | `--validate` で `max_chunks` 上限超過を事前エラー検知する。異常日付を含むテーブルは `full` モードまたは別分割キーへ切り替える。特定期間への極端な偏りが判明した場合は、詳細設計以降でインデックス境界探索による再分割の導入を検討する。 |
| **`IS NULL` チャンクによる 1TB 級フルテーブルスキャン** | Oracle SE2（Parallel Query なし）上で I/O 負荷が長時間集中する | `IS NULL` チャンクはレンジチャンクのワーカープールとは独立した別フェーズで逐次実行し、事前検証で実行対象であることを明示ログ出力する。 |
| **単一テーブル出力が 500GB ローカルディスクを超過** | テーブル完了前にディスクが枯渇し抽出不能になる | パートローテーション毎のディスク空き容量ガード（安全停止）に加え、完了済みチャンク単位での段階的退避・ローカル削除および完了通知リストをサポートする。 |
| **ワイドテーブル（`VARCHAR2(4000)` 多数等）での OOM** | Python 側フェッチバッファや固定行数バッチが 8GB 目安を超え Linux OOM Killer が発動する | テーブル単位の `fetch_size` / `batch_rows` 上書きとバイト基準の Arrow バッチ／RowGroup 上限を導入し、チャンク間でメモリプールを解放するとともに並列度を 1〜2 に制限する。 |
| **並列ワーカーからの SQLite 書き込み競合・ディスク枯渇連動** | `database is locked` またはディスク満杯による状態記録失敗 | 状態リポジトリの単一ライターロック＋短いトランザクションで直列化し、`state.db` は `output/` と別ファイルシステムまたは別クォータ配置を推奨する。 |
| **ネットワーク障害時のクエリキャンセルハング** | グレースフル停止がタイムアウトせず終了しない | 接続・呼び出しタイムアウトを適切に設定し、キャンセル待ち上限超過時は強制クローズのうえ未完了チャンクを `pending` として終了する。 |
| **閉域網での平文 DB 接続** | 社内ネットワーク上の盗聴リスク | 原則 TLS/TCPS または Oracle NNE を利用。閉域網制約により平文とする場合は運用責任者のリスク受容を前提とする。 |
| **TB 級テーブルでの全件 `COUNT(*)` I/O 負荷と更新停止違反の見逃し** | Oracle SE2 で毎回全件 `COUNT(*)` を実行すると I/O 負荷・実行時間が過大になる一方、省略すると既存行削除や `NULL` 行変化を検知できない | ツール本体は DB 負荷極小の常時チェック（Parquet フッター `num_rows` 照合・計画連続性・前後 `MIN`/`MAX` 比較）を必須とし、全件 `COUNT(*)` は小規模テーブル／明示指定時のみオプトインとする。TB 級テーブルの全件 `COUNT(*)` 突合は `INDEX FAST FULL SCAN` 可否を確認のうえ別検証ステップで実施する。 |

---

## 10. 受け入れ基準（検証の合否条件）

1. **件数整合性（階層化検証）**:
   - **常時チェック**: 全対象テーブルの全チャンクについて、確定前 Parquet フッターの `num_rows` 合計・SQLite 記録件数・出力マニフェスト上の総出力件数が `fetched_rows` と一致（誤差 0 件）し、`chunked` モードではチャンク境界の連続性および抽出前後の `MIN`/`MAX` が一致すること（不一致時は終了コード `1`）。
   - **DB 側件数突合**: テスト／小規模テーブルでは `--verify-count`（`verify_count = true`）により Oracle 側 `COUNT(*)` と一致（誤差 0 件）すること（TB 級テーブルの全件突合が必要な場合は別検証ステップで実施）。
2. **データ型・境界値整合性**: `NUMBER(p, 0)` / `NUMBER(p, s)` / `INTEGER`（厳密数値保持）、`DATE` / `TIMESTAMP(0..6)`（時刻保持および境界日付）、`NULL`（`NULL` を含み得る分割キー列の `IS NULL` 専用チャンクを含む）について、集計値（`SUM` / `MIN` / `MAX`）およびサンプル行突合で値の差異がないこと。
3. **未対応型ガード**: `LOB` 型・精度・スケール未指定 `NUMBER`・`s < 0` / `s > p` の `NUMBER`・`TIMESTAMP(7..9)`・タイムゾーン付き日時型を含むテストテーブルに対して、抽出開始前に終了コード `1` で停止すること。
4. **中断・強制終了からの復旧**: 実行中に `SIGTERM` および `SIGKILL` をそれぞれ発生させ、再実行（Resume）した後に、破損ファイル・`*.parquet.tmp` 残存・`.staging` 残存・レコード重複・欠損がないこと。
5. **設定ハッシュガードおよびテーブル単位リセット**: 中断後に設定を変更して Resume した場合は終了コード `1` で停止し、`--reset-table` 実行後は指定テーブルの既存状態・出力ファイル・テーブルマニフェストのみが初期化され、重複・欠損なく再抽出できること。
6. **ディスク空き容量ガードおよび段階的退避**: 出力先の空き容量が設定閾値を下回る状態を模擬した場合に終了コード `3` で安全停止すること、また完了済みテーブルおよび完了済みチャンクの `.parquet` を削除した状態で全体再実行しても再抽出されず、マニフェストが正しく出力されること。
7. **ファイルサイズ適正化**: 大規模テーブルの出力が複数パートファイルへ分割されており、各チャンク／テーブルの最終パートを除くファイルサイズが設定したローテーションサイズ上限（目標 100MB〜250MB 帯）以下に収まっていること。
