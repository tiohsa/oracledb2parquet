# Stage 7 Resolution Plan (`goldfish_review_report.md`)

- **Target Document**: [SPEC.md](file:///home/glorydays/projects/src/python/oracle2parquet/docs/SPEC.md) (lines 1–174)
- **Source Report**: [critic_report.md](file:///home/glorydays/.gemini/antigravity-cli/brain/5eb74be1-810a-48f4-83c3-40bae08c7dd1/critic_report.md)
- **Summary**: 31 findings evaluated → **31 `PROPOSE FIX`**, **0 `CONTEST`** (all Blockers, Majors, and Nits are technically valid and can be resolved cleanly in a single coherent revision of `docs/SPEC.md`).

---

## Classification & Proposed Fixes

### Blockers (5/5 `PROPOSE FIX`)

| ID | Decision | Proposed Resolution in `docs/SPEC.md` |
| :--- | :--- | :--- |
| **B1** | `PROPOSE FIX` | 新規セクション **「検討した代替案（Alternatives Considered）」** を追加し、(a) 抽出エンジン（`python-oracledb` Thin vs Thick/OCI vs Spark/JDBC vs DuckDB/ConnectorX）、(b) 状態管理（SQLite vs ファイルマーカー単独）、(c) 並列モデル（`ThreadPoolExecutor` vs `ProcessPoolExecutor` vs 逐次）、(d) 分割方式（固定幅レンジ分割 vs 適応・分位点分割 / パーティション・ROWID）の採用・却下理由を明記する。 |
| **B2** | `PROPOSE FIX` | (1) ディスク空き容量ガードを「起動時・チャンク開始前」に加え **各パートファイルのローテーション時／バッチフラッシュ前** に拡張し、並列ワーカー数を考慮した安全マージン（`閾値 + 並列度 × パート上限サイズ`）を適用する。(2) テーブル単位に加え **チャンク単位の段階的退避**（SQLite に完了チャンクのファイルメタデータを保持し、完了済みチャンクの `.parquet` を途中削除してもマニフェスト出力・Resume が破綻しない設計）を明記する。(3) `state.db` は `output/` と別ファイルシステムまたはクォータ分離を推奨配置として明記する。 |
| **B3** | `PROPOSE FIX` | (1) `python-oracledb` の `outputtypehandler` により `NUMBER` 型を `decimal.Decimal` として取得し、IEEE 754 `float` 経由の暗黙丸めを禁止する。(2) 許可リスト形式の型マッピング表を作成し、`NUMBER(p, s)` の `s < 0` / `s > p`、`TIMESTAMP(7..9)`（ナノ秒精度）、`BINARY_FLOAT` / `BINARY_DOUBLE` / `FLOAT` / `RAW` / `LONG` / `INTERVAL`、`LOB`・タイムゾーン付き日時型を事前検証で明示エラー（終了コード `1`）とする。(3) 紀元前日付（`< 0001-01-01`）および不正文字バイト列（`UnicodeDecodeError`）は暗黙置換せず明示エラーとする。 |
| **B4** | `PROPOSE FIX` | 実行中チャンクの未確定ファイルは同一ファイルシステム内のチャンク専用ステージングディレクトリ（`<出力ルート>/<テーブル識別子>/.staging/<チャンクID>/`）へ `*.parquet.tmp` として書き出し、チャンク内全パート完了後に `fsync` を経て親ディレクトリへアトミック移動（プロモート）し SQLite を `completed` に更新する方式へ統一する。これにより `SIGTERM`/`SIGINT`、チャンク単位リトライ、`SIGKILL` 復旧のいずれでも `.staging/<チャンクID>/` の削除のみで未確定パート残存・重複ロードを完全に防止する。 |
| **B5** | `PROPOSE FIX` | 新規セクション **「提案アーキテクチャ（Proposed Architecture）」**（コンポーネント構成、Oracle カーソル → Arrow RecordBatch → ParquetWriter → `.staging` → アトミック移動 → SQLite 単一ライターコミット → マニフェストのデータフロー、`ThreadPoolExecutor` ベースの並列制御、SQLite 単一ライターキュー＋`busy_timeout`、シグナルハンドラから直接 `conn.cancel()` を呼ばず停止イベント経由でキャンセルする安全設計）と **「リスクと緩和策（Risks & Mitigations）」** を追加する。 |

---

### Majors (14/14 `PROPOSE FIX`)

| ID | Decision | Proposed Resolution in `docs/SPEC.md` |
| :--- | :--- | :--- |
| **M1** | `PROPOSE FIX` | 第 1 章を「背景・課題と目的」に改め、RHEL 8（500GB ローカルディスク）・商用ライセンス不可・Oracle 19c SE2 から Snowflake へ約 5TB を一括移行する背景・課題を先に記述してからツール要件を述べる。 |
| **M2** | `PROPOSE FIX` | Dry-run / Validate 時に最大チャンク数上限ガードと異常値（極端な過去・未来日付等）警告を出力する要件を追加する。また `IS NULL` チャンクが Oracle B-tree インデックスを使えずフルスキャンになるコストをリスクとして明記し、他レンジチャンクと並列実行せず単独実行する運用を記載する。 |
| **M3** | `PROPOSE FIX` | 最終チャンクの境界ルールを単一ルールに確定する：通常チャンクは `col >= :start AND col < :end`、最終チャンクのみ明示的に最大値包含の `col >= :start AND col <= :end` とする（`9999-12-31` や `INT64_MAX` での `:end + ε` オーバーフローを回避）。 |
| **M4** | `PROPOSE FIX` | `fetch_size` / `batch_rows` をテーブル単位で上書き可能にし、バイト基準の Arrow バッチ／RowGroup 上限とメモリ見積もり式（`並列度 × (フェッチバッファ + Arrow バッチ + RowGroup バッファ) <= 8GB`）を明記する。 |
| **M5** | `PROPOSE FIX` | 設定ハッシュ入力に `owner`, `table`, `mode`, `columns`, `split_key`, `chunk_width`, `include_null_chunk`, `type_overrides` をすべて含める。初回実行時に確定したチャンク計画（`MIN`/`MAX` 由来境界を含む）を SQLite に永続化し Resume 時はそのまま再利用すること、および Resume 時に `failed` チャンクは再実行対象とし `completed` のみスキップすることを明記する。 |
| **M6** | `PROPOSE FIX` | マニフェスト出力先と命名規則を `.parquet` 退避対象ディレクトリと分離して定義する（テーブル完了時: `<出力ルート>/_manifests/tables/<owner>_<table_name>.json`、実行完了時: `<出力ルート>/_manifests/runs/run_<run_id>.json`）。 |
| **M7** | `PROPOSE FIX` | セキュリティ要件に (1) TLS/TCPS または Oracle Native Network Encryption（NNE）対応（閉域網で平文を使う場合はリスク受容として明記）、(2) Oracle 辞書突合＋ダブルクォートによる SQL 識別子検証、(3) Oracle DB 側の最小権限（対象テーブルの `SELECT` と `ALL_TAB_COLUMNS` 参照のみ）、(4) 出力ファイルの `umask 027`（`0640`）およびログ・トレースバックからの認証情報マスクを追加する。 |
| **M8** | `PROPOSE FIX` | テーブル設定で `owner`（スキーマ名）を必須（または明示デフォルト規定）とし、`ALL_TAB_COLUMNS` 参照時は必ず `OWNER = :owner AND TABLE_NAME = :table_name` で絞り込む。出力ディレクトリも `<owner>.<table_name>` としてスキーマ間衝突を防ぐ。 |
| **M9** | `PROPOSE FIX` | 受け入れ基準 #6 の論理反転を修正：`空き容量閾値を模擬超過させた場合に` → `出力先の空き容量が設定閾値を下回る状態を模擬した場合に`。 |
| **M10** | `PROPOSE FIX` | `SIGTERM` / `SIGINT` 時の状態遷移を明示：`.staging/<チャンクID>/` の未確定ファイルを削除し、実行中だったチャンクの SQLite 状態を `pending` へ戻して終了コード `2` で終了する。 |
| **M11** | `PROPOSE FIX` | 5.4 項の二重比較表現を修正：`設定閾値（デフォルト例: 50GB 未満）を下回った場合` → `設定閾値（デフォルト: 50GB）を下回った場合`。 |
| **M12** | `PROPOSE FIX` | 6.1 項の `メモリ安全性` を `メモリ使用量の抑制（OOM 回避）` に修正する。 |
| **M13** | `PROPOSE FIX` | 用語を文書全体で統一：`未対応型`、`グレースフル停止`（終了コード `2`）と `安全停止`（終了コード `3`）、`ディスク空き容量ガード`、`設定ハッシュガード`。 |
| **M14** | `PROPOSE FIX` | 根拠未記載・過剰主張の 3 箇所を校正：L58（Thin モード接続可能であることを前提条件として記載）、L103（更新停止と NULL 分離の前提下での境界重複・欠損防止に限定）、L121（メモリ消費「一定」→「8GB 上限内に抑制」）。 |

---

### Nits (12/12 `PROPOSE FIX`)

| ID | Decision | Proposed Resolution in `docs/SPEC.md` |
| :--- | :--- | :--- |
| **N1** | `PROPOSE FIX` | CLI 引数構文エラー（`argparse` デフォルト終了コード `2`）を明示的に終了コード `1` へマップし、終了コード `2`（シグナル中断）との衝突を防止する。 |
| **N2** | `PROPOSE FIX` | パート連番を 6 桁ゼロ埋め（`part<6桁連番>`）へ拡張し、ローテーション条件を「設定行数上限または RowGroup フラッシュ後に観測した圧縮済み出力サイズ上限（いずれか先に到達した条件）」と明記する。 |
| **N3** | `PROPOSE FIX` | 0 件テーブル／空チャンク時の挙動を明記：`.parquet` ファイルは生成せず、SQLite およびマニフェスト上に `row_count = 0`・`completed` として記録する。 |
| **N4** | `PROPOSE FIX` | アトミック移動および SQLite `completed` 更新前にファイル・親ディレクトリの `fsync` を実施すること、およびリトライ対象エラー（一時的ネットワーク障害・`ORA-03113`/`ORA-03114` 等）と非リトライ対象エラー（`ORA-00942`・型変換エラー等）の分類を明記する。 |
| **N5** | `PROPOSE FIX` | 5.1 項の事前検証操作に CLI フラグ（`--validate`）を明記し、他操作と形式を揃える。 |
| **N6** | `PROPOSE FIX` | 3.2 項のインデックス前提を「登録日時列等の設定された分割キー列」へ一般化し、受け入れ基準 #2 の `data_seq_no` ハードコードを汎用表現へ改める。 |
| **N7** | `PROPOSE FIX` | 一時ファイル表記を `*.parquet.tmp` に統一し、データ型マッピングと終了コード定義を Markdown テーブル形式へ整形する。 |
| **N8** | `PROPOSE FIX` | 版数を `v1.3（レビュー反映版）` へ更新する。 |
| **N9–N12** | `PROPOSE FIX` | L10 の主語・動作場所の曖昧さ解消（`RHEL 8 上で動作し、Oracle 19c から抽出`）、L12 の助数詞統一（`約 5 テーブル`）、曖昧な副詞・カタカナ表現の具体化、`タイムゾーン付き日時型`・`段階的退避` の表記統一を行う。 |

---

## Note on Stage 5 / 6 Cross-Cutting Improvements Included
- `<チャンクID>` の命名規則（`full` は `full`、`IS NULL` は `null`、レンジチャンクは `c<6桁連番>`）を 4 章に明記（Stage 6 Nit 5 対応）。
- 全体範囲境界（`start`/`end`）が初回計画時に Oracle の `MIN`/`MAX`（または設定明示値）から決定され SQLite に永続化されることを明記（Stage 6 Major 1 対応）。
