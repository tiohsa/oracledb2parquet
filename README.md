# oracle2parquet

Oracle Database 19c から Apache Parquet 形式へデータを一括抽出する汎用 CLI ツール（RHEL 8 / Python 3.11+）。

詳細は [docs/SPEC.md](docs/SPEC.md) および [AGENTS.md](AGENTS.md) を参照してください。

## Verification

```bash
uv run python verification/verify_cli.py
```
