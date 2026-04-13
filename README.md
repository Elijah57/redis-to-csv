# Redis CSV Exporter

Export Redis data to CSV or JSON format while retaining field data types.

## Features

- Export Redis hashes, lists, sets, sorted sets, strings, and streams
- Automatic data type detection (integer, float, boolean, datetime, string)
- Key parsing by delimiter
- Pipeline-based fetching for performance
- CSV or JSON output formats

## Installation

```bash
# From PyPI
uv pip install redis-csv-exporter

# Or from source
uv pip install .
```

## Usage

```bash
# Export hashes to CSV
redis-export --host localhost --port 6379 --pattern "policy:*" -o export.csv

# With authentication
redis-export --host redis.example.com --password secret --pattern "user:*" -o users.csv

# Export as JSON
redis-export --pattern "cache:*" --json --pretty -o cache.json

# Export specific data types
redis-export --pattern "data:*" --data-types hash list -o mixed.csv

# Run without installing
uv run redis-export --pattern "policy:*" -o export.csv
```

## Options

| Option | Description |
|--------|-------------|
| `--host` | Redis host (default: localhost) |
| `--port` | Redis port (default: 6379) |
| `--password` | Redis password |
| `--db` | Redis database number (default: 0) |
| `--ssl` | Use SSL connection |
| `--pattern` | Key pattern to match (required) |
| `--delimiter` | Key delimiter for parsing (default: `:`) |
| `--data-types` | Redis types to export (default: hash) |
| `--no-metadata` | Exclude TTL and exists columns |
| `--json` | Export as JSON instead of CSV |
| `--pretty` | Pretty-print JSON output |
| `--verbose` | Show debug information |

## Development

```bash
# Create virtual environment
uv venv
source .venv/bin/activate

# Install with dev dependencies
uv pip install -e ".[dev]"

# Run tests
uv run pytest

# Lint
uv run ruff check src/
```
