#!/usr/bin/env python3
"""
Redis to CSV Exporter

Exports Redis data (hashes, lists, sets, strings, sorted sets, streams) to CSV format
while retaining field data types.
"""

import argparse
import csv
import io
import json
import sys
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Any

import redis


class RedisType(Enum):
    STRING = "string"
    HASH = "hash"
    LIST = "list"
    SET = "set"
    ZSET = "zset"
    STREAM = "stream"


@dataclass
class RedisConnection:
    host: str = "localhost"
    port: int = 6379
    password: str | None = None
    db: int = 0
    ssl: bool = False
    socket_timeout: int = 30
    socket_connect_timeout: int = 30

    def to_redis_client(self) -> redis.Redis:
        return redis.Redis(
            host=self.host,
            port=self.port,
            password=self.password,
            db=self.db,
            ssl=self.ssl,
            socket_timeout=self.socket_timeout,
            socket_connect_timeout=self.socket_connect_timeout,
            decode_responses=True,
        )


@dataclass
class ExportOptions:
    pattern: str
    delimiter: str = ":"
    output_file: str | None = None
    include_metadata: bool = True
    data_types: list[str] = field(default_factory=lambda: ["hash"])
    max_items: int | None = None
    json_pretty: bool = False


def detect_redis_type(r: redis.Redis, key: str) -> RedisType | None:
    type_str = r.type(key)
    if isinstance(type_str, bytes):
        type_str = type_str.decode("utf-8")
    type_map = {
        "string": RedisType.STRING,
        "hash": RedisType.HASH,
        "list": RedisType.LIST,
        "set": RedisType.SET,
        "zset": RedisType.ZSET,
        "stream": RedisType.STREAM,
    }
    return type_map.get(type_str)


def parse_key_parts(key: str, delimiter: str) -> dict[str, str]:
    parts = key.split(delimiter)
    result = {}
    for i, part in enumerate(parts):
        result[f"part_{i}"] = part
    return result


def extract_hash_data(r: redis.Redis, key: str) -> dict[str, Any]:
    return r.hgetall(key)


def extract_list_data(r: redis.Redis, key: str) -> list[str]:
    return r.lrange(key, 0, -1)


def extract_set_data(r: redis.Redis, key: str) -> list[str]:
    return list(r.smembers(key))


def extract_zset_data(r: redis.Redis, key: str) -> list[tuple[str, float]]:
    return r.zrange(key, 0, -1, withscores=True)


def extract_string_data(r: redis.Redis, key: str) -> str | None:
    return r.get(key)


def extract_stream_data(r: redis.Redis, key: str) -> list[dict]:
    entries = r.xrange(key)
    result = []
    for entry_id, data in entries:
        entry = {"entry_id": entry_id, **data}
        result.append(entry)
    return result


def detect_value_type(value: str) -> str:
    if value is None:
        return "null"
    if value.lower() == "true" or value.lower() == "false":
        return "boolean"
    try:
        if "." in value:
            float(value)
            return "float"
        int(value)
        return "integer"
    except ValueError:
        pass
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return "datetime"
    except ValueError:
        pass
    return "string"


def format_value_for_csv(value: Any, value_type: str, json_pretty: bool = False) -> str:
    if value is None:
        return ""
    if isinstance(value, (list, dict)):
        if json_pretty:
            return json.dumps(value, indent=2, default=str)
        return json.dumps(value, default=str)
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    return str(value)


def export_to_csv(
    r: redis.Redis,
    options: ExportOptions,
    verbose: bool = False,
) -> str:
    data_types_filter = [t.lower() for t in options.data_types]

    if verbose:
        print(f"[DEBUG] Starting scan for pattern: {options.pattern}", file=sys.stderr)

    all_keys = []
    cursor = 0
    while True:
        cursor, keys = r.scan(cursor, match=options.pattern, count=1000)
        all_keys.extend(keys)
        if cursor == 0:
            break
        if options.max_items and len(all_keys) >= options.max_items:
            all_keys = all_keys[: options.max_items]
            break

    if verbose:
        print(f"[DEBUG] Found {len(all_keys)} keys matching pattern", file=sys.stderr)
        print(f"[DEBUG] Filtered data types: {data_types_filter}", file=sys.stderr)

    if not all_keys:
        if verbose:
            print("[DEBUG] No keys found matching pattern", file=sys.stderr)
        return ""

    records = []
    all_field_names = set()

    if verbose:
        print(
            f"[DEBUG] Processing {len(all_keys)} records using pipeline...",
            file=sys.stderr,
        )

    pipe = r.pipeline(transaction=False)
    for key in all_keys:
        pipe.type(key)
        if options.include_metadata:
            pipe.ttl(key)
    type_ttl_results = pipe.execute()

    type_results = []
    ttl_results = []
    for i, result in enumerate(type_ttl_results):
        if options.include_metadata:
            if i % 2 == 0:
                type_results.append(result)
            else:
                ttl_results.append(result)
        else:
            type_results.append(result)

    if verbose:
        print(f"[DEBUG] Fetched type info, now fetching data...", file=sys.stderr)

    pipe = r.pipeline(transaction=False)
    for i, type_result in enumerate(type_results):
        t = type_result
        if isinstance(t, bytes):
            t = t.decode("utf-8")
        if t == "hash":
            pipe.hgetall(all_keys[i])
        elif t == "list":
            pipe.lrange(all_keys[i], 0, -1)
        elif t == "set":
            pipe.smembers(all_keys[i])
        elif t == "zset":
            pipe.zrange(all_keys[i], 0, -1, withscores=True)
        elif t == "string":
            pipe.get(all_keys[i])
        elif t == "stream":
            pipe.xrange(all_keys[i])
    data_results = pipe.execute()

    if verbose:
        print(f"[DEBUG] Building records...", file=sys.stderr)

    type_map = {
        "string": RedisType.STRING,
        "hash": RedisType.HASH,
        "list": RedisType.LIST,
        "set": RedisType.SET,
        "zset": RedisType.ZSET,
        "stream": RedisType.STREAM,
    }

    for i, key in enumerate(all_keys):
        t = type_results[i]
        if isinstance(t, bytes):
            t = t.decode("utf-8")

        redis_type = type_map.get(t)
        if not redis_type:
            continue

        type_name = redis_type.value
        if data_types_filter and type_name not in data_types_filter:
            continue

        key_parts = parse_key_parts(key, options.delimiter)

        record = {
            "_key": key,
            "_redis_type": type_name,
        }

        if options.include_metadata and i < len(ttl_results):
            record["_ttl"] = ttl_results[i] if ttl_results[i] is not None else -1
            record["_exists"] = True

        record.update(key_parts)

        data = data_results[i]

        if redis_type == RedisType.HASH:
            if data:
                for field_name, value in data.items():
                    all_field_names.add(field_name)
                    record[f"field_{field_name}"] = value
                    record[f"field_type_{field_name}"] = detect_value_type(value)

        elif redis_type == RedisType.LIST:
            record["_list_length"] = len(data) if data else 0
            for j, item in enumerate(data or []):
                record[f"list_item_{j}"] = item
                record[f"list_item_type_{j}"] = detect_value_type(item)

        elif redis_type == RedisType.SET:
            record["_set_size"] = len(data) if data else 0
            for j, item in enumerate(sorted(data or [])):
                record[f"set_item_{j}"] = item
                record[f"set_item_type_{j}"] = detect_value_type(item)

        elif redis_type == RedisType.ZSET:
            record["_zset_size"] = len(data) if data else 0
            for j, (member, score) in enumerate(data or []):
                record[f"zset_member_{j}"] = member
                record[f"zset_score_{j}"] = score

        elif redis_type == RedisType.STRING:
            record["_value"] = data
            record["_value_type"] = detect_value_type(data) if data else "null"

        elif redis_type == RedisType.STREAM:
            record["_stream_length"] = len(data) if data else 0
            for j, (entry_id, entry_data) in enumerate(data or []):
                record[f"stream_entry_id_{j}"] = entry_id
                for field_name, value in entry_data.items():
                    all_field_names.add(f"{field_name}_{j}")
                    record[f"stream_{field_name}_{j}"] = value

        records.append(record)

    if not records:
        return ""

    fieldnames = []
    base_fields = ["_key", "_redis_type"]
    if options.include_metadata:
        base_fields.extend(["_ttl", "_exists"])
    base_fields.extend([f"part_{i}" for i in range(10)])
    fieldnames.extend(base_fields)

    type_specific_fields = set()
    for record in records:
        for key in record.keys():
            if key not in fieldnames and key not in base_fields:
                type_specific_fields.add(key)

    fieldnames.extend(sorted(type_specific_fields))

    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=fieldnames, extrasaction="ignore")
    writer.writeheader()

    for record in records:
        formatted_record = {}
        for key, value in record.items():
            if key.startswith("_value") and key != "_key" and key != "_redis_type":
                value_type = record.get("_value_type", "string")
                formatted_record[key] = format_value_for_csv(
                    value, value_type, options.json_pretty
                )
            elif key.startswith("field_") and not key.startswith("field_type_"):
                field_type_key = f"field_type_{key.split('_', 1)[1]}"
                value_type = record.get(field_type_key, "string")
                formatted_record[key] = format_value_for_csv(
                    value, value_type, options.json_pretty
                )
            else:
                formatted_record[key] = value
        writer.writerow(formatted_record)

    return output.getvalue()


def export_to_json(
    r: redis.Redis,
    options: ExportOptions,
    verbose: bool = False,
) -> str:
    data_types_filter = [t.lower() for t in options.data_types]

    if verbose:
        print(f"[DEBUG] Starting scan for pattern: {options.pattern}", file=sys.stderr)

    all_keys = []
    cursor = 0
    while True:
        cursor, keys = r.scan(cursor, match=options.pattern, count=1000)
        all_keys.extend(keys)
        if cursor == 0:
            break
        if options.max_items and len(all_keys) >= options.max_items:
            all_keys = all_keys[: options.max_items]
            break

    if verbose:
        print(f"[DEBUG] Found {len(all_keys)} keys matching pattern", file=sys.stderr)
        print(f"[DEBUG] Filtered data types: {data_types_filter}", file=sys.stderr)

    if not all_keys:
        if verbose:
            print("[DEBUG] No keys found matching pattern", file=sys.stderr)
        return "[]"

    if verbose:
        print(
            f"[DEBUG] Processing {len(all_keys)} records using pipeline...",
            file=sys.stderr,
        )

    pipe = r.pipeline(transaction=False)
    for key in all_keys:
        pipe.type(key)
        if options.include_metadata:
            pipe.ttl(key)
    type_ttl_results = pipe.execute()

    type_results = []
    ttl_results = []
    for i, result in enumerate(type_ttl_results):
        if options.include_metadata:
            if i % 2 == 0:
                type_results.append(result)
            else:
                ttl_results.append(result)
        else:
            type_results.append(result)

    if verbose:
        print(f"[DEBUG] Fetched type info, now fetching data...", file=sys.stderr)

    pipe = r.pipeline(transaction=False)
    for i, type_result in enumerate(type_results):
        t = type_result
        if isinstance(t, bytes):
            t = t.decode("utf-8")
        if t == "hash":
            pipe.hgetall(all_keys[i])
        elif t == "list":
            pipe.lrange(all_keys[i], 0, -1)
        elif t == "set":
            pipe.smembers(all_keys[i])
        elif t == "zset":
            pipe.zrange(all_keys[i], 0, -1, withscores=True)
        elif t == "string":
            pipe.get(all_keys[i])
        elif t == "stream":
            pipe.xrange(all_keys[i])
    data_results = pipe.execute()

    if verbose:
        print(f"[DEBUG] Building records...", file=sys.stderr)

    type_map = {
        "string": RedisType.STRING,
        "hash": RedisType.HASH,
        "list": RedisType.LIST,
        "set": RedisType.SET,
        "zset": RedisType.ZSET,
        "stream": RedisType.STREAM,
    }

    records = []

    for i, key in enumerate(all_keys):
        t = type_results[i]
        if isinstance(t, bytes):
            t = t.decode("utf-8")

        redis_type = type_map.get(t)
        if not redis_type:
            continue

        type_name = redis_type.value
        if data_types_filter and type_name not in data_types_filter:
            continue

        key_parts = parse_key_parts(key, options.delimiter)

        record = {
            "key": key,
            "type": type_name,
            "metadata": {},
            "key_parts": key_parts,
        }

        if options.include_metadata and i < len(ttl_results):
            record["metadata"] = {
                "ttl": ttl_results[i] if ttl_results[i] is not None else -1,
                "exists": True,
            }

        data = data_results[i]

        if redis_type == RedisType.HASH:
            record["data"] = {}
            for field_name, value in (data or {}).items():
                record["data"][field_name] = {
                    "value": value,
                    "type": detect_value_type(value),
                }

        elif redis_type == RedisType.LIST:
            record["data"] = {
                "length": len(data) if data else 0,
                "items": [
                    {"value": item, "index": j, "type": detect_value_type(item)}
                    for j, item in enumerate(data or [])
                ],
            }

        elif redis_type == RedisType.SET:
            record["data"] = {
                "size": len(data) if data else 0,
                "members": [
                    {"value": item, "type": detect_value_type(item)}
                    for item in sorted(data or [])
                ],
            }

        elif redis_type == RedisType.ZSET:
            record["data"] = {
                "size": len(data) if data else 0,
                "members": [
                    {"member": member, "score": score} for member, score in (data or [])
                ],
            }

        elif redis_type == RedisType.STRING:
            record["data"] = {
                "value": data,
                "type": detect_value_type(data) if data else "null",
            }

        elif redis_type == RedisType.STREAM:
            record["data"] = {
                "length": len(data) if data else 0,
                "entries": [
                    {"id": entry_id, **fields} for entry_id, fields in (data or [])
                ],
            }

        records.append(record)

    if options.json_pretty:
        return json.dumps(records, indent=2, default=str)
    return json.dumps(records, default=str)


def main():
    parser = argparse.ArgumentParser(
        description="Export Redis data to CSV or JSON format",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s --host localhost --port 6379 --pattern "policy:*" --output export.csv
  %(prog)s --host redis.example.com --password secret --pattern "user:*" --delimiter ":"
  %(prog)s --pattern "cache:*" --data-types hash list --json --pretty
        """,
    )

    parser.add_argument(
        "--host", default="localhost", help="Redis host (default: localhost)"
    )
    parser.add_argument(
        "--port", type=int, default=6379, help="Redis port (default: 6379)"
    )
    parser.add_argument("--password", help="Redis password")
    parser.add_argument(
        "--db", type=int, default=0, help="Redis database number (default: 0)"
    )
    parser.add_argument("--ssl", action="store_true", help="Use SSL connection")
    parser.add_argument(
        "--socket-timeout", type=int, default=30, help="Socket timeout in seconds"
    )

    parser.add_argument(
        "--pattern", required=True, help="Redis key pattern to match (e.g., 'policy:*')"
    )
    parser.add_argument(
        "--delimiter",
        default=":",
        help="Delimiter for parsing key parts (default: ':')",
    )
    parser.add_argument("--output", "-o", help="Output file path (default: stdout)")
    parser.add_argument(
        "--max-items", type=int, help="Maximum number of keys to export"
    )

    parser.add_argument(
        "--data-types",
        nargs="+",
        default=["hash"],
        choices=["string", "hash", "list", "set", "zset", "stream"],
        help="Redis data types to export (default: hash)",
    )
    parser.add_argument(
        "--no-metadata",
        action="store_true",
        help="Exclude metadata columns (TTL, exists)",
    )

    parser.add_argument(
        "--json", action="store_true", help="Export as JSON instead of CSV"
    )
    parser.add_argument(
        "--pretty", action="store_true", help="Pretty-print JSON output"
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true", help="Show debug information"
    )

    args = parser.parse_args()

    try:
        conn = RedisConnection(
            host=args.host,
            port=args.port,
            password=args.password,
            db=args.db,
            ssl=args.ssl,
            socket_timeout=args.socket_timeout,
        )
        r = conn.to_redis_client()
        r.ping()
        if args.verbose:
            info = r.info()
            print(
                f"[DEBUG] Connected to Redis {info.get('redis_version', '?')}",
                file=sys.stderr,
            )
            print(f"[DEBUG] Pattern: {args.pattern}", file=sys.stderr)
            print(f"[DEBUG] Data types: {args.data_types}", file=sys.stderr)
    except redis.ConnectionError as e:
        print(f"Error: Failed to connect to Redis: {e}", file=sys.stderr)
        sys.exit(1)

    options = ExportOptions(
        pattern=args.pattern,
        delimiter=args.delimiter,
        output_file=args.output,
        include_metadata=not args.no_metadata,
        data_types=args.data_types,
        max_items=args.max_items,
        json_pretty=args.pretty,
    )

    try:
        if args.json:
            output = export_to_json(r, options, verbose=args.verbose)
        else:
            output = export_to_csv(r, options, verbose=args.verbose)

        if args.output:
            Path(args.output).write_text(output)
            print(f"Exported to {args.output}")
        else:
            print(output)

    except redis.RedisError as e:
        print(f"Error: Redis error during export: {e}", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
