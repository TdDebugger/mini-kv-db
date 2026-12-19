import argparse
from collections.abc import Callable
import json
import shlex
import sys
from typing import Any

from store import DEFAULT_WAL_PATH, KVStore

_MISSING = object()

_REPL_HELP = (
    "Commands:\n"
    "  SET <key> <value> [TTL|EX <seconds>]  Store a value (JSON or plain text)\n"
    "  GET <key>                             Fetch a value\n"
    "  DEL <key>                             Delete a key\n"
    "  EXISTS <key>                          Check if a key exists (1 or 0)\n"
    "  TTL <key>                             Show remaining TTL seconds\n"
    "  KEYS [prefix]                         List live keys\n"
    "  CLEAR                                 Remove all live keys\n"
    "  COMPACT                               Rewrite WAL to reclaim space\n"
    "  STATS                                 Show key count and WAL metrics\n"
    "  HELP                                  Show this help message\n"
    "  EXIT | QUIT                           Leave the REPL"
)


def _reject_json_constant(token: str) -> None:
    raise ValueError(f"Non-standard JSON constant: {token}")


def parse_value(raw: str) -> Any:
    """Parse valid JSON literals (objects, arrays, numbers, bools, null), else plain text."""
    try:
        return json.loads(raw, parse_constant=_reject_json_constant)
    except (json.JSONDecodeError, ValueError):
        return raw


def format_value(value: Any) -> str:
    """Format a stored value cleanly for terminal display."""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False)


def _add_common_flags(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--wal",
        default=argparse.SUPPRESS,
        help=f"Path to WAL file (default: {DEFAULT_WAL_PATH}).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print structured JSON output.",
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mini-kv-db",
        description="WAL-backed key-value store with TTL expiration and log compaction.",
    )
    parser.add_argument(
        "--wal",
        default=str(DEFAULT_WAL_PATH),
        help=f"Path to WAL file (default: {DEFAULT_WAL_PATH}).",
    )

    subparsers = parser.add_subparsers(dest="command")

    set_parser = subparsers.add_parser(
        "set", help="Set a key to a string or JSON value.")
    set_parser.add_argument("key", help="Non-empty key name.")
    set_parser.add_argument("value", help="Plain text or JSON value.")
    set_parser.add_argument(
        "--ttl",
        type=float,
        default=None,
        help="Optional expiration time in seconds.",
    )
    _add_common_flags(set_parser)

    get_parser = subparsers.add_parser("get", help="Get the value for a key.")
    get_parser.add_argument("key", help="Key name.")
    _add_common_flags(get_parser)

    del_parser = subparsers.add_parser("delete", help="Delete a key.")
    del_parser.add_argument("key", help="Key name.")
    _add_common_flags(del_parser)

    exists_parser = subparsers.add_parser(
        "exists", help="Check whether a key exists.")
    exists_parser.add_argument("key", help="Key name.")
    _add_common_flags(exists_parser)

    ttl_parser = subparsers.add_parser(
        "ttl", help="Get remaining TTL seconds for a key.")
    ttl_parser.add_argument("key", help="Key name.")
    _add_common_flags(ttl_parser)

    keys_parser = subparsers.add_parser("keys", help="List live keys.")
    keys_parser.add_argument(
        "--prefix",
        default="",
        help="Filter keys by prefix.",
    )
    _add_common_flags(keys_parser)

    clear_parser = subparsers.add_parser("clear", help="Remove all live keys.")
    _add_common_flags(clear_parser)

    compact_parser = subparsers.add_parser(
        "compact",
        help="Compact the WAL to drop overwrites, tombstones, and expired keys.",
    )
    _add_common_flags(compact_parser)

    stats_parser = subparsers.add_parser(
        "stats", help="Show store and WAL statistics.")
    _add_common_flags(stats_parser)

    repl_parser = subparsers.add_parser(
        "repl", help="Start an interactive KV shell.")
    repl_parser.add_argument(
        "--wal",
        default=argparse.SUPPRESS,
        help=f"Path to WAL file (default: {DEFAULT_WAL_PATH}).",
    )

    return parser


def _execute_repl_line(store: KVStore, line: str) -> tuple[bool, str | None]:
    """Execute one REPL line and return (should_continue, output_text)."""
    stripped = line.strip()
    if not stripped:
        return True, None

    try:
        parts = shlex.split(stripped)
    except ValueError as exc:
        return True, f"Error: {exc}"

    cmd = parts[0].upper()

    if cmd in ("EXIT", "QUIT"):
        return False, "Bye."

    if cmd == "HELP":
        return True, _REPL_HELP

    if cmd == "SET":
        if len(parts) == 3:
            ttl = None
        elif len(parts) == 5 and parts[3].upper() in ("TTL", "EX"):
            try:
                ttl = float(parts[4])
            except ValueError:
                return True, f"Error: Invalid TTL '{parts[4]}'."
        else:
            return True, "Usage: SET <key> <value> [TTL|EX <seconds>]"

        store.set(parts[1], parse_value(parts[2]), ttl=ttl)
        return True, "OK"

    if cmd == "GET":
        if len(parts) != 2:
            return True, "Usage: GET <key>"
        val = store.get(parts[1], default=_MISSING)
        return True, "(nil)" if val is _MISSING else format_value(val)

    if cmd in ("DEL", "DELETE"):
        if len(parts) != 2:
            return True, "Usage: DEL <key>"
        return True, "OK (deleted)" if store.delete(parts[1]) else "(not found)"

    if cmd == "EXISTS":
        if len(parts) != 2:
            return True, "Usage: EXISTS <key>"
        return True, "1" if store.exists(parts[1]) else "0"

    if cmd == "TTL":
        if len(parts) != 2:
            return True, "Usage: TTL <key>"
        remaining = store.ttl(parts[1])
        if remaining is None:
            return True, "(nil)"
        if remaining == -1.0:
            return True, "-1 (no expiry)"
        return True, f"{remaining:.2f}s"

    if cmd == "KEYS":
        if len(parts) > 2:
            return True, "Usage: KEYS [prefix]"
        prefix = parts[1] if len(parts) == 2 else ""
        keys = store.keys(prefix=prefix)
        return True, "\n".join(keys) if keys else "(empty)"

    if cmd == "CLEAR":
        if len(parts) != 1:
            return True, "Usage: CLEAR"
        return True, f"Cleared {store.clear()} key(s)."

    if cmd == "COMPACT":
        if len(parts) != 1:
            return True, "Usage: COMPACT"
        res = store.compact()
        return (
            True,
            f"Compacted: {res['entries_before']} -> {res['entries_after']} entries "
            f"({res['bytes_before']} -> {res['bytes_after']} bytes, {res['keys_kept']} keys kept).",
        )

    if cmd == "STATS":
        if len(parts) != 1:
            return True, "Usage: STATS"
        info = store.stats()
        return True, "\n".join(f"{k}: {v}" for k, v in info.items())

    return True, f"Unknown command: {parts[0]}. Type HELP for available commands."


def run_repl(
    store: KVStore,
    *,
    input_fn: Callable[[str], str] = input,
) -> int:
    """Run an interactive Redis-style prompt against store."""
    print(f"mini-kv-db REPL (WAL: {store.wal.path})")
    print("Type HELP for commands, EXIT to quit.")

    while True:
        try:
            line = input_fn("kv> ")
        except (EOFError, KeyboardInterrupt):
            print()
            return 0

        try:
            keep_going, message = _execute_repl_line(store, line)
        except Exception as exc:
            print(f"Error: {exc}")
            continue

        if message is not None:
            print(message)
        if not keep_going:
            return 0


def main(
    argv: list[str] | None = None,
    *,
    input_fn: Callable[[str], str] = input,
) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    store = KVStore(args.wal)

    if args.command is None or args.command == "repl":
        return run_repl(store, input_fn=input_fn)

    try:
        if args.command == "set":
            parsed_val = parse_value(args.value)
            store.set(args.key, parsed_val, ttl=args.ttl)
            if args.json:
                print(
                    json.dumps(
                        {"ok": True, "key": args.key,
                            "value": parsed_val, "ttl": args.ttl},
                        ensure_ascii=False,
                    )
                )
            else:
                print("OK")

        elif args.command == "get":
            val = store.get(args.key, default=_MISSING)
            found = val is not _MISSING
            if args.json:
                print(
                    json.dumps(
                        {"key": args.key, "found": found,
                            "value": val if found else None},
                        ensure_ascii=False,
                    )
                )
            else:
                print(format_value(val) if found else "(nil)")

        elif args.command == "delete":
            deleted = store.delete(args.key)
            if args.json:
                print(json.dumps({"key": args.key, "deleted": deleted}))
            else:
                print("OK (deleted)" if deleted else "(not found)")

        elif args.command == "exists":
            present = store.exists(args.key)
            if args.json:
                print(json.dumps({"key": args.key, "exists": present}))
            else:
                print("1" if present else "0")

        elif args.command == "ttl":
            remaining = store.ttl(args.key)
            if args.json:
                print(json.dumps({"key": args.key, "ttl": remaining}))
            elif remaining is None:
                print("(nil)")
            elif remaining == -1.0:
                print("-1 (no expiry)")
            else:
                print(f"{remaining:.2f}s")

        elif args.command == "keys":
            matched = store.keys(prefix=args.prefix)
            if args.json:
                print(json.dumps({"prefix": args.prefix, "keys": matched}))
            else:
                print("\n".join(matched) if matched else "(empty)")

        elif args.command == "clear":
            removed = store.clear()
            if args.json:
                print(json.dumps({"removed": removed}))
            else:
                print(f"Cleared {removed} key(s).")

        elif args.command == "compact":
            result = store.compact()
            if args.json:
                print(json.dumps(result))
            else:
                print(
                    f"Compacted: {result['entries_before']} -> {result['entries_after']} entries "
                    f"({result['bytes_before']} -> {result['bytes_after']} bytes, "
                    f"{result['keys_kept']} keys kept)."
                )

        elif args.command == "stats":
            info = store.stats()
            if args.json:
                print(json.dumps(info))
            else:
                for key, val in info.items():
                    print(f"{key}: {val}")

    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
