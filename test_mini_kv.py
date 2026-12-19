import json

import pytest

from cli import main, parse_value
from store import KVStore
from wal import WriteAheadLog


class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_wal_append_replay_and_skips_corrupt_entries(tmp_path):
    wal = WriteAheadLog(tmp_path / "test.wal")

    empty = wal.replay()
    assert empty.entries == []
    assert empty.skipped_corrupt == 0

    wal.append({"op": "set", "key": "a", "value": 1, "expires_at": None})
    wal.append({"op": "delete", "key": "a"})

    with pytest.raises(ValueError, match="Invalid WAL entry"):
        wal.append({"op": "set", "key": "   ", "value": 1})

    with wal.path.open("a", encoding="utf-8") as handle:
        handle.write("\n")
        handle.write("not json at all\n")
        handle.write('{"op": "bogus", "key": "x"}\n')
        handle.write(
            '{"op": "set", "key": "x", "value": 1, "expires_at": true}\n')
        handle.write('{"op": "set", "key": "partial"\n')

    replayed = wal.replay()
    assert len(replayed.entries) == 2
    assert replayed.skipped_corrupt == 4

    before_bytes = wal.path.read_bytes()
    with pytest.raises(ValueError, match="compaction"):
        wal.rewrite([{"op": "set", "key": "", "value": 1}])
    assert wal.path.read_bytes() == before_bytes

    wal.rewrite(
        [{"op": "set", "key": "kept", "value": "ok", "expires_at": None}])
    after = wal.replay()
    assert after.skipped_corrupt == 0
    assert after.entries == [
        {"op": "set", "key": "kept", "value": "ok", "expires_at": None}]


def test_store_crud_deep_copy_and_recovery_across_restarts(tmp_path):
    wal_file = tmp_path / "crud.wal"
    store = KVStore(wal_file)

    store.set("user:1", {"name": "Aarav", "tags": ["py"]})
    store.set("user:2", "Maya")
    store.set("cfg:mode", "dev")

    fetched = store.get("user:1")
    fetched["tags"].append("mutated")
    assert store.get("user:1") == {"name": "Aarav", "tags": ["py"]}

    store.set("user:2", "Maya Nair")
    assert store.delete("cfg:mode") is True
    assert store.delete("cfg:mode") is False
    assert store.exists("user:1") is True
    assert store.exists("cfg:mode") is False
    assert store.keys() == ["user:1", "user:2"]
    assert store.keys(prefix="user:") == ["user:1", "user:2"]

    reopened = KVStore(wal_file)
    assert reopened.get("user:1") == {"name": "Aarav", "tags": ["py"]}
    assert reopened.get("user:2") == "Maya Nair"
    assert reopened.get("cfg:mode") is None

    assert reopened.clear() == 2
    assert reopened.clear() == 0
    assert KVStore(wal_file).keys() == []


def test_store_ttl_expiration_and_non_expiring_overwrite_recovery(tmp_path):
    clock = FakeClock(1000.0)
    wal_file = tmp_path / "ttl.wal"
    store = KVStore(wal_file, clock=clock)

    store.set("perm", "stay")
    store.set("session", "abc", ttl=10)
    assert store.ttl("perm") == -1.0
    assert store.ttl("session") == 10.0

    clock.advance(6.0)
    assert store.ttl("session") == 4.0

    clock.advance(4.0)
    assert store.get("session") is None
    assert store.exists("session") is False
    assert store.ttl("session") is None
    assert store.delete("session") is False

    store.set("swap", "forever")
    store.set("swap", "temp", ttl=5)
    clock.advance(10.0)

    reopened = KVStore(wal_file, clock=clock)
    assert reopened.get("swap") is None
    assert reopened.get("perm") == "stay"


def test_store_validation_and_non_json_value_atomicity(tmp_path):
    store = KVStore(tmp_path / "validate.wal")

    for bad_key in ("", "   "):
        with pytest.raises(ValueError, match="non-empty"):
            store.set(bad_key, "val")
        with pytest.raises(ValueError, match="non-empty"):
            store.get(bad_key)
        with pytest.raises(ValueError, match="non-empty"):
            store.delete(bad_key)
        with pytest.raises(ValueError, match="non-empty"):
            store.exists(bad_key)
        with pytest.raises(ValueError, match="non-empty"):
            store.ttl(bad_key)

    for bad_ttl in (0, -5, True, float("inf"), float("nan")):
        with pytest.raises(ValueError, match="TTL"):
            store.set("k", "v", ttl=bad_ttl)

    size_before = store.wal.size_bytes()
    with pytest.raises(TypeError):
        store.set("bad", {"items": {1, 2}})
    assert store.exists("bad") is False
    assert store.wal.size_bytes() == size_before


def test_store_compaction_reclaims_wal_and_preserves_live_ttls(tmp_path):
    clock = FakeClock(500.0)
    wal_file = tmp_path / "compact.wal"
    store = KVStore(wal_file, clock=clock)

    for i in range(1, 11):
        store.set("counter", i)
    store.set("temp", "gone")
    store.delete("temp")
    store.set("short", "bye", ttl=5)
    store.set("long", "stay", ttl=100)

    clock.advance(10.0)
    summary = store.compact()

    assert summary["keys_kept"] == 2
    assert summary["entries_before"] == 14
    assert summary["entries_after"] == 2
    assert summary["bytes_after"] < summary["bytes_before"]

    info = store.stats()
    assert info["compactions"] == 1
    assert info["key_count"] == 2
    assert info["wal_entries"] == 2

    reopened = KVStore(wal_file, clock=clock)
    assert reopened.get("counter") == 10
    assert reopened.get("long") == "stay"
    assert reopened.ttl("long") == 90.0
    assert reopened.get("short") is None


def test_store_recovers_from_corrupt_trailing_wal_line(tmp_path):
    wal_file = tmp_path / "corrupt.wal"
    store = KVStore(wal_file)
    store.set("a", 1)

    with wal_file.open("a", encoding="utf-8") as handle:
        handle.write('{"op":"set","key":"broken"\n')

    recovered = KVStore(wal_file)
    assert recovered.get("a") == 1
    assert recovered.stats()["skipped_corrupt"] == 1

    recovered.set("b", 2)
    assert KVStore(wal_file).get("b") == 2


def test_parse_value_and_cli_json_commands(tmp_path, capsys):
    assert parse_value("42") == 42
    assert parse_value('{"a": 1}') == {"a": 1}
    assert parse_value("true") is True
    assert parse_value("hello") == "hello"
    assert parse_value("NaN") == "NaN"

    wal = str(tmp_path / "cli_json.wal")

    assert main(
        ["set", "user:1", '{"name": "Aarav"}', "--wal", wal, "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "ok": True,
        "key": "user:1",
        "value": {"name": "Aarav"},
        "ttl": None,
    }

    assert main(["get", "user:1", "--wal", wal, "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "key": "user:1",
        "found": True,
        "value": {"name": "Aarav"},
    }

    assert main(["exists", "user:1", "--wal", wal, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["exists"] is True

    assert main(["ttl", "user:1", "--wal", wal, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["ttl"] == -1.0

    assert main(["set", "user:2", "plain-text", "--ttl",
                "60", "--wal", wal, "--json"]) == 0
    capsys.readouterr()

    assert main(["ttl", "user:2", "--wal", wal, "--json"]) == 0
    ttl_val = json.loads(capsys.readouterr().out)["ttl"]
    assert 0 < ttl_val <= 60

    assert main(["keys", "--prefix", "user:", "--wal", wal, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["keys"] == ["user:1", "user:2"]

    assert main(["stats", "--wal", wal, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["key_count"] == 2

    assert main(["compact", "--wal", wal, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["keys_kept"] == 2

    assert main(["delete", "user:2", "--wal", wal, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["deleted"] is True

    assert main(["clear", "--wal", wal, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["removed"] == 1

    assert main(["set", "bad", "1", "--ttl", "-1", "--wal", wal]) == 1
    assert "TTL" in capsys.readouterr().err


def test_cli_text_mode_and_missing_keys(tmp_path, capsys):
    wal = str(tmp_path / "cli_text.wal")

    assert main(["set", "greeting", "hello", "--wal", wal]) == 0
    assert capsys.readouterr().out.strip() == "OK"

    assert main(["get", "greeting", "--wal", wal]) == 0
    assert capsys.readouterr().out.strip() == "hello"

    assert main(["get", "missing", "--wal", wal]) == 0
    assert capsys.readouterr().out.strip() == "(nil)"

    assert main(["exists", "greeting", "--wal", wal]) == 0
    assert capsys.readouterr().out.strip() == "1"

    assert main(["exists", "missing", "--wal", wal]) == 0
    assert capsys.readouterr().out.strip() == "0"

    assert main(["ttl", "greeting", "--wal", wal]) == 0
    assert capsys.readouterr().out.strip() == "-1 (no expiry)"

    assert main(["ttl", "missing", "--wal", wal]) == 0
    assert capsys.readouterr().out.strip() == "(nil)"

    assert main(["stats", "--wal", wal]) == 0
    assert "key_count: 1" in capsys.readouterr().out

    assert main(["compact", "--wal", wal]) == 0
    assert "Compacted:" in capsys.readouterr().out

    assert main(["delete", "greeting", "--wal", wal]) == 0
    assert capsys.readouterr().out.strip() == "OK (deleted)"

    assert main(["delete", "greeting", "--wal", wal]) == 0
    assert capsys.readouterr().out.strip() == "(not found)"

    assert main(["keys", "--wal", wal]) == 0
    assert capsys.readouterr().out.strip() == "(empty)"

    assert main(["clear", "--wal", wal]) == 0
    assert capsys.readouterr().out.strip() == "Cleared 0 key(s)."


def test_cli_repl_session_commands_and_exit(tmp_path, capsys):
    wal = str(tmp_path / "repl.wal")
    commands = iter(
        [
            "",
            "SET app:mode prod",
            "SET profile '{\"role\": \"dev\"}' EX 30",
            "GET app:mode",
            "GET profile",
            "EXISTS app:mode",
            "TTL profile",
            "KEYS app:",
            "STATS",
            "COMPACT",
            "DEL app:mode",
            "GET app:mode",
            "CLEAR",
            "BADCMD",
            "EXIT",
        ]
    )

    assert main(["repl", "--wal", wal],
                input_fn=lambda _prompt: next(commands)) == 0
    out = capsys.readouterr().out

    for expected in (
        "OK",
        "prod",
        '{"role": "dev"}',
        "1",
        "app:mode",
        "key_count: 2",
        "Compacted:",
        "OK (deleted)",
        "(nil)",
        "Cleared 1 key(s).",
        "Unknown command: BADCMD",
        "Bye.",
    ):
        assert expected in out


def test_cli_repl_handles_eof(tmp_path):
    wal = str(tmp_path / "eof.wal")

    def raise_eof(_prompt: str) -> str:
        raise EOFError()

    assert main(["repl", "--wal", wal], input_fn=raise_eof) == 0
