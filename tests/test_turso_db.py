from __future__ import annotations

import io
import json
import os
import urllib.request

import pytest

import turso_db
from local_store import LocalStore


class FakeResponse:
    def __init__(self, payload: dict):
        self._b = json.dumps(payload).encode("utf-8")

    def read(self):
        return self._b

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


def test_normalize_db_url():
    assert turso_db._normalize_db_url("libsql://my-db-org.turso.io") == "https://my-db-org.turso.io/v2/pipeline"
    assert turso_db._normalize_db_url("turso://my-db-org.turso.io/") == "https://my-db-org.turso.io/v2/pipeline"
    assert turso_db._normalize_db_url("https://my-db-org.turso.io") == "https://my-db-org.turso.io/v2/pipeline"
    assert turso_db._normalize_db_url("https://my-db-org.turso.io/v2/pipeline") == "https://my-db-org.turso.io/v2/pipeline"


def test_encode_args_and_decode_rows(monkeypatch):
    captured = {}

    def fake_urlopen(req, timeout=20.0):
        captured["url"] = req.full_url
        captured["auth"] = req.headers.get("Authorization")
        captured["body"] = json.loads(req.data.decode("utf-8"))
        return FakeResponse({
            "results": [
                {
                    "type": "ok",
                    "response": {
                        "type": "execute",
                        "result": {
                            "cols": [{"name": "id"}, {"name": "name"}, {"name": "qty"}],
                            "rows": [
                                [
                                    {"type": "integer", "value": "42"},
                                    {"type": "text", "value": "Paracetamol"},
                                    {"type": "float", "value": 2.5},
                                ]
                            ],
                            "last_insert_rowid": "42",
                            "affected_row_count": 1,
                        },
                    },
                },
                {"type": "ok", "response": {"type": "close"}},
            ]
        })

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    conn = turso_db.connect("libsql://example-db.turso.io", "test-token")
    cur = conn.cursor()
    cur.execute(
        "SELECT * FROM t WHERE a=? AND b=? AND c=? AND d=? AND e=?",
        [None, True, 7, 1.25, b"hi"],
    )
    row = cur.fetchone()
    assert row["id"] == 42
    assert row[1] == "Paracetamol"
    assert row["qty"] == 2.5
    assert dict(row) == {"id": 42, "name": "Paracetamol", "qty": 2.5}
    assert tuple(row) == (42, "Paracetamol", 2.5)
    assert cur.lastrowid == 42
    assert cur.rowcount == 1

    body = captured["body"]
    assert captured["url"] == "https://example-db.turso.io/v2/pipeline"
    assert captured["auth"] == "Bearer test-token"
    args = body["requests"][0]["stmt"]["args"]
    assert args[0] == {"type": "null"}
    assert args[1] == {"type": "integer", "value": "1"}
    assert args[2] == {"type": "integer", "value": "7"}
    assert args[3] == {"type": "float", "value": 1.25}
    assert args[4]["type"] == "blob" and args[4]["base64"] == "aGk="
    # standalone request should include close
    assert body["requests"][-1]["type"] == "close"


def test_error_propagation(monkeypatch):
    def fake_urlopen(req, timeout=20.0):
        return FakeResponse({
            "results": [
                {"type": "error", "error": {"message": "SQLITE_CONSTRAINT: UNIQUE constraint failed"}},
            ]
        })

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    conn = turso_db.connect("https://example.turso.io", "token")
    with pytest.raises(turso_db.IntegrityError):
        conn.execute("INSERT INTO t(id) VALUES (1)")


def test_executescript_skips_local_pragmas_and_splits(monkeypatch):
    bodies = []

    def fake_urlopen(req, timeout=20.0):
        body = json.loads(req.data.decode("utf-8"))
        bodies.append(body)
        # return ok for each execute; include close result when close requested
        results = []
        for r in body["requests"]:
            if r["type"] == "execute":
                results.append({"type":"ok","response":{"type":"execute","result":{"cols":[],"rows":[],"affected_row_count":0,"last_insert_rowid":None}}})
            elif r["type"] == "close":
                results.append({"type":"ok","response":{"type":"close"}})
        return FakeResponse({"results": results, "baton": body.get("baton")})

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    conn = turso_db.connect("https://example.turso.io", "token")
    conn.executescript("PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS t(id INTEGER); INSERT INTO t(id) VALUES(1);")
    # PRAGMA should be skipped, remaining two executed
    executed_sqls = []
    for b in bodies:
        for r in b["requests"]:
            if r.get("type") == "execute":
                executed_sqls.append(r["stmt"]["sql"])
    assert not any("PRAGMA journal_mode" in s.upper() for s in executed_sqls)
    assert any("CREATE TABLE IF NOT EXISTS t" in s for s in executed_sqls)
    assert any("INSERT INTO t(id) VALUES(1)" in s for s in executed_sqls)


def test_last_insert_rowid_int_and_string_parsing(monkeypatch):
    def fake_urlopen(req, timeout=20.0):
        return FakeResponse({
            "results": [
                {"type":"ok","response":{"type":"execute","result":{"cols":[],"rows":[],"last_insert_rowid": 7, "affected_row_count":1}}},
                {"type":"ok","response":{"type":"close"}},
            ]
        })
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    conn = turso_db.connect("https://example.turso.io", "token")
    cur = conn.execute("INSERT INTO t(v) VALUES(1)")
    assert cur.lastrowid == 7
    assert cur.rowcount == 1

def test_local_store_dual_mode_switch(monkeypatch, tmp_path):
    # local mode when env not set
    monkeypatch.delenv("TURSO_DATABASE_URL", raising=False)
    monkeypatch.delenv("TURSO_AUTH_TOKEN", raising=False)
    db = tmp_path / "local.db"
    store = LocalStore(str(db))
    try:
        assert store.use_turso is False
        stats = store.stats()
        assert "catalog_total_count" in stats
    finally:
        store.close()

    # turso mode when env set (mock connect to avoid network; also verify no local file creation)
    monkeypatch.setenv("TURSO_DATABASE_URL", "libsql://example.turso.io")
    monkeypatch.setenv("TURSO_AUTH_TOKEN", "token")
    calls = {"count": 0}
    real_connect = turso_db.connect
    def fake_connect(url=None, auth_token=None, **kwargs):
        calls["count"] += 1
        return real_connect(url="https://example.turso.io", auth_token="token")
    monkeypatch.setattr(turso_db, "connect", fake_connect)
    remote_db_path = tmp_path / "should_not_be_created.db"
    store2 = LocalStore(str(remote_db_path), use_turso=True)
    try:
        assert store2.use_turso is True
        assert calls["count"] == 1
        assert not remote_db_path.exists()
    finally:
        # avoid network close issues
        store2.conn._closed = True
