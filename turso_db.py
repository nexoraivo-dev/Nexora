from __future__ import annotations

import base64
import json
import math
import os
import threading
import urllib.error
import urllib.request
from typing import Any, Iterator, Sequence

# Lightweight sqlite3-like exceptions
class Error(Exception):
    pass

class DatabaseError(Error):
    pass

class IntegrityError(DatabaseError):
    pass


def _is_turso_configured() -> bool:
    return bool((os.getenv("TURSO_DATABASE_URL") or "").strip() and (os.getenv("TURSO_AUTH_TOKEN") or "").strip())


def _normalize_db_url(url: str) -> str:
    u = (url or "").strip()
    if not u:
        raise ValueError("TURSO_DATABASE_URL is required")
    # Accept libsql://, turso://, sqlite+libsql://, https://
    for prefix in ("libsql://", "turso://", "sqlite+libsql://"):
        if u.startswith(prefix):
            u = "https://" + u[len(prefix):]
            break
    if u.startswith("http://"):
        # keep as-is only if explicitly http (unlikely); prefer https but don't break
        pass
    elif not u.startswith("https://"):
        # assume hostname
        u = "https://" + u.lstrip("/")
    u = u.rstrip("/")
    # If user gave full pipeline path, keep it
    if u.endswith("/v2/pipeline"):
        return u
    return u + "/v2/pipeline"


def _encode_arg(v: Any) -> dict[str, Any]:
    if v is None:
        return {"type": "null"}
    if isinstance(v, bool):
        return {"type": "integer", "value": "1" if v else "0"}
    if isinstance(v, int):
        return {"type": "integer", "value": str(v)}
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            raise ValueError("NaN/Inf floats are not supported")
        # Preserve integer-valued floats? keep as float
        return {"type": "float", "value": v}
    if isinstance(v, (bytes, bytearray)):
        return {"type": "blob", "base64": base64.b64encode(bytes(v)).decode("ascii")}
    # Fallback to text (strings, Decimal-as-str etc.)
    return {"type": "text", "value": str(v)}


def _decode_value(v: Any) -> Any:
    if v is None:
        return None
    if not isinstance(v, dict):
        return v
    t = v.get("type")
    if t == "null":
        return None
    if t == "integer":
        raw = v.get("value")
        if raw is None:
            return None
        # Turso may return integer as string or number
        try:
            return int(raw)
        except Exception:
            return int(str(raw))
    if t == "float":
        raw = v.get("value")
        if raw is None:
            return None
        return float(raw)
    if t == "text":
        return v.get("value")
    if t == "blob":
        b64 = v.get("base64") or v.get("value") or ""
        return base64.b64decode(b64)
    # unknown type - best effort
    if "value" in v:
        return v.get("value")
    return v


class TursoRow:
    """Row supporting both index and column-name access, like sqlite3.Row."""
    __slots__ = ("_cols", "_values", "_map")

    def __init__(self, cols: list[str], values: list[Any]):
        self._cols = list(cols)
        self._values = list(values)
        self._map = {name: i for i, name in enumerate(self._cols)}

    def __getitem__(self, key: int | str):
        if isinstance(key, int):
            return self._values[key]
        if isinstance(key, str):
            # exact first, then case-insensitive fallback
            idx = self._map.get(key)
            if idx is None:
                lower = key.lower()
                for name, i in self._map.items():
                    if name.lower() == lower:
                        idx = i
                        break
            if idx is None:
                raise KeyError(key)
            return self._values[idx]
        raise TypeError(f"Invalid row index type: {type(key)!r}")

    def __iter__(self) -> Iterator[Any]:
        return iter(self._values)

    def __len__(self) -> int:
        return len(self._values)

    def keys(self) -> list[str]:
        return list(self._cols)

    def __repr__(self) -> str:
        return f"TursoRow({dict(zip(self._cols, self._values))!r})"


def _split_sql_statements(script: str) -> list[str]:
    """Split SQL script on semicolons outside single quotes/double quotes/brackets/comments."""
    stmts: list[str] = []
    buf: list[str] = []
    i = 0
    n = len(script)
    in_single = False
    in_double = False
    in_line_comment = False
    in_block_comment = False
    while i < n:
        ch = script[i]
        nxt = script[i + 1] if i + 1 < n else ""
        if in_line_comment:
            if ch == "\n":
                in_line_comment = False
                buf.append(ch)
            # else skip
            i += 1
            continue
        if in_block_comment:
            if ch == "*" and nxt == "/":
                in_block_comment = False
                i += 2
                continue
            i += 1
            continue
        if in_single:
            buf.append(ch)
            if ch == "'" :
                # escaped '' inside single-quoted string
                if nxt == "'":
                    buf.append(nxt)
                    i += 2
                    continue
                in_single = False
            i += 1
            continue
        if in_double:
            buf.append(ch)
            if ch == '"':
                if nxt == '"':
                    buf.append(nxt)
                    i += 2
                    continue
                in_double = False
            i += 1
            continue
        # normal mode
        if ch == "-" and nxt == "-":
            in_line_comment = True
            i += 2
            continue
        if ch == "/" and nxt == "*":
            in_block_comment = True
            i += 2
            continue
        if ch == "'":
            in_single = True
            buf.append(ch)
            i += 1
            continue
        if ch == '"':
            in_double = True
            buf.append(ch)
            i += 1
            continue
        if ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                stmts.append(stmt)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts


_LOCAL_PRAGMA_PREFIXES = (
    "pragma journal_mode",
    "pragma synchronous",
    "pragma busy_timeout",
    "pragma temp_store",
    "pragma foreign_keys",
    "pragma mmap_size",
    "pragma cache_size",
    "pragma wal_checkpoint",
)


def _should_skip_sql(sql: str) -> bool:
    s = (sql or "").strip().lower()
    if not s:
        return True
    for p in _LOCAL_PRAGMA_PREFIXES:
        if s.startswith(p):
            return True
    # Skip FTS5 virtual table creation/rebuild probes used for local detection; Turso can handle FTS5 but
    # we avoid heavy/index-rebuild operations during app runtime in cloud mode.
    if s.startswith("create virtual table") and "using fts5" in s:
        return True
    if "insert into medicine_fts(medicine_fts) values('rebuild')" in s:
        return True
    if "insert into medicine_trigram(medicine_trigram) values('rebuild')" in s:
        return True
    return False


class TursoCursor:
    def __init__(self, conn: "TursoConnection"):
        self._conn = conn
        self._rows: list[TursoRow] = []
        self._index = 0
        self._cols: list[str] = []
        self.lastrowid: int | None = None
        self.rowcount: int = -1
        self._closed = False

    def _set_result(self, cols: list[str], rows: list[list[Any]], last_insert_rowid: Any, affected_row_count: Any):
        self._cols = cols
        self._rows = [TursoRow(cols, row) for row in rows]
        self._index = 0
        # Parse last_insert_rowid safely (may be int or decimal string)
        if last_insert_rowid is None or last_insert_rowid == "":
            # keep previous? sqlite keeps lastrowid; but better set None
            self.lastrowid = None
        else:
            try:
                self.lastrowid = int(last_insert_rowid)
            except Exception:
                try:
                    self.lastrowid = int(str(last_insert_rowid).strip())
                except Exception:
                    self.lastrowid = None
        try:
            self.rowcount = int(affected_row_count) if affected_row_count is not None else -1
        except Exception:
            self.rowcount = -1

    def execute(self, sql: str, params: Sequence[Any] | None = None):
        if self._closed:
            raise Error("Cursor is closed")
        result = self._conn._execute_one(sql, params or [])
        if result is not None:
            self._set_result(result["cols"], result["rows"], result.get("last_insert_rowid"), result.get("affected_row_count"))
        else:
            # skipped statement (e.g. PRAGMA) -> empty result
            self._set_result([], [], None, 0)
        return self

    def executemany(self, sql: str, seq_of_params: Sequence[Sequence[Any]]):
        if self._closed:
            raise Error("Cursor is closed")
        total_affected = 0
        last_id = None
        for params in seq_of_params:
            result = self._conn._execute_one(sql, params or [])
            if result is not None:
                if result.get("last_insert_rowid") is not None:
                    last_id = result.get("last_insert_rowid")
                try:
                    total_affected += int(result.get("affected_row_count") or 0)
                except Exception:
                    pass
        self._set_result([], [], last_id, total_affected)
        return self

    def executescript(self, script: str):
        if self._closed:
            raise Error("Cursor is closed")
        # Execute statements sequentially; respect transaction baton if active.
        for stmt in _split_sql_statements(script):
            self._conn._execute_one(stmt, [])
        self._set_result([], [], None, -1)
        return self

    def fetchone(self):
        if self._index >= len(self._rows):
            return None
        row = self._rows[self._index]
        self._index += 1
        return row

    def fetchall(self):
        if self._index == 0:
            self._index = len(self._rows)
            return list(self._rows)
        rows = self._rows[self._index:]
        self._index = len(self._rows)
        return rows

    def fetchmany(self, size: int | None = None):
        if size is None:
            size = 1
        end = min(self._index + max(0, int(size)), len(self._rows))
        rows = self._rows[self._index:end]
        self._index = end
        return rows

    def close(self):
        self._closed = True

    @property
    def description(self):
        # minimal description tuples (name, ...)
        return [(c, None, None, None, None, None, None) for c in self._cols]

    def __iter__(self):
        return iter(self.fetchall())

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

class TursoConnection:
    def __init__(self, url: str | None = None, auth_token: str | None = None, timeout: float = 20.0):
        self.pipeline_url = _normalize_db_url(url or os.getenv("TURSO_DATABASE_URL") or "")
        token = (auth_token or os.getenv("TURSO_AUTH_TOKEN") or "").strip()
        if not token:
            raise ValueError("TURSO_AUTH_TOKEN is required for Turso mode")
        self.auth_token = token
        self.timeout = timeout
        self._lock = threading.RLock()
        self._closed = False
        # Transaction baton (for explicit BEGIN/COMMIT/ROLLBACK sequences)
        self._baton: str | None = None
        self._in_tx = False

    def cursor(self) -> TursoCursor:
        return TursoCursor(self)

    def close(self):
        with self._lock:
            if self._closed:
                return
            # best-effort close baton if any
            if self._baton:
                try:
                    self._pipeline([{"type": "close"}], include_close=False, use_baton=True)
                except Exception:
                    pass
            self._baton = None
            self._in_tx = False
            self._closed = True

    def commit(self):
        # For explicit BEGIN...COMMIT managed by app code, commit is handled by execute("COMMIT").
        # This is a no-op to satisfy sqlite-like API when no explicit tx baton is active.
        return None

    def rollback(self):
        # If explicit tx baton is active, send ROLLBACK.
        with self._lock:
            if self._baton or self._in_tx:
                try:
                    self._execute_one("ROLLBACK", [])
                except Exception:
                    # force-close baton
                    try:
                        if self._baton:
                            self._pipeline([{"type": "close"}], include_close=False, use_baton=True)
                    except Exception:
                        pass
                    self._baton = None
                    self._in_tx = False
        return None

    def execute(self, sql: str, params: Sequence[Any] | None = None):
        cur = self.cursor()
        return cur.execute(sql, params)

    def executemany(self, sql: str, seq_of_params: Sequence[Sequence[Any]]):
        cur = self.cursor()
        return cur.executemany(sql, seq_of_params)

    def executescript(self, script: str):
        cur = self.cursor()
        return cur.executescript(script)

    def _pipeline(self, requests: list[dict[str, Any]], *, include_close: bool, use_baton: bool) -> dict[str, Any]:
        body: dict[str, Any] = {"requests": list(requests)}
        if include_close:
            body["requests"].append({"type": "close"})
        if use_baton and self._baton:
            body["baton"] = self._baton
        data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(
            self.pipeline_url,
            data=data,
            headers={
                "Authorization": f"Bearer {self.auth_token}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", errors="replace") if hasattr(e, "read") else str(e)
            raise DatabaseError(f"Turso HTTP {e.code}: {detail[:500]}") from e
        except Exception as e:
            raise DatabaseError(f"Turso request failed: {e}") from e
        try:
            payload = json.loads(raw.decode("utf-8"))
        except Exception as e:
            raise DatabaseError(f"Invalid Turso JSON response: {e}") from e

        # If we used a baton, capture returned baton (or clear on close)
        baton = payload.get("baton")
        if use_baton:
            # close response usually has no baton; keep None when closed
            if include_close and any(r.get("type") == "close" for r in body["requests"]):
                self._baton = None
            elif baton:
                self._baton = baton
        return payload

    def _execute_one(self, sql: str, params: Sequence[Any]) -> dict[str, Any] | None:
        sql_text = str(sql)
        if _should_skip_sql(sql_text):
            # emulate PRAGMA-like no-op; some callers may expect rows for compile_options/table_info.
            # Handle a few read PRAGMAs minimally.
            low = sql_text.strip().lower()
            if low.startswith("pragma compile_options"):
                return {"cols": ["compile_options"], "rows": [["ENABLE_FTS5"]], "last_insert_rowid": None, "affected_row_count": 0}
            if low.startswith("pragma table_info("):
                # Caller in schema init expects rows; but skipping schema init in turso mode avoids this.
                return {"cols": [], "rows": [], "last_insert_rowid": None, "affected_row_count": 0}
            return {"cols": [], "rows": [], "last_insert_rowid": None, "affected_row_count": 0}

        stmt = {
            "type": "execute",
            "stmt": {
                "sql": sql_text,
                "args": [_encode_arg(v) for v in (params or [])],
            },
        }
        # Transaction handling: keep baton across BEGIN..COMMIT/ROLLBACK
        low = sql_text.strip().lower()
        is_begin = low.startswith("begin")
        is_commit = low == "commit" or low.startswith("commit")
        is_rollback = low == "rollback" or low.startswith("rollback")

        with self._lock:
            if self._closed:
                raise Error("Connection is closed")

            use_baton = self._in_tx or is_begin or is_commit or is_rollback
            include_close = not use_baton  # close standalone requests; keep tx open

            payload = self._pipeline([stmt], include_close=include_close, use_baton=use_baton)
            results = payload.get("results") or []
            if not results:
                raise DatabaseError("Turso response missing results")

            # When we included close, results may include execute result then close result.
            exec_result = results[0]
            rtype = exec_result.get("type")
            if rtype == "error":
                err = (exec_result.get("error") or {})
                msg = err.get("message") or str(err)
                # map some common sqlite constraint errors
                if "UNIQUE" in msg.upper() or "CONSTRAINT" in msg.upper():
                    # Preserve sqlite3.IntegrityError type name in message? raise our IntegrityError
                    raise IntegrityError(msg)
                raise DatabaseError(msg)
            if rtype != "ok":
                raise DatabaseError(f"Unexpected Turso result type: {rtype}")

            resp = exec_result.get("response") or {}
            rinner_type = resp.get("type")
            if rinner_type != "execute":
                # Some responses may be different; handle gracefully
                pass
            result = resp.get("result") or {}

            cols = [c.get("name") if isinstance(c, dict) else str(c) for c in (result.get("cols") or [])]
            raw_rows = result.get("rows") or []
            rows: list[list[Any]] = []
            for row in raw_rows:
                # each row is list of typed values
                if isinstance(row, list):
                    rows.append([_decode_value(v) for v in row])
                else:
                    # unexpected shape
                    rows.append([_decode_value(row)])

            out = {
                "cols": cols,
                "rows": rows,
                "last_insert_rowid": result.get("last_insert_rowid"),
                "affected_row_count": result.get("affected_row_count"),
            }

            # Update tx state
            if is_begin:
                self._in_tx = True
                # baton captured by _pipeline
            if is_commit or is_rollback:
                # tx ended; close baton if server didn't
                self._in_tx = False
                if self._baton:
                    try:
                        self._pipeline([{"type": "close"}], include_close=False, use_baton=True)
                    except Exception:
                        self._baton = None
                self._baton = None

            return out


def connect(url: str | None = None, auth_token: str | None = None, **kwargs: Any) -> TursoConnection:
    return TursoConnection(url=url, auth_token=auth_token, timeout=float(kwargs.get("timeout", 20.0)))
