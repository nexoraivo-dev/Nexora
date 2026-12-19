from __future__ import annotations

import os
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "nexora.db"
ALLOWED_TEMP_ROOT = Path(r"D:\NEXORA_CACHE\temp").resolve()


def _is_under(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
        return True
    except Exception:
        return False


def is_vercel_runtime() -> bool:
    # Vercel sets VERCEL=1 (and related VERCEL_* vars) on deployments.
    return bool(os.getenv("VERCEL")) or bool(os.getenv("VERCEL_ENV"))


def is_turso_configured() -> bool:
    return bool((os.getenv("TURSO_DATABASE_URL") or "").strip() and (os.getenv("TURSO_AUTH_TOKEN") or "").strip())


def resolve_db_path(raw: str | None = None) -> Path:
    """
    Resolve local SQLite DB path.

    - Local/offline mode (default): enforce D: drive safety for this workspace.
    - Vercel/Turso mode: do NOT enforce D: and do NOT create local dirs; a dummy
      path may be returned because the app will use Turso instead of local SQLite.
    """
    if is_turso_configured():
        # In Turso mode we never touch local filesystem DB. Return a stable placeholder.
        value = (raw or os.getenv("NEXORA_DB_PATH") or "turso://remote").strip()
        return Path(value)

    value = (raw or os.getenv("NEXORA_DB_PATH") or str(DEFAULT_DB_PATH)).strip()
    # Expand env vars and user home if present.
    expanded = os.path.expandvars(os.path.expanduser(value))
    path = Path(expanded)
    if not path.is_absolute():
        path = (PROJECT_ROOT / path).resolve()
    else:
        path = path.resolve()

    # On Vercel/Linux without Turso, do not enforce Windows D: rules; allow ephemeral/local path.
    if is_vercel_runtime() or os.name != "nt":
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    # Local Windows safety: enforce D: drive. Allow pytest temp paths under D:\NEXORA_CACHE\temp.
    drive = path.drive.upper()
    if drive != "D:":
        raise ValueError(f"NEXORA_DB_PATH must be on D: drive. Got: {path}")

    # Allow project data dir or NEXORA_CACHE temp (for tests).
    project_data = (PROJECT_ROOT / "data").resolve()
    if not (_is_under(path, project_data) or _is_under(path, ALLOWED_TEMP_ROOT)):
        # Also allow explicit D:\nexora_new root children for flexibility, but keep on D:.
        nexora_root = PROJECT_ROOT.resolve()
        if not _is_under(path, nexora_root):
            raise ValueError(
                f"NEXORA_DB_PATH must be under {project_data} or {ALLOWED_TEMP_ROOT}. Got: {path}"
            )

    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def get_db_path() -> Path:
    return resolve_db_path()


# Backward-compatible constant for local mode imports.
DB_PATH = DEFAULT_DB_PATH
HOST = os.getenv("NEXORA_HOST", "127.0.0.1")
PORT = int(os.getenv("NEXORA_PORT", "8000"))


def ensure_d_drive_temp() -> None:
    """Best-effort enforcement for temp dirs to D: cache (local Windows only)."""
    if is_vercel_runtime() or os.name != "nt":
        return
    temp = str(ALLOWED_TEMP_ROOT)
    try:
        Path(temp).mkdir(parents=True, exist_ok=True)
    except Exception:
        return
    for key in ("TEMP", "TMP", "TMPDIR"):
        os.environ.setdefault(key, temp)
    try:
        tempfile.tempdir = temp
    except Exception:
        pass
