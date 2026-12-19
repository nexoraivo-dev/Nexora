# NEXORA Fast Entry Backend (local + Vercel/Turso dual mode)

## Local (offline SQLite, unchanged)
- Uses local SQLite at `D:\nexora_new\data\nexora.db` when Turso env vars are NOT set.
- Run: `D:\nexora_new\start_server.ps1`

## Vercel + Turso (cloud)
Set these environment variables in Vercel (Production/Preview as needed):
- `TURSO_DATABASE_URL` (or `libsql://...` accepted by app; normalized internally)
- `TURSO_AUTH_TOKEN`

When both are set, the app uses Turso HTTP API (no local DB file, Vercel-safe).
When not set, it uses local offline SQLite exactly as before.
