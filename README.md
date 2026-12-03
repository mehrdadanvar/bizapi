# bizapi

Metro Vancouver business-licence database API + weekly municipal source refresh.

## Deploy flow (push to deploy)

1. `git push origin main`
2. GitHub fires the configured webhook → `https://coolify.cliniq.cc/webhooks/source/github/events/manual`
   (HMAC-signed with the app's manual webhook secret)
3. Coolify verifies the signature, builds the Dockerfile from this repo and redeploys.
4. Health: `http://10.100.10.221:8899/health`

`./deploy.sh` = push + wait-for-health (its `--force` flag triggers a rebuild via the
Coolify API without a new commit).

Secrets live in the parent project's `.env` (`../.env`): Coolify API token, webhook
secret, Mongo URIs, API key.

## API

- `GET /businesses?municipality=...&active=&has_phone=&has_email=&has_website=&q=&limit=&offset=` (auth: `X-API-Key`)
- `POST/PATCH/DELETE /businesses/{id}` - CRUD
- `GET /stats`, `GET /stats/group/{field}` - aggregations
- `GET /outreach` - prioritised contact queue
- `POST /refresh?source=...`, `GET /refresh/status` - manual refresh
- `GET /analytics/runs`, `/analytics/weekly` - harvest analytics per run / per week

## Weekly refresh

Sunday 04:00 UTC (`REFRESH_CRON`). Sources: Vancouver, Burnaby, Surrey, Coquitlam,
New Westminster, Port Moody, Langley Township, Langley City (manual), Maple Ridge,
West Vancouver, DNV, City of North Vancouver (monthly PDFs), Richmond.
ArcGIS sources are skipped when their edit-date is unchanged. Every run is recorded
in `refresh_runs` with per-source harvest deltas. Upserts on a unique `_key` make
refreshes idempotent - no duplicates by construction.
