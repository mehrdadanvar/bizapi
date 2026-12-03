#!/usr/bin/env bash
# Redeploy the bizapi service on Coolify after pushing to GitHub.
# Usage: ./deploy.sh
set -euo pipefail
cd "$(dirname "$0")"

set -a; for f in ../.env .env; do [ -f "$f" ] && source "$f" && break; done; set +a

: "${COOLIFY_API_TOKEN:?set COOLIFY_API_TOKEN in .env}"
: "${COOLIFY_APP_UUID:?set COOLIFY_APP_UUID in .env}"
: "${COOLIFY_URL:=http://10.100.10.221:8000}"

git push -q origin main 2>/dev/null || true
echo "deploying $COOLIFY_APP_UUID ..."
curl -s -X POST -H "Authorization: Bearer $COOLIFY_API_TOKEN" \
  "$COOLIFY_URL/api/v1/applications/$COOLIFY_APP_UUID/start"
echo
sleep 70
curl -s "http://10.100.10.221:8899/health"
echo
