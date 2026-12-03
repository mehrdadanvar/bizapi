#!/usr/bin/env bash
# Push to GitHub - Coolify's webhook auto-deploys to the server.
# Usage: ./deploy.sh          (push + wait + verify)
#        ./deploy.sh --force  (also trigger a rebuild via the API, even with no new commits)
set -euo pipefail
cd "$(dirname "$0")"

set -a; for f in ../.env .env; do [ -f "$f" ] && source "$f" && break; done; set +a

: "${COOLIFY_API_TOKEN:?set COOLIFY_API_TOKEN in .env}"
: "${COOLIFY_APP_UUID:?set COOLIFY_APP_UUID in .env}"
: "${COOLIFY_URL:=http://10.100.10.221:8000}"

git push -q origin main && echo "pushed - Coolify webhook will auto-deploy"

if [[ "${1:-}" == "--force" ]]; then
  echo "forcing rebuild via API..."
  curl -s -X POST -H "Authorization: Bearer $COOLIFY_API_TOKEN" \
    "$COOLIFY_URL/api/v1/applications/$COOLIFY_APP_UUID/start"
  echo
fi

echo "waiting for deployment..."
for i in $(seq 1 12); do
  sleep 15
  health=$(curl -s -m 5 "http://10.100.10.221:8899/health" || true)
  if [[ "$health" == *'"ok":true'* ]]; then
    echo "UP: $health"
    exit 0
  fi
  echo "  ...waiting ($i/12)"
done
echo "service not healthy yet - check the Coolify UI: https://coolify.cliniq.cc"
exit 1
