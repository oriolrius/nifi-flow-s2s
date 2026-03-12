#!/bin/bash
# Create an Input Port on cluster2's root canvas for receiving data from cluster1
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/utils.sh"

step "Authenticating to Cluster 2..."
C2_TOKEN=$(get_token "$C2_API_URL")
[ -n "$C2_TOKEN" ] || fail "Could not authenticate to Cluster 2"
ok "Authenticated"

step "Getting root process group ID..."
ROOT_PG=$(get_root_pg_id "$C2_API_URL" "$C2_TOKEN")
[ -n "$ROOT_PG" ] && [ "$ROOT_PG" != "null" ] || fail "Could not get root PG ID"
ok "Root PG: $ROOT_PG"

step "Creating Input Port '${INPUT_PORT_NAME}' on Cluster 2..."
RESULT=$(nifi_api POST "${C2_API_URL}/nifi-api/process-groups/${ROOT_PG}/input-ports" \
    "{
        \"revision\": {\"version\": 0},
        \"component\": {
            \"name\": \"${INPUT_PORT_NAME}\",
            \"position\": {\"x\": 0, \"y\": -200},
            \"allowRemoteAccess\": true
        }
    }" "$C2_TOKEN")

PORT_ID=$(echo "$RESULT" | extract_id)
[ -n "$PORT_ID" ] && [ "$PORT_ID" != "null" ] || fail "Failed to create input port: $(echo "$RESULT" | jq -r '.message // .')"
ok "Input Port created: ID=$PORT_ID"

echo ""
echo "Input Port ID: $PORT_ID"
echo "Save this ID for the next steps."
