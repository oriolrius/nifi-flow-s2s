#!/bin/bash
# Create a Remote Process Group on cluster1 pointing to cluster2
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/utils.sh"

step "Authenticating to Cluster 1..."
C1_TOKEN=$(get_token "$C1_API_URL")
[ -n "$C1_TOKEN" ] || fail "Could not authenticate to Cluster 1"
ok "Authenticated"

step "Getting root process group ID..."
ROOT_PG=$(get_root_pg_id "$C1_API_URL" "$C1_TOKEN")
ok "Root PG: $ROOT_PG"

step "Creating Remote Process Group targeting ${S2S_TARGET_URI}..."
RPG_RESULT=$(nifi_api POST "${C1_API_URL}/nifi-api/process-groups/${ROOT_PG}/remote-process-groups" \
    "{
        \"revision\": {\"version\": 0},
        \"component\": {
            \"targetUris\": \"${S2S_TARGET_URI}\",
            \"position\": {\"x\": 0, \"y\": -200},
            \"transportProtocol\": \"HTTP\",
            \"communicationsTimeout\": \"30 sec\",
            \"yieldDuration\": \"10 sec\"
        }
    }" "$C1_TOKEN")

RPG_ID=$(echo "$RPG_RESULT" | extract_id)
[ -n "$RPG_ID" ] && [ "$RPG_ID" != "null" ] || fail "Failed to create RPG: $(echo "$RPG_RESULT" | jq -r '.message // .')"
ok "RPG created: $RPG_ID"

# Wait for RPG to discover remote ports
step "Waiting for RPG to discover remote ports..."
sleep 5

RPG_STATUS=$(nifi_api GET "${C1_API_URL}/nifi-api/remote-process-groups/${RPG_ID}" "" "$C1_TOKEN")

INPUT_PORTS=$(echo "$RPG_STATUS" | jq '[.component.contents.inputPorts[]? | .name] | join(", ")')
OUTPUT_PORTS=$(echo "$RPG_STATUS" | jq '[.component.contents.outputPorts[]? | .name] | join(", ")')
AUTH_ISSUES=$(echo "$RPG_STATUS" | jq -r '.component.authorizationIssues // [] | join(", ")')

if [ -n "$AUTH_ISSUES" ] && [ "$AUTH_ISSUES" != "" ]; then
    warn "Authorization issues: $AUTH_ISSUES"
fi

echo ""
echo "Remote Process Group created:"
echo "  RPG ID:        $RPG_ID"
echo "  Target:        $S2S_TARGET_URI"
echo "  Input Ports:   $INPUT_PORTS"
echo "  Output Ports:  $OUTPUT_PORTS"
