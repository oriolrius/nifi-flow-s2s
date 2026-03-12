#!/bin/bash
# Verify Site-to-Site connectivity and flow status
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/utils.sh"

echo "============================================"
echo "  NiFi Site-to-Site Verification"
echo "============================================"
echo ""

# --- Check Cluster 2 S2S endpoint ---
step "Checking Cluster 2 Site-to-Site endpoint..."
C2_TOKEN=$(get_token "$C2_API_URL")
[ -n "$C2_TOKEN" ] || fail "Could not authenticate to Cluster 2"

S2S_INFO=$(nifi_api GET "${C2_API_URL}/nifi-api/site-to-site" "" "$C2_TOKEN")
echo "  Cluster 2 S2S details:"
echo "    Input Ports:  $(echo "$S2S_INFO" | jq -r '[.controller.inputPorts[]? | .name] | join(", ")')"
echo "    Output Ports: $(echo "$S2S_INFO" | jq -r '[.controller.outputPorts[]? | .name] | join(", ")')"
echo ""

# --- Check Cluster 1 RPG status ---
step "Checking Cluster 1 RPG status..."
C1_TOKEN=$(get_token "$C1_API_URL")
[ -n "$C1_TOKEN" ] || fail "Could not authenticate to Cluster 1"

C1_ROOT=$(get_root_pg_id "$C1_API_URL" "$C1_TOKEN")
RPG_LIST=$(nifi_api GET "${C1_API_URL}/nifi-api/process-groups/${C1_ROOT}/remote-process-groups" "" "$C1_TOKEN")

echo "$RPG_LIST" | jq -r '.remoteProcessGroups[] | "  RPG: \(.id)\n    Target: \(.component.targetUri)\n    Transmitting: \(.status.transmissionStatus)\n    Auth Issues: \(.component.authorizationIssues // [] | if length == 0 then "none" else join(", ") end)"'
echo ""

# --- Check flow status on Cluster 1 ---
step "Checking Cluster 1 processor status..."
C1_PROCS=$(nifi_api GET "${C1_API_URL}/nifi-api/process-groups/${C1_ROOT}/processors" "" "$C1_TOKEN")
echo "$C1_PROCS" | jq -r '.processors[] | "  \(.component.name): \(.status.runStatus) (in: \(.status.aggregateSnapshot.flowFilesIn // "0"), out: \(.status.aggregateSnapshot.flowFilesOut // "0"))"'
echo ""

# --- Check flow status on Cluster 2 ---
step "Checking Cluster 2 component status..."
C2_ROOT=$(get_root_pg_id "$C2_API_URL" "$C2_TOKEN")

echo "  Input Ports:"
nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/input-ports" "" "$C2_TOKEN" \
    | jq -r '.inputPorts[] | "    \(.component.name): \(.status.runStatus)"'

echo "  Processors:"
nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/processors" "" "$C2_TOKEN" \
    | jq -r '.processors[] | "    \(.component.name): \(.status.runStatus)"'

echo "  Output Ports:"
nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/output-ports" "" "$C2_TOKEN" \
    | jq -r '.outputPorts[] | "    \(.component.name): \(.status.runStatus)"'

echo ""
echo "============================================"
echo "  Verification complete"
echo "============================================"
