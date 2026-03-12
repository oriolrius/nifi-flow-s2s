#!/bin/bash
# Start all components on both clusters
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/utils.sh"

# --- Cluster 2: start components ---
step "Authenticating to Cluster 2..."
C2_TOKEN=$(get_token "$C2_API_URL")
[ -n "$C2_TOKEN" ] || fail "Could not authenticate to Cluster 2"
ok "Authenticated to Cluster 2"

C2_ROOT=$(get_root_pg_id "$C2_API_URL" "$C2_TOKEN")

# Start input ports
step "Starting Cluster 2 input ports..."
for PORT in $(nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/input-ports" "" "$C2_TOKEN" \
    | jq -r '.inputPorts[].id'); do
    VER=$(nifi_api GET "${C2_API_URL}/nifi-api/input-ports/${PORT}" "" "$C2_TOKEN" | jq -r '.revision.version')
    nifi_api PUT "${C2_API_URL}/nifi-api/input-ports/${PORT}/run-status" \
        "{\"revision\": {\"version\": ${VER}}, \"state\": \"RUNNING\"}" "$C2_TOKEN" > /dev/null
    ok "  Input port $PORT -> RUNNING"
done

# Start processors
step "Starting Cluster 2 processors..."
for PROC in $(nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/processors" "" "$C2_TOKEN" \
    | jq -r '.processors[].id'); do
    VER=$(nifi_api GET "${C2_API_URL}/nifi-api/processors/${PROC}" "" "$C2_TOKEN" | jq -r '.revision.version')
    nifi_api PUT "${C2_API_URL}/nifi-api/processors/${PROC}/run-status" \
        "{\"revision\": {\"version\": ${VER}}, \"state\": \"RUNNING\"}" "$C2_TOKEN" > /dev/null
    ok "  Processor $PROC -> RUNNING"
done

# Start output ports
step "Starting Cluster 2 output ports..."
for PORT in $(nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/output-ports" "" "$C2_TOKEN" \
    | jq -r '.outputPorts[].id'); do
    VER=$(nifi_api GET "${C2_API_URL}/nifi-api/output-ports/${PORT}" "" "$C2_TOKEN" | jq -r '.revision.version')
    nifi_api PUT "${C2_API_URL}/nifi-api/output-ports/${PORT}/run-status" \
        "{\"revision\": {\"version\": ${VER}}, \"state\": \"RUNNING\"}" "$C2_TOKEN" > /dev/null
    ok "  Output port $PORT -> RUNNING"
done

# --- Cluster 1: start components ---
step "Authenticating to Cluster 1..."
C1_TOKEN=$(get_token "$C1_API_URL")
[ -n "$C1_TOKEN" ] || fail "Could not authenticate to Cluster 1"
ok "Authenticated to Cluster 1"

C1_ROOT=$(get_root_pg_id "$C1_API_URL" "$C1_TOKEN")

# Enable RPG transmission
step "Enabling RPG transmission on Cluster 1..."
for RPG in $(nifi_api GET "${C1_API_URL}/nifi-api/process-groups/${C1_ROOT}/remote-process-groups" "" "$C1_TOKEN" \
    | jq -r '.remoteProcessGroups[].id'); do
    VER=$(nifi_api GET "${C1_API_URL}/nifi-api/remote-process-groups/${RPG}" "" "$C1_TOKEN" | jq -r '.revision.version')
    nifi_api PUT "${C1_API_URL}/nifi-api/remote-process-groups/${RPG}/run-status" \
        "{\"revision\": {\"version\": ${VER}}, \"state\": \"TRANSMITTING\"}" "$C1_TOKEN" > /dev/null
    ok "  RPG $RPG -> TRANSMITTING"
done

# Start processors
step "Starting Cluster 1 processors..."
for PROC in $(nifi_api GET "${C1_API_URL}/nifi-api/process-groups/${C1_ROOT}/processors" "" "$C1_TOKEN" \
    | jq -r '.processors[].id'); do
    VER=$(nifi_api GET "${C1_API_URL}/nifi-api/processors/${PROC}" "" "$C1_TOKEN" | jq -r '.revision.version')
    nifi_api PUT "${C1_API_URL}/nifi-api/processors/${PROC}/run-status" \
        "{\"revision\": {\"version\": ${VER}}, \"state\": \"RUNNING\"}" "$C1_TOKEN" > /dev/null
    ok "  Processor $PROC -> RUNNING"
done

echo ""
echo "All components started on both clusters."
echo "S2S flow is now active."
