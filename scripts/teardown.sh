#!/bin/bash
# Stop and remove all S2S flow components from both clusters
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/utils.sh"

echo "This will remove all S2S flow components from both clusters."
read -rp "Continue? [y/N] " confirm
[ "$confirm" = "y" ] || [ "$confirm" = "Y" ] || { echo "Aborted."; exit 0; }

# --- Cluster 1: stop and remove ---
step "Authenticating to Cluster 1..."
C1_TOKEN=$(get_token "$C1_API_URL")
C1_ROOT=$(get_root_pg_id "$C1_API_URL" "$C1_TOKEN")

step "Stopping Cluster 1 processors..."
for PROC in $(nifi_api GET "${C1_API_URL}/nifi-api/process-groups/${C1_ROOT}/processors" "" "$C1_TOKEN" \
    | jq -r '.processors[].id'); do
    VER=$(nifi_api GET "${C1_API_URL}/nifi-api/processors/${PROC}" "" "$C1_TOKEN" | jq -r '.revision.version')
    nifi_api PUT "${C1_API_URL}/nifi-api/processors/${PROC}/run-status" \
        "{\"revision\": {\"version\": ${VER}}, \"state\": \"STOPPED\"}" "$C1_TOKEN" > /dev/null
done

step "Stopping Cluster 1 RPG transmission..."
for RPG in $(nifi_api GET "${C1_API_URL}/nifi-api/process-groups/${C1_ROOT}/remote-process-groups" "" "$C1_TOKEN" \
    | jq -r '.remoteProcessGroups[].id'); do
    VER=$(nifi_api GET "${C1_API_URL}/nifi-api/remote-process-groups/${RPG}" "" "$C1_TOKEN" | jq -r '.revision.version')
    nifi_api PUT "${C1_API_URL}/nifi-api/remote-process-groups/${RPG}/run-status" \
        "{\"revision\": {\"version\": ${VER}}, \"state\": \"STOPPED\"}" "$C1_TOKEN" > /dev/null
done

sleep 3

step "Removing Cluster 1 connections..."
for CONN in $(nifi_api GET "${C1_API_URL}/nifi-api/process-groups/${C1_ROOT}/connections" "" "$C1_TOKEN" \
    | jq -r '.connections[].id'); do
    # Drop queued FlowFiles first
    nifi_api POST "${C1_API_URL}/nifi-api/flowfile-queues/${CONN}/drop-requests" "" "$C1_TOKEN" > /dev/null 2>&1
    sleep 2
    # Re-fetch version after drop (drop may change revision)
    VER=$(nifi_api GET "${C1_API_URL}/nifi-api/connections/${CONN}" "" "$C1_TOKEN" | jq -r '.revision.version')
    nifi_api DELETE "${C1_API_URL}/nifi-api/connections/${CONN}?version=${VER}" "" "$C1_TOKEN" > /dev/null
done

step "Removing Cluster 1 processors..."
for PROC in $(nifi_api GET "${C1_API_URL}/nifi-api/process-groups/${C1_ROOT}/processors" "" "$C1_TOKEN" \
    | jq -r '.processors[].id'); do
    VER=$(nifi_api GET "${C1_API_URL}/nifi-api/processors/${PROC}" "" "$C1_TOKEN" | jq -r '.revision.version')
    nifi_api DELETE "${C1_API_URL}/nifi-api/processors/${PROC}?version=${VER}" "" "$C1_TOKEN" > /dev/null
done

step "Removing Cluster 1 RPGs..."
for RPG in $(nifi_api GET "${C1_API_URL}/nifi-api/process-groups/${C1_ROOT}/remote-process-groups" "" "$C1_TOKEN" \
    | jq -r '.remoteProcessGroups[].id'); do
    VER=$(nifi_api GET "${C1_API_URL}/nifi-api/remote-process-groups/${RPG}" "" "$C1_TOKEN" | jq -r '.revision.version')
    nifi_api DELETE "${C1_API_URL}/nifi-api/remote-process-groups/${RPG}?version=${VER}" "" "$C1_TOKEN" > /dev/null
done
ok "Cluster 1 cleaned"

# --- Cluster 2: stop and remove ---
step "Authenticating to Cluster 2..."
C2_TOKEN=$(get_token "$C2_API_URL")
C2_ROOT=$(get_root_pg_id "$C2_API_URL" "$C2_TOKEN")

step "Stopping Cluster 2 components..."
for PROC in $(nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/processors" "" "$C2_TOKEN" \
    | jq -r '.processors[].id'); do
    VER=$(nifi_api GET "${C2_API_URL}/nifi-api/processors/${PROC}" "" "$C2_TOKEN" | jq -r '.revision.version')
    nifi_api PUT "${C2_API_URL}/nifi-api/processors/${PROC}/run-status" \
        "{\"revision\": {\"version\": ${VER}}, \"state\": \"STOPPED\"}" "$C2_TOKEN" > /dev/null
done

for PORT in $(nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/input-ports" "" "$C2_TOKEN" \
    | jq -r '.inputPorts[].id'); do
    VER=$(nifi_api GET "${C2_API_URL}/nifi-api/input-ports/${PORT}" "" "$C2_TOKEN" | jq -r '.revision.version')
    nifi_api PUT "${C2_API_URL}/nifi-api/input-ports/${PORT}/run-status" \
        "{\"revision\": {\"version\": ${VER}}, \"state\": \"STOPPED\"}" "$C2_TOKEN" > /dev/null
done

for PORT in $(nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/output-ports" "" "$C2_TOKEN" \
    | jq -r '.outputPorts[].id'); do
    VER=$(nifi_api GET "${C2_API_URL}/nifi-api/output-ports/${PORT}" "" "$C2_TOKEN" | jq -r '.revision.version')
    nifi_api PUT "${C2_API_URL}/nifi-api/output-ports/${PORT}/run-status" \
        "{\"revision\": {\"version\": ${VER}}, \"state\": \"STOPPED\"}" "$C2_TOKEN" > /dev/null
done

sleep 3

step "Removing Cluster 2 connections..."
for CONN in $(nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/connections" "" "$C2_TOKEN" \
    | jq -r '.connections[].id'); do
    # Drop queued FlowFiles first
    nifi_api POST "${C2_API_URL}/nifi-api/flowfile-queues/${CONN}/drop-requests" "" "$C2_TOKEN" > /dev/null 2>&1
    sleep 2
    # Re-fetch version after drop (drop may change revision)
    VER=$(nifi_api GET "${C2_API_URL}/nifi-api/connections/${CONN}" "" "$C2_TOKEN" | jq -r '.revision.version')
    nifi_api DELETE "${C2_API_URL}/nifi-api/connections/${CONN}?version=${VER}" "" "$C2_TOKEN" > /dev/null
done

step "Removing Cluster 2 processors..."
for PROC in $(nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/processors" "" "$C2_TOKEN" \
    | jq -r '.processors[].id'); do
    VER=$(nifi_api GET "${C2_API_URL}/nifi-api/processors/${PROC}" "" "$C2_TOKEN" | jq -r '.revision.version')
    nifi_api DELETE "${C2_API_URL}/nifi-api/processors/${PROC}?version=${VER}" "" "$C2_TOKEN" > /dev/null
done

step "Removing Cluster 2 input ports..."
for PORT in $(nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/input-ports" "" "$C2_TOKEN" \
    | jq -r '.inputPorts[].id'); do
    VER=$(nifi_api GET "${C2_API_URL}/nifi-api/input-ports/${PORT}" "" "$C2_TOKEN" | jq -r '.revision.version')
    nifi_api DELETE "${C2_API_URL}/nifi-api/input-ports/${PORT}?version=${VER}" "" "$C2_TOKEN" > /dev/null
done

step "Removing Cluster 2 output ports..."
for PORT in $(nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${C2_ROOT}/output-ports" "" "$C2_TOKEN" \
    | jq -r '.outputPorts[].id'); do
    VER=$(nifi_api GET "${C2_API_URL}/nifi-api/output-ports/${PORT}" "" "$C2_TOKEN" | jq -r '.revision.version')
    nifi_api DELETE "${C2_API_URL}/nifi-api/output-ports/${PORT}?version=${VER}" "" "$C2_TOKEN" > /dev/null
done
ok "Cluster 2 cleaned"

echo ""
echo "All S2S flow components removed from both clusters."
