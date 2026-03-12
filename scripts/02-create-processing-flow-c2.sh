#!/bin/bash
# Create the processing flow on cluster2:
#   Input Port (from-cluster01) -> UpdateAttribute -> Output Port (to-cluster01)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/utils.sh"

step "Authenticating to Cluster 2..."
C2_TOKEN=$(get_token "$C2_API_URL")
[ -n "$C2_TOKEN" ] || fail "Could not authenticate to Cluster 2"
ok "Authenticated"

step "Getting root process group ID..."
ROOT_PG=$(get_root_pg_id "$C2_API_URL" "$C2_TOKEN")
ok "Root PG: $ROOT_PG"

# Find the input port
step "Looking up Input Port '${INPUT_PORT_NAME}'..."
INPUT_PORT_ID=$(nifi_api GET "${C2_API_URL}/nifi-api/process-groups/${ROOT_PG}/input-ports" "" "$C2_TOKEN" \
    | jq -r ".inputPorts[] | select(.component.name==\"${INPUT_PORT_NAME}\") | .id")
[ -n "$INPUT_PORT_ID" ] || fail "Input Port '${INPUT_PORT_NAME}' not found. Run 01-create-input-port-c2.sh first."
ok "Input Port: $INPUT_PORT_ID"

# Create UpdateAttribute processor
step "Creating UpdateAttribute processor..."
PROC_RESULT=$(nifi_api POST "${C2_API_URL}/nifi-api/process-groups/${ROOT_PG}/processors" \
    "{
        \"revision\": {\"version\": 0},
        \"component\": {
            \"type\": \"org.apache.nifi.processors.attributes.UpdateAttribute\",
            \"name\": \"Add-Response-Metadata\",
            \"position\": {\"x\": 0, \"y\": 0},
            \"config\": {
                \"properties\": {
                    \"processed.by\": \"cluster02\",
                    \"processed.timestamp\": \"\${now()}\",
                    \"response.status\": \"SUCCESS\"
                }
            }
        }
    }" "$C2_TOKEN")

PROC_ID=$(echo "$PROC_RESULT" | extract_id)
[ -n "$PROC_ID" ] && [ "$PROC_ID" != "null" ] || fail "Failed to create processor: $(echo "$PROC_RESULT" | jq -r '.message // .')"
ok "Processor created: $PROC_ID"

# Create Output Port
step "Creating Output Port '${OUTPUT_PORT_NAME}'..."
OUTPUT_RESULT=$(nifi_api POST "${C2_API_URL}/nifi-api/process-groups/${ROOT_PG}/output-ports" \
    "{
        \"revision\": {\"version\": 0},
        \"component\": {
            \"name\": \"${OUTPUT_PORT_NAME}\",
            \"position\": {\"x\": 0, \"y\": 200},
            \"allowRemoteAccess\": true
        }
    }" "$C2_TOKEN")

OUTPUT_PORT_ID=$(echo "$OUTPUT_RESULT" | extract_id)
[ -n "$OUTPUT_PORT_ID" ] && [ "$OUTPUT_PORT_ID" != "null" ] || fail "Failed to create output port: $(echo "$OUTPUT_RESULT" | jq -r '.message // .')"
ok "Output Port created: $OUTPUT_PORT_ID"

# Connect: Input Port -> Processor
step "Connecting Input Port -> UpdateAttribute..."
CONN1=$(nifi_api POST "${C2_API_URL}/nifi-api/process-groups/${ROOT_PG}/connections" \
    "{
        \"revision\": {\"version\": 0},
        \"component\": {
            \"source\": {\"id\": \"${INPUT_PORT_ID}\", \"type\": \"INPUT_PORT\", \"groupId\": \"${ROOT_PG}\"},
            \"destination\": {\"id\": \"${PROC_ID}\", \"type\": \"PROCESSOR\", \"groupId\": \"${ROOT_PG}\"}
        }
    }" "$C2_TOKEN")

CONN1_ID=$(echo "$CONN1" | extract_id)
[ -n "$CONN1_ID" ] && [ "$CONN1_ID" != "null" ] || fail "Failed to create connection 1: $(echo "$CONN1" | jq -r '.message // .')"
ok "Connection 1: $CONN1_ID"

# Connect: Processor -> Output Port
step "Connecting UpdateAttribute -> Output Port..."
CONN2=$(nifi_api POST "${C2_API_URL}/nifi-api/process-groups/${ROOT_PG}/connections" \
    "{
        \"revision\": {\"version\": 0},
        \"component\": {
            \"source\": {\"id\": \"${PROC_ID}\", \"type\": \"PROCESSOR\", \"groupId\": \"${ROOT_PG}\"},
            \"destination\": {\"id\": \"${OUTPUT_PORT_ID}\", \"type\": \"OUTPUT_PORT\", \"groupId\": \"${ROOT_PG}\"},
            \"selectedRelationships\": [\"success\"]
        }
    }" "$C2_TOKEN")

CONN2_ID=$(echo "$CONN2" | extract_id)
[ -n "$CONN2_ID" ] && [ "$CONN2_ID" != "null" ] || fail "Failed to create connection 2: $(echo "$CONN2" | jq -r '.message // .')"
ok "Connection 2: $CONN2_ID"

echo ""
echo "Cluster 2 processing flow created:"
echo "  [${INPUT_PORT_NAME}] -> [Add-Response-Metadata] -> [${OUTPUT_PORT_NAME}]"
echo ""
echo "Component IDs:"
echo "  Input Port:      $INPUT_PORT_ID"
echo "  Processor:       $PROC_ID"
echo "  Output Port:     $OUTPUT_PORT_ID"
