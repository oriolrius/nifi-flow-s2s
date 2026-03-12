#!/bin/bash
# Create GenerateFlowFile on cluster1, connect to RPG input port, and
# connect RPG output port to a LogAttribute processor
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

# Find the RPG
step "Looking up Remote Process Group..."
RPG_ID=$(nifi_api GET "${C1_API_URL}/nifi-api/process-groups/${ROOT_PG}/remote-process-groups" "" "$C1_TOKEN" \
    | jq -r '.remoteProcessGroups[0].id')
[ -n "$RPG_ID" ] && [ "$RPG_ID" != "null" ] || fail "No RPG found. Run 03-create-rpg-c1.sh first."
ok "RPG: $RPG_ID"

# Find the remote input port (from-cluster01)
step "Looking up remote input port '${INPUT_PORT_NAME}'..."
REMOTE_INPUT=$(nifi_api GET "${C1_API_URL}/nifi-api/remote-process-groups/${RPG_ID}" "" "$C1_TOKEN" \
    | jq -r ".component.contents.inputPorts[] | select(.name==\"${INPUT_PORT_NAME}\")")
REMOTE_INPUT_ID=$(echo "$REMOTE_INPUT" | jq -r '.id')
[ -n "$REMOTE_INPUT_ID" ] && [ "$REMOTE_INPUT_ID" != "null" ] || fail "Remote input port '${INPUT_PORT_NAME}' not found in RPG"
ok "Remote Input Port: $REMOTE_INPUT_ID"

# Enable the remote input port for transmission
step "Enabling remote input port for transmission..."
REMOTE_INPUT_VERSION=$(nifi_api GET "${C1_API_URL}/nifi-api/remote-process-groups/${RPG_ID}/input-ports/${REMOTE_INPUT_ID}" "" "$C1_TOKEN" \
    | jq -r '.revision.version')
nifi_api PUT "${C1_API_URL}/nifi-api/remote-process-groups/${RPG_ID}/input-ports/${REMOTE_INPUT_ID}" \
    "{
        \"revision\": {\"version\": ${REMOTE_INPUT_VERSION}},
        \"remoteProcessGroupPort\": {
            \"id\": \"${REMOTE_INPUT_ID}\",
            \"groupId\": \"${RPG_ID}\",
            \"useCompression\": false,
            \"concurrentlySchedulableTaskCount\": 1,
            \"connected\": true,
            \"batchSettings\": {\"count\": 0, \"size\": \"0 B\", \"duration\": \"0 sec\"}
        }
    }" "$C1_TOKEN" > /dev/null
ok "Remote input port enabled"

# Find the remote output port (to-cluster01)
step "Looking up remote output port '${OUTPUT_PORT_NAME}'..."
REMOTE_OUTPUT=$(nifi_api GET "${C1_API_URL}/nifi-api/remote-process-groups/${RPG_ID}" "" "$C1_TOKEN" \
    | jq -r ".component.contents.outputPorts[] | select(.name==\"${OUTPUT_PORT_NAME}\")")
REMOTE_OUTPUT_ID=$(echo "$REMOTE_OUTPUT" | jq -r '.id')
[ -n "$REMOTE_OUTPUT_ID" ] && [ "$REMOTE_OUTPUT_ID" != "null" ] || fail "Remote output port '${OUTPUT_PORT_NAME}' not found in RPG"
ok "Remote Output Port: $REMOTE_OUTPUT_ID"

# Enable the remote output port for transmission
step "Enabling remote output port for transmission..."
REMOTE_OUTPUT_VERSION=$(nifi_api GET "${C1_API_URL}/nifi-api/remote-process-groups/${RPG_ID}/output-ports/${REMOTE_OUTPUT_ID}" "" "$C1_TOKEN" \
    | jq -r '.revision.version')
nifi_api PUT "${C1_API_URL}/nifi-api/remote-process-groups/${RPG_ID}/output-ports/${REMOTE_OUTPUT_ID}" \
    "{
        \"revision\": {\"version\": ${REMOTE_OUTPUT_VERSION}},
        \"remoteProcessGroupPort\": {
            \"id\": \"${REMOTE_OUTPUT_ID}\",
            \"groupId\": \"${RPG_ID}\",
            \"useCompression\": false,
            \"concurrentlySchedulableTaskCount\": 1,
            \"connected\": true,
            \"batchSettings\": {\"count\": 0, \"size\": \"0 B\", \"duration\": \"0 sec\"}
        }
    }" "$C1_TOKEN" > /dev/null
ok "Remote output port enabled"

# Create GenerateFlowFile processor
step "Creating GenerateFlowFile processor..."
GEN_RESULT=$(nifi_api POST "${C1_API_URL}/nifi-api/process-groups/${ROOT_PG}/processors" \
    "{
        \"revision\": {\"version\": 0},
        \"component\": {
            \"type\": \"org.apache.nifi.processors.standard.GenerateFlowFile\",
            \"name\": \"GenerateFlowFile\",
            \"position\": {\"x\": 0, \"y\": -500},
            \"config\": {
                \"schedulingPeriod\": \"${GENERATE_INTERVAL}\",
                \"properties\": {
                    \"generate-ff-custom-text\": \"${GENERATE_TEXT}\",
                    \"File Size\": \"0B\",
                    \"Batch Size\": \"1\",
                    \"Data Format\": \"Text\",
                    \"Unique FlowFiles\": \"false\",
                    \"character-set\": \"UTF-8\"
                }
            }
        }
    }" "$C1_TOKEN")

GEN_ID=$(echo "$GEN_RESULT" | extract_id)
[ -n "$GEN_ID" ] && [ "$GEN_ID" != "null" ] || fail "Failed to create GenerateFlowFile: $(echo "$GEN_RESULT" | jq -r '.message // .')"
ok "GenerateFlowFile: $GEN_ID"

# Create LogAttribute processor (to consume responses from cluster2)
step "Creating LogAttribute processor..."
LOG_RESULT=$(nifi_api POST "${C1_API_URL}/nifi-api/process-groups/${ROOT_PG}/processors" \
    "{
        \"revision\": {\"version\": 0},
        \"component\": {
            \"type\": \"org.apache.nifi.processors.standard.LogAttribute\",
            \"name\": \"LogResponse\",
            \"position\": {\"x\": 0, \"y\": 100},
            \"config\": {
                \"autoTerminatedRelationships\": [\"success\"],
                \"properties\": {
                    \"Log Level\": \"info\",
                    \"Log Payload\": \"true\"
                }
            }
        }
    }" "$C1_TOKEN")

LOG_ID=$(echo "$LOG_RESULT" | extract_id)
[ -n "$LOG_ID" ] && [ "$LOG_ID" != "null" ] || fail "Failed to create LogAttribute: $(echo "$LOG_RESULT" | jq -r '.message // .')"
ok "LogAttribute: $LOG_ID"

# Connect GenerateFlowFile -> RPG remote input port
step "Connecting GenerateFlowFile -> RPG input port..."
CONN1=$(nifi_api POST "${C1_API_URL}/nifi-api/process-groups/${ROOT_PG}/connections" \
    "{
        \"revision\": {\"version\": 0},
        \"component\": {
            \"source\": {\"id\": \"${GEN_ID}\", \"type\": \"PROCESSOR\", \"groupId\": \"${ROOT_PG}\"},
            \"destination\": {\"id\": \"${REMOTE_INPUT_ID}\", \"type\": \"REMOTE_INPUT_PORT\", \"groupId\": \"${RPG_ID}\"},
            \"selectedRelationships\": [\"success\"]
        }
    }" "$C1_TOKEN")

CONN1_ID=$(echo "$CONN1" | extract_id)
[ -n "$CONN1_ID" ] && [ "$CONN1_ID" != "null" ] || fail "Failed to connect GenerateFlowFile -> RPG: $(echo "$CONN1" | jq -r '.message // .')"
ok "Connection: GenerateFlowFile -> RPG input"

# Connect RPG remote output port -> LogAttribute
step "Connecting RPG output port -> LogAttribute..."
CONN2=$(nifi_api POST "${C1_API_URL}/nifi-api/process-groups/${ROOT_PG}/connections" \
    "{
        \"revision\": {\"version\": 0},
        \"component\": {
            \"source\": {\"id\": \"${REMOTE_OUTPUT_ID}\", \"type\": \"REMOTE_OUTPUT_PORT\", \"groupId\": \"${RPG_ID}\"},
            \"destination\": {\"id\": \"${LOG_ID}\", \"type\": \"PROCESSOR\", \"groupId\": \"${ROOT_PG}\"}
        }
    }" "$C1_TOKEN")

CONN2_ID=$(echo "$CONN2" | extract_id)
[ -n "$CONN2_ID" ] && [ "$CONN2_ID" != "null" ] || fail "Failed to connect RPG -> LogAttribute: $(echo "$CONN2" | jq -r '.message // .')"
ok "Connection: RPG output -> LogAttribute"

echo ""
echo "Cluster 1 flow created:"
echo "  [GenerateFlowFile] -> [RPG: ${INPUT_PORT_NAME}] ... [RPG: ${OUTPUT_PORT_NAME}] -> [LogResponse]"
echo ""
echo "Component IDs:"
echo "  GenerateFlowFile: $GEN_ID"
echo "  LogAttribute:     $LOG_ID"
echo "  RPG:              $RPG_ID"
