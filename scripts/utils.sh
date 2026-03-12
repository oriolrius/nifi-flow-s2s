#!/bin/bash
# NiFi REST API helper functions

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.sh"

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

# Get an access token for the given cluster API URL
get_token() {
    local api_url="$1"
    curl ${CURL_OPTS} -X POST "${api_url}/nifi-api/access/token" \
        -H "Content-Type: application/x-www-form-urlencoded" \
        -d "username=${NIFI_USERNAME}&password=${NIFI_PASSWORD}" 2>/dev/null
}

# Generic API call with token
nifi_api() {
    local method="$1"
    local url="$2"
    local data="$3"
    local token="$4"

    local args=(${CURL_OPTS} -X "${method}" "${url}" \
        -H "Authorization: Bearer ${token}" \
        -H "Content-Type: application/json")

    if [ -n "$data" ]; then
        args+=(-d "$data")
    fi

    curl "${args[@]}" 2>/dev/null
}

# Get the root process group ID
get_root_pg_id() {
    local api_url="$1"
    local token="$2"
    nifi_api GET "${api_url}/nifi-api/flow/process-groups/root" "" "$token" | jq -r '.processGroupFlow.id'
}

# Pretty-print a step
step() {
    echo -e "${GREEN}[STEP]${NC} $1"
}

# Print success
ok() {
    echo -e "${GREEN}[OK]${NC} $1"
}

# Print error and exit
fail() {
    echo -e "${RED}[ERROR]${NC} $1"
    exit 1
}

# Print warning
warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

# Extract ID from NiFi API JSON response
extract_id() {
    jq -r '.id // .component.id // empty'
}

# Wait for a component to reach a target state
wait_for_state() {
    local api_url="$1"
    local token="$2"
    local endpoint="$3"
    local target_state="$4"
    local max_wait="${5:-30}"

    local elapsed=0
    while [ $elapsed -lt $max_wait ]; do
        local state
        state=$(nifi_api GET "${api_url}/nifi-api/${endpoint}" "" "$token" | jq -r '.component.state // .status.runStatus // empty')
        if [ "$state" = "$target_state" ]; then
            return 0
        fi
        sleep 2
        elapsed=$((elapsed + 2))
    done
    return 1
}
