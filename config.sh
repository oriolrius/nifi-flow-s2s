#!/bin/bash
# Configuration for NiFi Site-to-Site flow between DigitalOcean clusters
#
# Cluster 1 (c1): 4 nodes on ZeroTier 10.2.0.151-154
# Cluster 2 (c2): 4 nodes on ZeroTier 10.2.0.161-164
#
# Both clusters use HTTPS on port 8443 with mTLS from a shared CA.
# S2S uses HTTP transport protocol (over HTTPS, port 8443).

# --- Load .env if present ---
ENV_FILE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/.env"
if [ -f "$ENV_FILE" ]; then
    set -a
    source "$ENV_FILE"
    set +a
fi

# --- Cluster 1 (sender) ---
C1_API_URL="https://nifi.c1h1.dev.ymbihq.local:8443"

# --- Cluster 2 (receiver / processor) ---
C2_API_URL="https://nifi.c2h1.dev.ymbihq.local:8443"

# --- S2S target (cluster1 RPG points here) ---
# The RPG uses the HTTPS URL of any cluster2 node.
# NiFi discovers all cluster2 nodes automatically via peer negotiation.
S2S_TARGET_URI="https://nifi.c2h1.dev.ymbihq.local:8443"

# --- Credentials ---
NIFI_USERNAME="${NIFI_USERNAME:-admin}"
NIFI_PASSWORD="${NIFI_PASSWORD:?Set NIFI_PASSWORD environment variable}"

# --- Flow parameters ---
GENERATE_INTERVAL="1 min"
GENERATE_TEXT="Hello from Cluster1"
INPUT_PORT_NAME="from-cluster01"
OUTPUT_PORT_NAME="to-cluster01"

# --- curl defaults (skip cert verification for self-signed/private CA) ---
CURL_OPTS="-sk"
