# NiFi Site-to-Site Flow (DigitalOcean Clusters)

Automated setup of a bidirectional Site-to-Site (S2S) data flow between two NiFi clusters running on DigitalOcean.

## Architecture

```
Cluster 1 (c1h1-c1h4)                          Cluster 2 (c2h1-c2h4)
nifi.c1h*.dev.ymbihq.local:8443                 nifi.c2h*.dev.ymbihq.local:8443

+-----------------------+     S2S (HTTPS)     +----------------------------+
| GenerateFlowFile      |                     | Input Port                 |
| ("Hello from C1"      | ---- push --------> | "from-cluster01"           |
|  every 1 min)         |                     |         |                  |
|                       |                     |   UpdateAttribute          |
|                       |                     |   (add response metadata)  |
| LogResponse           |                     |         |                  |
| (logs attributes)     | <--- pull --------- | Output Port                |
|                       |                     | "to-cluster01"             |
+-----------------------+                     +----------------------------+
```

## Prerequisites

- Both NiFi clusters deployed and running (via `nifi-custom/ansible`)
- Clusters share a common CA (PKI Manager) for mTLS trust
- ZeroTier connectivity between clusters
- DNS resolution for `*.dev.ymbihq.local` (Pi-hole)
- `curl` and `jq` installed locally

## Quick Start

```bash
# Set the NiFi admin password
export NIFI_PASSWORD="your-admin-password"

# Run full setup
./setup.sh
```

## Step-by-Step

```bash
export NIFI_PASSWORD="your-admin-password"

# 1. Create input port on cluster2
./scripts/01-create-input-port-c2.sh

# 2. Create processing flow on cluster2 (UpdateAttribute + output port)
./scripts/02-create-processing-flow-c2.sh

# 3. Create Remote Process Group on cluster1 pointing to cluster2
./scripts/03-create-rpg-c1.sh

# 4. Create GenerateFlowFile + LogAttribute on cluster1, wire to RPG
./scripts/04-create-generator-c1.sh

# 5. Start all components on both clusters
./scripts/05-start-all.sh
```

## Verify & Teardown

```bash
# Check S2S connectivity and flow status
./scripts/verify-s2s.sh

# Remove all S2S components from both clusters
./scripts/teardown.sh
```

## Configuration

Edit `config.sh` to change cluster URLs, port names, or flow parameters:

| Variable | Default | Description |
|----------|---------|-------------|
| `C1_API_URL` | `https://nifi.c1h1.dev.ymbihq.local:8443` | Cluster 1 API endpoint |
| `C2_API_URL` | `https://nifi.c2h1.dev.ymbihq.local:8443` | Cluster 2 API endpoint |
| `S2S_TARGET_URI` | `https://nifi.c2h1.dev.ymbihq.local:8443` | RPG target URI |
| `NIFI_USERNAME` | `admin` | NiFi username |
| `NIFI_PASSWORD` | (required env var) | NiFi password |
| `GENERATE_INTERVAL` | `1 min` | FlowFile generation interval |
| `INPUT_PORT_NAME` | `from-cluster01` | Cluster 2 input port name |
| `OUTPUT_PORT_NAME` | `to-cluster01` | Cluster 2 output port name |

## Cluster Details

### Cluster 1

| Host | ZeroTier IP | FQDN |
|------|-------------|------|
| c1h1 | 10.2.0.151 | nifi.c1h1.dev.ymbihq.local |
| c1h2 | 10.2.0.152 | nifi.c1h2.dev.ymbihq.local |
| c1h3 | 10.2.0.153 | nifi.c1h3.dev.ymbihq.local |
| c1h4 | 10.2.0.154 | nifi.c1h4.dev.ymbihq.local |

### Cluster 2

| Host | ZeroTier IP | FQDN |
|------|-------------|------|
| c2h1 | 10.2.0.161 | nifi.c2h1.dev.ymbihq.local |
| c2h2 | 10.2.0.162 | nifi.c2h2.dev.ymbihq.local |
| c2h3 | 10.2.0.163 | nifi.c2h3.dev.ymbihq.local |
| c2h4 | 10.2.0.164 | nifi.c2h4.dev.ymbihq.local |

### Ports

| Port | Purpose |
|------|---------|
| 8443 | HTTPS UI, REST API, and S2S (HTTP transport) |
| 10443 | Site-to-Site (RAW transport, currently disabled) |
| 11443 | Cluster node protocol |
| 6342 | Load balancing |
