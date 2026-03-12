# NiFi Site-to-Site Flow Between DigitalOcean Clusters

This project documents and automates a bidirectional **Site-to-Site (S2S)** data flow between two independent Apache NiFi clusters deployed on DigitalOcean droplets, connected via ZeroTier VPN.

---

## Table of Contents

- [Overview](#overview)
- [Flow Details — Live Screenshots and Configuration](#flow-details--live-screenshots-and-configuration)
- [How Site-to-Site Works](#how-site-to-site-works)
- [How NiFi Clustering Works](#how-nifi-clustering-works)
- [Infrastructure](#infrastructure)
- [Prerequisites](#prerequisites)
- [Authentication](#authentication)
- [Manual Setup Guide](#manual-setup-guide)
  - [Step 1: Create Input Port on Cluster 2](#step-1-create-input-port-on-cluster-2)
  - [Step 2: Create Processing Flow on Cluster 2](#step-2-create-processing-flow-on-cluster-2)
  - [Step 3: Create Remote Process Group on Cluster 1](#step-3-create-remote-process-group-on-cluster-1)
  - [Step 4: Create the Sender Flow on Cluster 1](#step-4-create-the-sender-flow-on-cluster-1)
  - [Step 5: Start Everything](#step-5-start-everything)
- [Verification](#verification)
- [Teardown](#teardown)
- [Automated Setup](#automated-setup)
- [Troubleshooting](#troubleshooting)

---

## Overview

The flow implements a request-response pattern between two NiFi clusters:

![S2S Flow Overview](docs/s2s-flow-overview.png)

**What happens:**

1. Cluster 1 generates a FlowFile every minute with text `"Hello from Cluster1"`.
2. The FlowFile is pushed to Cluster 2 via the Remote Process Group (RPG) using S2S over HTTPS.
3. Cluster 2 receives it on the `from-cluster01` Input Port, routes it through an `UpdateAttribute` processor that stamps response metadata (`processed.by=cluster02`, `response.status=SUCCESS`, etc.).
4. The enriched FlowFile is placed on the `to-cluster01` Output Port.
5. Cluster 1's RPG pulls the response back and routes it to a `LogAttribute` processor that logs all attributes.

---

## Flow Details — Live Screenshots and Configuration

### Cluster 1 — Sender Flow

![Cluster 1 Flow — NiFi UI](docs/screenshot-cluster1-flow.png)

The sender flow on Cluster 1 has three components connected in a vertical pipeline:

#### GenerateFlowFile

| Setting | Value |
|---------|-------|
| Type | `org.apache.nifi.processors.standard.GenerateFlowFile` |
| Scheduling | Timer-driven, every **1 min** |
| Execution | **All Nodes** (runs independently on each of the 4 nodes = 4 FlowFiles/min) |
| Custom Text | `Hello from Cluster1` |
| Data Format | Text |
| Batch Size | 1 |
| Concurrent Tasks | 1 |

This processor creates a FlowFile with the text `"Hello from Cluster1"` as its content. Because execution is set to "All Nodes", every node in the cluster produces one FlowFile per minute independently.

The `success` relationship connects to the RPG's remote input port `from-cluster01`.

#### Remote Process Group (RPG)

| Setting | Value |
|---------|-------|
| Target URI | `https://nifi.c2h1.dev.ymbihq.local:8443` |
| Transport Protocol | **HTTP** (S2S over HTTPS, port 8443) |
| Communications Timeout | 30 sec |
| Yield Duration | 10 sec |
| State | **Transmitting** |

The RPG represents the connection to Cluster 2. It has two remote ports enabled:

| Remote Port | Direction | Compression | Concurrent Tasks |
|-------------|-----------|:-----------:|:----------------:|
| `from-cluster01` | Push (C1 → C2) | Off | 1 |
| `to-cluster01` | Pull (C2 → C1) | Off | 1 |

**How it works:** The RPG calls `GET /nifi-api/site-to-site` on the target URI to discover all Cluster 2 nodes. It then load-balances FlowFiles across all discovered peers. The screenshot shows `Sent: 20 (380 bytes) → 1` and `Received: 1 → 20 (380 bytes)` in the last 5 minutes, confirming bidirectional data flow.

#### LogResponse

| Setting | Value |
|---------|-------|
| Type | `org.apache.nifi.processors.standard.LogAttribute` |
| Scheduling | Timer-driven, 0 sec (event-driven) |
| Execution | **All Nodes** |
| Log Level | info |
| Log Payload | **true** |
| Log FlowFile Properties | true |
| Output Format | Line per Attribute |
| Auto-terminated | `success` |

This processor receives FlowFiles that come back from Cluster 2 (via the RPG's remote output port `to-cluster01`). It logs every attribute and the payload content to the NiFi application log at INFO level. The `success` relationship is auto-terminated since there's no downstream processor.

### Cluster 2 — Receiver / Processor Flow

![Cluster 2 Flow — NiFi UI](docs/screenshot-cluster2-flow.png)

The receiver flow on Cluster 2 is a three-component pipeline:

#### Input Port: `from-cluster01`

| Setting | Value |
|---------|-------|
| Allow Remote Access | **true** |
| Concurrent Tasks | 1 |
| State | RUNNING |

This is a root-level Input Port that accepts FlowFiles arriving via S2S. The `allowRemoteAccess: true` setting makes it visible to remote RPGs during peer negotiation. Without this flag, the port would be invisible to external clusters.

#### Add-Response-Metadata (UpdateAttribute)

| Setting | Value |
|---------|-------|
| Type | `org.apache.nifi.processors.attributes.UpdateAttribute` |
| Scheduling | Timer-driven, 0 sec (event-driven) |
| Execution | **All Nodes** |
| Concurrent Tasks | 1 |

**Dynamic properties (attributes added to each FlowFile):**

| Attribute | Value | Description |
|-----------|-------|-------------|
| `processed.by` | `cluster02` | Static string identifying which cluster processed it |
| `processed.timestamp` | `${now()}` | NiFi Expression Language — evaluates to the current timestamp at processing time |
| `response.status` | `SUCCESS` | Static string confirming successful processing |

This processor stamps metadata onto each FlowFile before sending it back. These attributes are what Cluster 1's LogResponse processor will log, proving the full round-trip.

The `success` relationship connects to the output port.

#### Output Port: `to-cluster01`

| Setting | Value |
|---------|-------|
| Allow Remote Access | **true** |
| Concurrent Tasks | 1 |
| State | RUNNING |

This root-level Output Port makes processed FlowFiles available for remote pull by Cluster 1's RPG. When the RPG on Cluster 1 has the `to-cluster01` remote output port enabled, it periodically pulls completed FlowFiles from here.

### Connection Configuration (Both Clusters)

All connections use the default back-pressure settings:

| Setting | Value |
|---------|-------|
| Back Pressure Object Threshold | 10,000 FlowFiles |
| Back Pressure Data Size Threshold | 1 GB |

These thresholds prevent unbounded queue growth. If a downstream component is slower than the upstream producer, NiFi will stop the upstream component when either threshold is reached.

### Data Flow Logic — Step by Step

1. **GenerateFlowFile** (C1, all 4 nodes) creates 1 FlowFile/min each → 4 FlowFiles/min total
2. Each FlowFile goes into the connection queue labeled `To from-cluster01` → `success`
3. The **RPG** picks up the FlowFile and pushes it via HTTPS to one of Cluster 2's nodes (load-balanced)
4. **Input Port** `from-cluster01` (C2) receives the FlowFile and places it in the queue
5. **Add-Response-Metadata** (C2) adds `processed.by`, `processed.timestamp`, and `response.status` attributes
6. The enriched FlowFile enters the `success` queue toward the **Output Port** `to-cluster01`
7. The **RPG** on C1 pulls the response FlowFile back from C2
8. **LogResponse** (C1) logs all attributes and the payload to NiFi's application log, then auto-terminates

---

## How Site-to-Site Works

Site-to-Site is NiFi's native protocol for transferring FlowFiles between NiFi instances. Understanding its mechanics is essential for debugging.

### The Three Phases

![S2S Protocol Phases](docs/s2s-protocol-phases.png)

**Phase 1 - TLS Handshake (mTLS):** Both clusters present certificates signed by the shared CA. Each side validates the other's certificate against its truststore. If either certificate is not trusted, the connection fails immediately.

**Phase 2 - Peer Negotiation:** Cluster 1's RPG calls `GET /nifi-api/site-to-site` on Cluster 2 to discover all available nodes and their S2S ports. This is why you only need to configure one node's URL in the RPG — NiFi discovers the rest automatically.

**Phase 3 - Data Transfer:** FlowFiles are distributed across all Cluster 2 nodes using load balancing. This happens transparently; the RPG manages connections to all discovered peers.

### Transport Protocols

NiFi supports two S2S transport protocols:

| Protocol | Port | Description |
|----------|------|-------------|
| **HTTP** | 8443 (same as HTTPS UI) | S2S over HTTPS. Simpler — reuses the existing HTTPS port. This is what we use. |
| **RAW** | 10443 (dedicated) | Binary protocol on a separate port. Slightly more efficient but requires an extra port. Currently disabled in our config. |

We use **HTTP transport** because it reuses the existing HTTPS port (8443), requires no extra firewall rules, and works well through proxies.

### Key Concepts

| Concept | Description |
|---------|-------------|
| **Input Port** | A root-level port on the receiving cluster that accepts incoming FlowFiles via S2S. Must have `allowRemoteAccess: true`. |
| **Output Port** | A root-level port on the sending cluster that makes FlowFiles available for remote pull. Must have `allowRemoteAccess: true`. |
| **Remote Process Group (RPG)** | A component on the sending cluster that represents a connection to a remote NiFi instance. Contains references to remote Input and Output Ports. |
| **Transmission** | The RPG state that controls whether data is actively being sent/received. Must be set to `TRANSMITTING` for data to flow. |

---

## How NiFi Clustering Works

NiFi uses a **Zero-Leader** clustering model (since NiFi 1.0). It is neither master-slave nor master-master.

> *"Each node in a NiFi cluster performs the same tasks on the data, but each operates on a different set of data."*
> — [Apache NiFi Overview](https://nifi.apache.org/nifi-docs/overview.html)

### Zero-Leader Architecture

The dataflow is **replicated to every node** in the cluster. Each node independently runs its own copy of the flow on different data. There is no central coordinator that assigns work — every node is equal.

![Clustering and Distribution](docs/clustering-and-distribution.png)

### Special Roles (elected by ZooKeeper)

ZooKeeper elects two administrative roles. Neither is a "master" — if the elected node dies, ZooKeeper automatically elects another.

| Role | Responsibility | Elected by |
|------|---------------|------------|
| **Cluster Coordinator** | Receives heartbeats from all nodes, connects/disconnects nodes, replicates UI changes to all nodes | ZooKeeper (auto-failover) |
| **Primary Node** | Runs processors that are configured for "Primary Node" execution only | ZooKeeper (auto-failover) |

### Why GenerateFlowFile Fires 4 Times Per Minute

Since the flow is replicated to all nodes, GenerateFlowFile (scheduled at "1 min") runs independently on **each** of the 4 nodes:

```
c1h1: GenerateFlowFile fires at :48 → creates 1 FlowFile
c1h2: GenerateFlowFile fires at :57 → creates 1 FlowFile
c1h3: GenerateFlowFile fires at :42 → creates 1 FlowFile
c1h4: GenerateFlowFile fires at :23 → creates 1 FlowFile
                                       ─────────────────
                                       = 4 FlowFiles/min (not 1!)
```

To run a processor on only one node, set its execution to **"Primary Node"** instead of **"All Nodes"** in the scheduling configuration.

### How S2S Distributes Data Across Clusters

The RPG does **not** use a fixed mapping like c1h1→c2h1. Instead, it uses load-balanced peer discovery:

> *"The RPG will first connect to the remote instance whose URL is configured to determine which nodes are in the cluster and how busy each node is. This information is then used to load balance the data that is pushed to each node."*
> — [Apache NiFi User Guide](https://nifi.apache.org/nifi-docs/user-guide.html)

The process:

1. RPG is configured with **one URL** (`https://nifi.c2h1.dev.ymbihq.local:8443`)
2. RPG calls `GET /nifi-api/site-to-site` on that URL → discovers **all 4** Cluster 2 nodes
3. RPG distributes FlowFiles across all Cluster 2 nodes based on **load** (weighted by how busy each node is, not strict round-robin)
4. Periodically re-checks to adapt to nodes joining or leaving the cluster

The result is a **full mesh** — every C1 node can send to every C2 node:

*(See full mesh diagram above)*

Each C1 node has its own RPG instance that independently maintains connections to all discovered C2 peers and picks the least-loaded one for each transfer.

### Quick Reference

| Question | Answer |
|----------|--------|
| Clustering model? | **Zero-Leader** — no master, all nodes are equal |
| Who generates data? | **Every node** independently (4 nodes = 4x throughput) |
| Who processes data? | **Every node** that receives data from S2S |
| S2S routing pattern? | **Load-balanced full mesh** — any C1 node to any C2 node |
| What if a node dies? | ZooKeeper detects it, RPG stops sending to it, other nodes continue |
| How to run on one node only? | Set processor execution to **"Primary Node"** |

---

## Infrastructure

### Cluster 1 — Sender

| Host | ZeroTier IP | NiFi FQDN | Role |
|------|-------------|-----------|------|
| c1h1 | 10.2.0.151 | `nifi.c1h1.dev.ymbihq.local` | NiFi + ZooKeeper |
| c1h2 | 10.2.0.152 | `nifi.c1h2.dev.ymbihq.local` | NiFi + ZooKeeper |
| c1h3 | 10.2.0.153 | `nifi.c1h3.dev.ymbihq.local` | NiFi + ZooKeeper |
| c1h4 | 10.2.0.154 | `nifi.c1h4.dev.ymbihq.local` | NiFi only |

### Cluster 2 — Receiver / Processor

| Host | ZeroTier IP | NiFi FQDN | Role |
|------|-------------|-----------|------|
| c2h1 | 10.2.0.161 | `nifi.c2h1.dev.ymbihq.local` | NiFi + ZooKeeper |
| c2h2 | 10.2.0.162 | `nifi.c2h2.dev.ymbihq.local` | NiFi + ZooKeeper |
| c2h3 | 10.2.0.163 | `nifi.c2h3.dev.ymbihq.local` | NiFi + ZooKeeper |
| c2h4 | 10.2.0.164 | `nifi.c2h4.dev.ymbihq.local` | NiFi only |

### Ports

| Port | Purpose | Used by S2S? |
|------|---------|:------------:|
| 8443 | HTTPS UI, REST API, and HTTP S2S transport | Yes |
| 10443 | RAW S2S transport (disabled) | No |
| 11443 | Intra-cluster node protocol | No |
| 6342 | Intra-cluster load balancing | No |
| 2181 | ZooKeeper client (hosts 1-3 only) | No |

### Network Path

S2S traffic flows over ZeroTier between any Cluster 1 node and any Cluster 2 node on port 8443:

![Network Topology](docs/network-topology.png)

---

## Prerequisites

Before starting, verify:

1. **Both clusters are running.** Open the NiFi UI on any node:
   - Cluster 1: `https://nifi.c1h1.dev.ymbihq.local:8443/nifi`
   - Cluster 2: `https://nifi.c2h1.dev.ymbihq.local:8443/nifi`

2. **Shared CA trust is in place.** Both clusters must have certificates signed by the same CA (PKI Manager, CA ID: `b4260967-d2f9-401f-8820-7621e09d1f7d`). Each cluster's truststore must contain this CA certificate.

3. **ZeroTier connectivity.** From your workstation (or any cluster node):
   ```bash
   # Test that cluster1 can reach cluster2
   curl -sk https://nifi.c2h1.dev.ymbihq.local:8443/nifi-api/system-diagnostics
   ```

4. **DNS resolution.** The `*.dev.ymbihq.local` names must resolve (via Pi-hole at `10.2.10.27`):
   ```bash
   nslookup nifi.c1h1.dev.ymbihq.local 10.2.10.27
   nslookup nifi.c2h1.dev.ymbihq.local 10.2.10.27
   ```

5. **Tools installed:** `curl` and `jq`.

---

## Authentication

All API calls require a Bearer token. Obtain one by posting credentials to the `/access/token` endpoint.

```bash
# Set these for all subsequent commands
C1="https://nifi.c1h1.dev.ymbihq.local:8443"
C2="https://nifi.c2h1.dev.ymbihq.local:8443"
USER="admin"
PASS="your-password-here"

# Get tokens
C1_TOKEN=$(curl -sk -X POST "$C1/nifi-api/access/token" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "username=${USER}&password=${PASS}")

C2_TOKEN=$(curl -sk -X POST "$C2/nifi-api/access/token" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "username=${USER}&password=${PASS}")

# Verify (should print token strings, not error JSON)
echo "C1 token: ${C1_TOKEN:0:20}..."
echo "C2 token: ${C2_TOKEN:0:20}..."
```

> **Note:** The `-sk` flags skip TLS certificate verification (`-k`) and suppress the progress bar (`-s`). If your workstation trusts the cluster CA, you can drop `-k`.

From here on, every `curl` command uses:
```bash
-H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json"
```

---

## Manual Setup Guide

### Step 1: Create Input Port on Cluster 2

The Input Port is the entry point for data arriving via S2S. It must be at the **root canvas level** (not inside a Process Group) and must have `allowRemoteAccess: true`.

**Find the root process group ID:**

```bash
C2_ROOT=$(curl -sk "$C2/nifi-api/flow/process-groups/root" \
  -H "Authorization: Bearer $C2_TOKEN" | jq -r '.processGroupFlow.id')

echo "Cluster 2 Root PG: $C2_ROOT"
```

**Create the input port:**

```bash
curl -sk -X POST "$C2/nifi-api/process-groups/${C2_ROOT}/input-ports" \
  -H "Authorization: Bearer $C2_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "revision": {"version": 0},
    "component": {
      "name": "from-cluster01",
      "position": {"x": 0, "y": -200},
      "allowRemoteAccess": true
    }
  }' | jq '{id: .id, name: .component.name, state: .component.state}'
```

Expected output:
```json
{
  "id": "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
  "name": "from-cluster01",
  "state": "STOPPED"
}
```

**Verify it appears in the S2S endpoint:**

```bash
curl -sk "$C2/nifi-api/site-to-site" \
  -H "Authorization: Bearer $C2_TOKEN" | jq '.controller.inputPorts'
```

You should see `from-cluster01` listed. This is the endpoint that Cluster 1's RPG will discover during peer negotiation.

---

### Step 2: Create Processing Flow on Cluster 2

Build the internal flow: **Input Port → UpdateAttribute → Output Port**.

**Create the UpdateAttribute processor:**

```bash
PROC_ID=$(curl -sk -X POST "$C2/nifi-api/process-groups/${C2_ROOT}/processors" \
  -H "Authorization: Bearer $C2_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "revision": {"version": 0},
    "component": {
      "type": "org.apache.nifi.processors.attributes.UpdateAttribute",
      "name": "Add-Response-Metadata",
      "position": {"x": 0, "y": 0},
      "config": {
        "properties": {
          "processed.by": "cluster02",
          "processed.timestamp": "${now()}",
          "response.status": "SUCCESS"
        }
      }
    }
  }' | jq -r '.id')

echo "Processor ID: $PROC_ID"
```

**Create the output port:**

```bash
OUTPUT_PORT_ID=$(curl -sk -X POST "$C2/nifi-api/process-groups/${C2_ROOT}/output-ports" \
  -H "Authorization: Bearer $C2_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "revision": {"version": 0},
    "component": {
      "name": "to-cluster01",
      "position": {"x": 0, "y": 200},
      "allowRemoteAccess": true
    }
  }' | jq -r '.id')

echo "Output Port ID: $OUTPUT_PORT_ID"
```

**Look up the input port ID** (created in Step 1):

```bash
INPUT_PORT_ID=$(curl -sk "$C2/nifi-api/process-groups/${C2_ROOT}/input-ports" \
  -H "Authorization: Bearer $C2_TOKEN" \
  | jq -r '.inputPorts[] | select(.component.name=="from-cluster01") | .id')

echo "Input Port ID: $INPUT_PORT_ID"
```

**Connect Input Port → Processor:**

```bash
curl -sk -X POST "$C2/nifi-api/process-groups/${C2_ROOT}/connections" \
  -H "Authorization: Bearer $C2_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "revision": {"version": 0},
    "component": {
      "source": {"id": "'$INPUT_PORT_ID'", "type": "INPUT_PORT", "groupId": "'$C2_ROOT'"},
      "destination": {"id": "'$PROC_ID'", "type": "PROCESSOR", "groupId": "'$C2_ROOT'"}
    }
  }' | jq '{id: .id, source: .component.source.name, dest: .component.destination.name}'
```

**Connect Processor → Output Port:**

```bash
curl -sk -X POST "$C2/nifi-api/process-groups/${C2_ROOT}/connections" \
  -H "Authorization: Bearer $C2_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "revision": {"version": 0},
    "component": {
      "source": {"id": "'$PROC_ID'", "type": "PROCESSOR", "groupId": "'$C2_ROOT'"},
      "destination": {"id": "'$OUTPUT_PORT_ID'", "type": "OUTPUT_PORT", "groupId": "'$C2_ROOT'"},
      "selectedRelationships": ["success"]
    }
  }' | jq '{id: .id, source: .component.source.name, dest: .component.destination.name}'
```

**Verify the S2S endpoint now shows both ports:**

```bash
curl -sk "$C2/nifi-api/site-to-site" \
  -H "Authorization: Bearer $C2_TOKEN" \
  | jq '{inputPorts: [.controller.inputPorts[].name], outputPorts: [.controller.outputPorts[].name]}'
```

Expected:
```json
{
  "inputPorts": ["from-cluster01"],
  "outputPorts": ["to-cluster01"]
}
```

---

### Step 3: Create Remote Process Group on Cluster 1

The RPG is the bridge between clusters. It connects to Cluster 2's HTTPS endpoint and discovers the available S2S ports.

**Get Cluster 1's root PG:**

```bash
C1_ROOT=$(curl -sk "$C1/nifi-api/flow/process-groups/root" \
  -H "Authorization: Bearer $C1_TOKEN" | jq -r '.processGroupFlow.id')
```

**Create the RPG:**

```bash
RPG_ID=$(curl -sk -X POST "$C1/nifi-api/process-groups/${C1_ROOT}/remote-process-groups" \
  -H "Authorization: Bearer $C1_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "revision": {"version": 0},
    "component": {
      "targetUris": "https://nifi.c2h1.dev.ymbihq.local:8443",
      "position": {"x": 0, "y": -200},
      "transportProtocol": "HTTP",
      "communicationsTimeout": "30 sec",
      "yieldDuration": "10 sec"
    }
  }' | jq -r '.id')

echo "RPG ID: $RPG_ID"
```

**Wait 5 seconds, then check that the RPG discovered Cluster 2's ports:**

```bash
sleep 5
curl -sk "$C1/nifi-api/remote-process-groups/${RPG_ID}" \
  -H "Authorization: Bearer $C1_TOKEN" \
  | jq '{
    targetUri: .component.targetUri,
    connected: .component.transmitting,
    authIssues: .component.authorizationIssues,
    inputPorts: [.component.contents.inputPorts[]? | {name, id, targetRunning}],
    outputPorts: [.component.contents.outputPorts[]? | {name, id, targetRunning}]
  }'
```

Expected output:
```json
{
  "targetUri": "https://nifi.c2h1.dev.ymbihq.local:8443/nifi",
  "connected": false,
  "authIssues": [],
  "inputPorts": [
    {"name": "from-cluster01", "id": "...", "targetRunning": true}
  ],
  "outputPorts": [
    {"name": "to-cluster01", "id": "...", "targetRunning": true}
  ]
}
```

> **If `authIssues` is not empty**, it means the mTLS handshake failed. Check that both clusters share the same CA. See [Troubleshooting](#troubleshooting).

**Save the remote port IDs** (you'll need them for connections):

```bash
REMOTE_INPUT_ID=$(curl -sk "$C1/nifi-api/remote-process-groups/${RPG_ID}" \
  -H "Authorization: Bearer $C1_TOKEN" \
  | jq -r '.component.contents.inputPorts[] | select(.name=="from-cluster01") | .id')

REMOTE_OUTPUT_ID=$(curl -sk "$C1/nifi-api/remote-process-groups/${RPG_ID}" \
  -H "Authorization: Bearer $C1_TOKEN" \
  | jq -r '.component.contents.outputPorts[] | select(.name=="to-cluster01") | .id')

echo "Remote Input Port:  $REMOTE_INPUT_ID"
echo "Remote Output Port: $REMOTE_OUTPUT_ID"
```

**Enable both remote ports for transmission:**

> **NiFi 2.x note:** Individual remote port endpoints (`GET /remote-process-groups/{id}/input-ports/{port-id}`) return HTTP 405. You must get the revision from the **parent RPG** instead. Each PUT to a remote port increments the RPG's revision.

```bash
# Get the RPG revision (used for both port updates)
VER=$(curl -sk "$C1/nifi-api/remote-process-groups/${RPG_ID}" \
  -H "Authorization: Bearer $C1_TOKEN" | jq -r '.revision.version')

# Enable remote input port
curl -sk -X PUT "$C1/nifi-api/remote-process-groups/${RPG_ID}/input-ports/${REMOTE_INPUT_ID}" \
  -H "Authorization: Bearer $C1_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "revision": {"version": '$VER'},
    "remoteProcessGroupPort": {
      "id": "'$REMOTE_INPUT_ID'",
      "groupId": "'$RPG_ID'",
      "concurrentlySchedulableTaskCount": 1,
      "useCompression": false
    }
  }' | jq '{id: .id, connected: .remoteProcessGroupPort.connected}'

# Re-fetch the RPG revision (it incremented after the input port update)
VER=$(curl -sk "$C1/nifi-api/remote-process-groups/${RPG_ID}" \
  -H "Authorization: Bearer $C1_TOKEN" | jq -r '.revision.version')

# Enable remote output port
curl -sk -X PUT "$C1/nifi-api/remote-process-groups/${RPG_ID}/output-ports/${REMOTE_OUTPUT_ID}" \
  -H "Authorization: Bearer $C1_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "revision": {"version": '$VER'},
    "remoteProcessGroupPort": {
      "id": "'$REMOTE_OUTPUT_ID'",
      "groupId": "'$RPG_ID'",
      "concurrentlySchedulableTaskCount": 1,
      "useCompression": false
    }
  }' | jq '{id: .id, connected: .remoteProcessGroupPort.connected}'
```

---

### Step 4: Create the Sender Flow on Cluster 1

**Create the GenerateFlowFile processor:**

```bash
GEN_ID=$(curl -sk -X POST "$C1/nifi-api/process-groups/${C1_ROOT}/processors" \
  -H "Authorization: Bearer $C1_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "revision": {"version": 0},
    "component": {
      "type": "org.apache.nifi.processors.standard.GenerateFlowFile",
      "name": "GenerateFlowFile",
      "position": {"x": 0, "y": -500},
      "config": {
        "schedulingPeriod": "1 min",
        "properties": {
          "generate-ff-custom-text": "Hello from Cluster1",
          "File Size": "0B",
          "Batch Size": "1",
          "Data Format": "Text",
          "Unique FlowFiles": "false",
          "character-set": "UTF-8"
        }
      }
    }
  }' | jq -r '.id')

echo "GenerateFlowFile ID: $GEN_ID"
```

**Create the LogAttribute processor** (to receive and log responses):

```bash
LOG_ID=$(curl -sk -X POST "$C1/nifi-api/process-groups/${C1_ROOT}/processors" \
  -H "Authorization: Bearer $C1_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "revision": {"version": 0},
    "component": {
      "type": "org.apache.nifi.processors.standard.LogAttribute",
      "name": "LogResponse",
      "position": {"x": 0, "y": 100},
      "config": {
        "autoTerminatedRelationships": ["success"],
        "properties": {
          "Log Level": "info",
          "Log Payload": "true"
        }
      }
    }
  }' | jq -r '.id')

echo "LogAttribute ID: $LOG_ID"
```

**Connect GenerateFlowFile → RPG (remote input port):**

```bash
curl -sk -X POST "$C1/nifi-api/process-groups/${C1_ROOT}/connections" \
  -H "Authorization: Bearer $C1_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "revision": {"version": 0},
    "component": {
      "source": {"id": "'$GEN_ID'", "type": "PROCESSOR", "groupId": "'$C1_ROOT'"},
      "destination": {"id": "'$REMOTE_INPUT_ID'", "type": "REMOTE_INPUT_PORT", "groupId": "'$RPG_ID'"},
      "selectedRelationships": ["success"]
    }
  }' | jq '{id: .id}'
```

**Connect RPG (remote output port) → LogAttribute:**

```bash
curl -sk -X POST "$C1/nifi-api/process-groups/${C1_ROOT}/connections" \
  -H "Authorization: Bearer $C1_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "revision": {"version": 0},
    "component": {
      "source": {"id": "'$REMOTE_OUTPUT_ID'", "type": "REMOTE_OUTPUT_PORT", "groupId": "'$RPG_ID'"},
      "destination": {"id": "'$LOG_ID'", "type": "PROCESSOR", "groupId": "'$C1_ROOT'"}
    }
  }' | jq '{id: .id}'
```

---

### Step 5: Start Everything

Components must be started in order: **Cluster 2 first** (so the receiving side is ready), then **Cluster 1**.

#### Start Cluster 2 components

Start input port, processor, and output port. For each component, GET the current revision, then PUT the run status.

```bash
# Helper: start a component by type and ID
start_component() {
  local base_url="$1" token="$2" type="$3" id="$4"
  local ver
  ver=$(curl -sk "$base_url/nifi-api/${type}/${id}" \
    -H "Authorization: Bearer $token" | jq -r '.revision.version')
  curl -sk -X PUT "$base_url/nifi-api/${type}/${id}/run-status" \
    -H "Authorization: Bearer $token" \
    -H "Content-Type: application/json" \
    -d '{"revision": {"version": '$ver'}, "state": "RUNNING"}' | jq -r '.component.state // .status.runStatus'
}

# Start cluster 2: input port, processor, output port
start_component "$C2" "$C2_TOKEN" "input-ports" "$INPUT_PORT_ID"
start_component "$C2" "$C2_TOKEN" "processors" "$PROC_ID"
start_component "$C2" "$C2_TOKEN" "output-ports" "$OUTPUT_PORT_ID"
```

#### Start Cluster 1 components

```bash
# Enable RPG transmission
VER=$(curl -sk "$C1/nifi-api/remote-process-groups/${RPG_ID}" \
  -H "Authorization: Bearer $C1_TOKEN" | jq -r '.revision.version')

curl -sk -X PUT "$C1/nifi-api/remote-process-groups/${RPG_ID}/run-status" \
  -H "Authorization: Bearer $C1_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"revision": {"version": '$VER'}, "state": "TRANSMITTING"}' \
  | jq -r '.status.transmissionStatus'

# Start processors
start_component "$C1" "$C1_TOKEN" "processors" "$GEN_ID"
start_component "$C1" "$C1_TOKEN" "processors" "$LOG_ID"
```

---

## Verification

### Check Cluster 2's S2S endpoint

This is the first thing to check. If the ports don't appear here, the RPG won't discover them.

```bash
curl -sk "$C2/nifi-api/site-to-site" \
  -H "Authorization: Bearer $C2_TOKEN" \
  | jq '{inputPorts: [.controller.inputPorts[] | {name, id}],
         outputPorts: [.controller.outputPorts[] | {name, id}]}'
```

### Check the RPG on Cluster 1

```bash
curl -sk "$C1/nifi-api/remote-process-groups/${RPG_ID}" \
  -H "Authorization: Bearer $C1_TOKEN" \
  | jq '{
    targetUri: .component.targetUri,
    transmitting: .status.transmissionStatus,
    authIssues: .component.authorizationIssues,
    activeThreads: .status.aggregateSnapshot.activeThreadCount,
    sentCount: .status.aggregateSnapshot.flowFilesSent,
    sentSize: .status.aggregateSnapshot.bytesSent,
    receivedCount: .status.aggregateSnapshot.flowFilesReceived,
    receivedSize: .status.aggregateSnapshot.bytesReceived
  }'
```

**What to look for:**
- `transmitting`: should be `"Transmitting"`
- `authIssues`: should be `[]` (empty)
- `sentCount`: should increase over time (one per minute)
- `receivedCount`: should match `sentCount` (responses coming back)

### Check processor status on Cluster 1

```bash
curl -sk "$C1/nifi-api/process-groups/${C1_ROOT}/processors" \
  -H "Authorization: Bearer $C1_TOKEN" \
  | jq '.processors[] | {name: .component.name, state: .status.runStatus,
       in: .status.aggregateSnapshot.flowFilesIn,
       out: .status.aggregateSnapshot.flowFilesOut}'
```

### Check processor status on Cluster 2

```bash
curl -sk "$C2/nifi-api/process-groups/${C2_ROOT}/processors" \
  -H "Authorization: Bearer $C2_TOKEN" \
  | jq '.processors[] | {name: .component.name, state: .status.runStatus,
       in: .status.aggregateSnapshot.flowFilesIn,
       out: .status.aggregateSnapshot.flowFilesOut}'
```

### Check connection queues (are FlowFiles stuck?)

```bash
# Cluster 1 queues
curl -sk "$C1/nifi-api/process-groups/${C1_ROOT}/connections" \
  -H "Authorization: Bearer $C1_TOKEN" \
  | jq '.connections[] | {source: .component.source.name, dest: .component.destination.name,
       queued: .status.aggregateSnapshot.queued}'

# Cluster 2 queues
curl -sk "$C2/nifi-api/process-groups/${C2_ROOT}/connections" \
  -H "Authorization: Bearer $C2_TOKEN" \
  | jq '.connections[] | {source: .component.source.name, dest: .component.destination.name,
       queued: .status.aggregateSnapshot.queued}'
```

### Check NiFi logs for S2S activity

SSH into a Cluster 1 node and look for S2S log entries:

```bash
ssh root@10.2.0.151
docker logs nifi-agent 2>&1 | grep -i "site-to-site\|remote\|transmit" | tail -20
```

On Cluster 2, look for incoming S2S:

```bash
ssh root@10.2.0.161
docker logs nifi-agent 2>&1 | grep -i "site-to-site\|remote\|received" | tail -20
```

### Using the NiFi UI

You can also verify visually:

1. Open **Cluster 1 UI** at `https://nifi.c1h1.dev.ymbihq.local:8443/nifi`
2. The RPG should show a **green transmitting icon** (circular arrows)
3. The connection from GenerateFlowFile to the RPG should show FlowFiles passing through
4. Open **Cluster 2 UI** at `https://nifi.c2h1.dev.ymbihq.local:8443/nifi`
5. The Input Port `from-cluster01` should show incoming FlowFiles
6. The Output Port `to-cluster01` should show outgoing FlowFiles

---

## Teardown

To remove the S2S flow, stop all components first, then delete in reverse order.

**Stop everything:**

```bash
# Stop cluster 1 processors
# (get version, PUT state=STOPPED for each processor and RPG)

# Stop cluster 2 ports and processors
# (get version, PUT state=STOPPED for each component)
```

**Delete in order:**

1. Delete connections (must drop queued FlowFiles first)
2. Delete processors
3. Delete RPG (Cluster 1)
4. Delete ports (Cluster 2)

For each deletion:
```bash
# Example: delete a connection
VER=$(curl -sk "$C1/nifi-api/connections/${CONN_ID}" \
  -H "Authorization: Bearer $C1_TOKEN" | jq -r '.revision.version')

# Drop queued FlowFiles
curl -sk -X POST "$C1/nifi-api/flowfile-queues/${CONN_ID}/drop-requests" \
  -H "Authorization: Bearer $C1_TOKEN"
sleep 2

# Delete
curl -sk -X DELETE "$C1/nifi-api/connections/${CONN_ID}?version=${VER}" \
  -H "Authorization: Bearer $C1_TOKEN"
```

Or use the automated teardown script:
```bash
export NIFI_PASSWORD="your-password"
./scripts/teardown.sh
```

---

## Automated Setup

If you prefer to run everything at once:

```bash
export NIFI_PASSWORD="your-password"

# Full setup (all 5 steps + verification)
./setup.sh

# Or step by step
./scripts/01-create-input-port-c2.sh
./scripts/02-create-processing-flow-c2.sh
./scripts/03-create-rpg-c1.sh
./scripts/04-create-generator-c1.sh
./scripts/05-start-all.sh
./scripts/verify-s2s.sh
```

Edit `config.sh` to change cluster URLs, credentials, or flow parameters.

---

## Troubleshooting

### RPG shows "Authorization Issues"

**Symptom:** The RPG's `authorizationIssues` array is not empty.

**Cause:** The TLS handshake between clusters failed. The most common reasons:

1. **Different CAs.** Both clusters must have their certificates signed by the same CA, and both truststores must contain that CA.
   ```bash
   # Check what CA is in cluster2's truststore
   ssh root@10.2.0.161
   docker exec nifi-agent keytool -list -keystore /opt/nifi/nifi-current/conf/truststore.jks \
     -storepass changeme -v | grep -A2 "Owner:"
   ```

2. **Certificate hostname mismatch.** The RPG target URI must match a SAN (Subject Alternative Name) in cluster2's certificate.
   ```bash
   # Check cluster2's certificate SANs
   echo | openssl s_client -connect nifi.c2h1.dev.ymbihq.local:8443 -servername nifi.c2h1.dev.ymbihq.local 2>/dev/null \
     | openssl x509 -noout -ext subjectAltName
   ```

3. **User identity not authorized.** NiFi may require explicit policies for S2S data transfer. Check the cluster2 policies in the UI: Menu → Policies → "receive data via site-to-site".

### RPG shows no remote ports

**Symptom:** `inputPorts` and `outputPorts` are empty in the RPG status.

**Cause:** Either the ports don't exist on Cluster 2, or they don't have `allowRemoteAccess: true`.

```bash
# Verify on cluster 2
curl -sk "$C2/nifi-api/site-to-site" \
  -H "Authorization: Bearer $C2_TOKEN" | jq '.controller'
```

If the ports are listed here but the RPG can't see them, the RPG might still be initializing. Wait 10-15 seconds and check again.

### FlowFiles stuck in queue before RPG

**Symptom:** The connection from GenerateFlowFile to the RPG shows growing queue count.

**Cause:** The RPG is not transmitting, or the remote port is not running.

1. Check RPG transmission state: should be `"TRANSMITTING"`.
2. Check remote input port state on Cluster 2: should be `"RUNNING"`.
3. Check NiFi logs on Cluster 1 for S2S errors:
   ```bash
   ssh root@10.2.0.151
   docker logs nifi-agent 2>&1 | grep -i "error\|fail\|refused" | tail -20
   ```

### FlowFiles arrive at Cluster 2 but responses don't come back

**Symptom:** Cluster 2's UpdateAttribute processes FlowFiles, but Cluster 1's LogAttribute shows no activity.

**Check:**
1. Is the output port `to-cluster01` running on Cluster 2?
2. Is the remote output port enabled in the RPG on Cluster 1?
3. Is there a connection from the RPG's remote output port to LogAttribute?

### Connection refused / timeout

**Symptom:** RPG can't connect to Cluster 2 at all.

**Check ZeroTier connectivity:**
```bash
# From your workstation or a cluster 1 node
ping 10.2.0.161
curl -sk --connect-timeout 5 https://nifi.c2h1.dev.ymbihq.local:8443/nifi-api/system-diagnostics
```

**Check DNS resolution:**
```bash
nslookup nifi.c2h1.dev.ymbihq.local 10.2.10.27
```

**Check that NiFi is running on Cluster 2:**
```bash
ssh root@10.2.0.161
docker ps | grep nifi
docker logs nifi-agent --tail 20
```
