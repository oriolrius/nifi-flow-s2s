# NiFi Flow S2S

## Project
Bash automation for NiFi Site-to-Site (S2S) bidirectional flow between two DigitalOcean NiFi clusters

## Structure
- `config.sh` - cluster URLs, credentials, flow parameters
- `setup.sh` - orchestrator (runs scripts 01-05 + verify)
- `scripts/utils.sh` - shared helpers (auth, API calls, output)
- `scripts/01-05*.sh` - setup steps (order matters)
- `scripts/verify-s2s.sh` - status checker
- `scripts/teardown.sh` - full cleanup

## Key Patterns
- All NiFi REST API calls go through `utils.sh:nifi_api()`
- Every mutation requires fetching `revision.version` first (optimistic locking)
- NiFi 2.x: remote port revisions come from parent RPG, not individual port endpoints
- Startup order: Cluster 2 (receiver) first, then Cluster 1 (sender)
- S2S uses HTTP transport over HTTPS port 8443

## Infrastructure
- Cluster 1 (sender): `nifi.c1h{1-4}.dev.ymbihq.local` (10.2.0.151-154)
- Cluster 2 (receiver): `nifi.c2h{1-4}.dev.ymbihq.local` (10.2.0.161-164)
- Shared CA from PKI Manager (CA ID: b4260967-d2f9-401f-8820-7621e09d1f7d)

## Running
```bash
export NIFI_PASSWORD="..."
./setup.sh              # full deploy
./scripts/teardown.sh   # full cleanup
```

## Conventions
- Conventional commits via commitizen (`cz bump`)
- `set -euo pipefail` in all scripts
- Tag format: `v$version`
