#!/bin/bash
# Run all steps in sequence to set up the S2S flow between clusters
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "============================================"
echo "  NiFi Site-to-Site Flow Setup"
echo "============================================"
echo ""
echo "This will create a bidirectional S2S flow:"
echo ""
echo "  Cluster 1 (c1):  GenerateFlowFile -> RPG ---push---> Cluster 2"
echo "  Cluster 2 (c2):  InputPort -> UpdateAttribute -> OutputPort"
echo "  Cluster 1 (c1):  RPG <---pull--- Cluster 2 -> LogAttribute"
echo ""
read -rp "Continue? [y/N] " confirm
[ "$confirm" = "y" ] || [ "$confirm" = "Y" ] || { echo "Aborted."; exit 0; }

echo ""

bash "${SCRIPT_DIR}/scripts/01-create-input-port-c2.sh"
echo ""

bash "${SCRIPT_DIR}/scripts/02-create-processing-flow-c2.sh"
echo ""

bash "${SCRIPT_DIR}/scripts/03-create-rpg-c1.sh"
echo ""

bash "${SCRIPT_DIR}/scripts/04-create-generator-c1.sh"
echo ""

bash "${SCRIPT_DIR}/scripts/05-start-all.sh"
echo ""

echo "============================================"
echo "  Setup complete! Running verification..."
echo "============================================"
echo ""

bash "${SCRIPT_DIR}/scripts/verify-s2s.sh"
