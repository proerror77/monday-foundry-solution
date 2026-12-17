#!/usr/bin/env bash
# Deploy RSI-R30 Live Read-Only Dual-Venue L2+OFP 5-Book Shadow Engine to Aliyun Tokyo (`bybit-100usd-paper-tokyo`).
# STRICTLY SHADOW-ONLY: ZERO private API keys, ZERO order signing, ZERO real capital, ZERO PyTorch runtime.
# NEVER touches `bybit-strategy-b-paper`, `bybit-monday-l2-shadow`, `monday23-*`, or any live trader.
set -Eeuo pipefail

if [[ "${DEPLOY_R30_SHADOW_APPROVED:-0}" != "1" ]]; then
  echo "REFUSED: Set DEPLOY_R30_SHADOW_APPROVED=1 after explicit owner approval." >&2
  exit 2
fi

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
LIB_DIR="$(cd "$SCRIPT_DIR/../lib" && pwd)"
BUNDLE_DIR="${R30_LOCAL_BUNDLE_DIR:-${HOME}/Documents/monday-research/rsi-pipeline/runs/foundry-r30-ofp-cascade-20261217/r30_v3_numpy_shadow_bundle}"
MANIFEST="$BUNDLE_DIR/r30_v3_shadow_manifest.json"
WEIGHTS="$BUNDLE_DIR/r30_v3_numpy_weights.npz"

if [[ ! -f "$MANIFEST" || ! -f "$WEIGHTS" ]]; then
  echo "ERROR: Exported Pure-NumPy shadow bundle not found in $BUNDLE_DIR" >&2
  exit 1
fi

EXPECTED_SHA="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["numpy_weights_sha256"])' "$MANIFEST")"
ACTUAL_SHA="$(shasum -a 256 "$WEIGHTS" | awk '{print $1}')"
if [[ "$EXPECTED_SHA" != "$ACTUAL_SHA" ]]; then
  echo "ERROR: Weights SHA mismatch ($ACTUAL_SHA != $EXPECTED_SHA)" >&2
  exit 1
fi

IP="$(aliyun ecs DescribeInstances --RegionId ap-northeast-1 --InstanceName bybit-100usd-paper-tokyo | python3 -c 'import json,sys; print(json.load(sys.stdin)["Instances"]["Instance"][0]["PublicIpAddress"]["IpAddress"][0])')"
SSH=(ssh -i ~/.ssh/id_ed25519 -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "root@${IP}")
SCP=(scp -i ~/.ssh/id_ed25519 -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

echo "=== [1/4] Prepare isolated directory on bybit-100usd-paper-tokyo ==="
"${SSH[@]}" 'mkdir -p /opt/bybit-paper/r30-ofp-l2-shadow/{bundle,lib,state}'

echo "=== [2/4] Upload SHA-256-verified Pure-NumPy bundle & read-only shadow runner ==="
"${SCP[@]}" "$MANIFEST" "$WEIGHTS" "root@${IP}:/opt/bybit-paper/r30-ofp-l2-shadow/bundle/"
"${SCP[@]}" "$LIB_DIR/numpy_r30_dl_infer.py" "root@${IP}:/opt/bybit-paper/r30-ofp-l2-shadow/lib/"
"${SCP[@]}" "$SCRIPT_DIR/r30_ofp_l2_shadow_runner.py" "root@${IP}:/opt/bybit-paper/r30-ofp-l2-shadow/"

echo "=== [3/4] Install & start systemd unit (bybit-r30-ofp-l2-shadow.service, SHADOW ONLY) ==="
"${SSH[@]}" 'cat > /etc/systemd/system/bybit-r30-ofp-l2-shadow.service <<EOF
[Unit]
Description=Monday RSI-R30 Live Read-Only Dual-Venue L2+OFP 5-Book Shadow Engine (ZERO REAL MONEY)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/bybit-paper/r30-ofp-l2-shadow
Environment=R30_SHADOW_BUNDLE_DIR=/opt/bybit-paper/r30-ofp-l2-shadow/bundle
Environment=R30_SHADOW_STATE_DIR=/opt/bybit-paper/r30-ofp-l2-shadow/state
Environment=OMP_NUM_THREADS=1
Environment=OPENBLAS_NUM_THREADS=1
MemoryMax=280M
ExecStart=/opt/bybit-paper/strategy-b-paper/venv/bin/python -u /opt/bybit-paper/r30-ofp-l2-shadow/r30_ofp_l2_shadow_runner.py
Restart=always
RestartSec=5
StandardOutput=append:/opt/bybit-paper/r30-ofp-l2-shadow/state/runner.log
StandardError=append:/opt/bybit-paper/r30-ofp-l2-shadow/state/runner.log

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable bybit-r30-ofp-l2-shadow.service
systemctl restart bybit-r30-ofp-l2-shadow.service
sleep 15
systemctl is-active bybit-r30-ofp-l2-shadow.service'

echo "=== [4/4] Independent Readback: runner.log, status.json, RSS, and co-located services ==="
"${SSH[@]}" 'tail -n 20 /opt/bybit-paper/r30-ofp-l2-shadow/state/runner.log && echo "--- status.json ---" && cat /opt/bybit-paper/r30-ofp-l2-shadow/state/status.json && echo "--- memory & sibling services ---" && free -h && systemctl is-active bybit-strategy-b-paper.service bybit-monday-l2-shadow.service bybit-r30-ofp-l2-shadow.service'
