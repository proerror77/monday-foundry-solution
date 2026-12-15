#!/usr/bin/env bash
# Deploy canonical Monday RSI-R25 Live L2 Orderbook Queue 5-Book Shadow Engine (`bybit-monday-l2-shadow.service`)
# to Aliyun Tokyo (`bybit-100usd-paper-tokyo`), cleanly retiring superseded `bybit-r24-l2-shadow.service`.
# STRICTLY SHADOW/PAPER ONLY: zero private API keys, zero order signing, zero PyTorch runtime (<90 MB RSS),
# NEVER touches `bybit-strategy-b-paper.service`, `bybit-ignition-shadow-radar.service`, or `eigos-tokyo-mvp`.
set -Eeuo pipefail

PIPE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESEARCH_ROOT="${RSI_RESEARCH_ROOT:-$HOME/Documents/monday-research/rsi-pipeline}"
BUNDLE_DIR="${R25_BUNDLE_DIR:-$RESEARCH_ROOT/runs/foundry-r25-deep-allneg-20261215/extracted/shadow_bundle_r25}"
RUNNER_FILE="$PIPE_ROOT/paper_engine/l2_shadow_runner.py"
INFER_FILE="$PIPE_ROOT/lib/numpy_resnet_infer.py"

if [[ "${DEPLOY_PAPER_APPROVED:-0}" != "1" ]]; then
  echo "REFUSED: Set DEPLOY_PAPER_APPROVED=1 after explicit owner approval." >&2
  exit 2
fi

if [[ ! -f "$BUNDLE_DIR/shadow_manifest_r25.json" ]]; then
  echo "ERROR: Verified shadow_manifest_r25.json not found under $BUNDLE_DIR" >&2
  exit 1
fi

python3 - "$BUNDLE_DIR" <<'PY'
import hashlib, json, pathlib, sys
bdir = pathlib.Path(sys.argv[1])
man = json.loads((bdir / "shadow_manifest_r25.json").read_text())
assert man.get("verified") is True, "Bundle not verified"
for fname, info in man["files"].items():
    got = hashlib.sha256((bdir / fname).read_bytes()).hexdigest()
    assert got == info["sha256"], f"SHA mismatch on {fname}: {got} != {info['sha256']}"
print(
    f"LOCAL SHA-256 VERIFIED: {len(man['files'])} files, "
    f"artifact={man.get('foundry_artifact_id', '')}, "
    f"numpy_diff={man['numpy_vs_pytorch_max_abs_diff']:.2e}"
)
PY

IP="$(aliyun ecs DescribeInstances --RegionId ap-northeast-1 --InstanceName bybit-100usd-paper-tokyo | python3 -c 'import json,sys; print(json.load(sys.stdin)["Instances"]["Instance"][0]["PublicIpAddress"]["IpAddress"][0])')"
SSH=(ssh -i ~/.ssh/id_ed25519 -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "root@${IP}")
SCP=(scp -i ~/.ssh/id_ed25519 -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

echo "=== [1/4] Prepare isolated directory on bybit-100usd-paper-tokyo (reusing lightweight venv; zero torch) ==="
"${SSH[@]}" 'mkdir -p /opt/bybit-paper/monday-l2-shadow/bundle /opt/bybit-paper/monday-l2-shadow/state && test -x /opt/bybit-paper/strategy-b-paper/venv/bin/python'

echo "=== [2/4] Upload SHA-256-verified R25 shadow bundle & pure-NumPy 5-book L2 runner ==="
"${SCP[@]}" "$RUNNER_FILE" "$INFER_FILE" "root@${IP}:/opt/bybit-paper/monday-l2-shadow/"
"${SCP[@]}" \
  "$BUNDLE_DIR/shadow_manifest_r25.json" \
  "$BUNDLE_DIR/r25_deep_allneg_lgbm_3seed.json" \
  "$BUNDLE_DIR/r25_deep_allneg_resnet_3seed_numpy.npz" \
  "root@${IP}:/opt/bybit-paper/monday-l2-shadow/bundle/"

echo "=== [3/4] Retire superseded bybit-r24-l2-shadow.service & start canonical bybit-monday-l2-shadow.service (MemoryMax=300M) ==="
"${SSH[@]}" '
if systemctl list-unit-files | grep -q "^bybit-r24-l2-shadow.service"; then
  systemctl stop bybit-r24-l2-shadow.service || true
  systemctl disable bybit-r24-l2-shadow.service || true
  rm -f /etc/systemd/system/bybit-r24-l2-shadow.service
fi
cat > /etc/systemd/system/bybit-monday-l2-shadow.service <<EOF
[Unit]
Description=Monday RSI-R25 Live L2 Orderbook Queue 5-Book Shadow Engine (ZERO REAL MONEY)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/bybit-paper/monday-l2-shadow
Environment=MONDAY_SHADOW_BUNDLE_DIR=/opt/bybit-paper/monday-l2-shadow/bundle
Environment=MONDAY_SHADOW_STATE_DIR=/opt/bybit-paper/monday-l2-shadow/state
Environment=OMP_NUM_THREADS=1
Environment=OPENBLAS_NUM_THREADS=1
MemoryMax=300M
ExecStart=/opt/bybit-paper/strategy-b-paper/venv/bin/python -u /opt/bybit-paper/monday-l2-shadow/l2_shadow_runner.py
Restart=always
RestartSec=5
StandardOutput=append:/opt/bybit-paper/monday-l2-shadow/state/runner.log
StandardError=append:/opt/bybit-paper/monday-l2-shadow/state/runner.log

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable bybit-monday-l2-shadow.service
systemctl restart bybit-monday-l2-shadow.service'

echo "=== [4/4] Verify services active & L2 shadow warmup ==="
"${SSH[@]}" 'sleep 22 && echo "monday-l2-shadow: $(systemctl is-active bybit-monday-l2-shadow.service)" && echo "r24-l2-shadow (retired): $(systemctl is-active bybit-r24-l2-shadow.service || true)" && echo "strategy-b-paper (untouched): $(systemctl is-active bybit-strategy-b-paper.service)" && free -h && echo "--- runner.log ---" && tail -n 15 /opt/bybit-paper/monday-l2-shadow/state/runner.log && echo "--- status.json ---" && cat /opt/bybit-paper/monday-l2-shadow/state/status.json 2>/dev/null || echo "(still warming up)"'
