#!/usr/bin/env bash
# Deploy Strategy B (Long-Only bps_200+120 GBDT-Top50) PAPER-ONLY runner to Aliyun Tokyo (`bybit-100usd-paper-tokyo`).
# STRICTLY PAPER MODE: zero private API keys, zero order signing, read-only public Bybit WS/REST only.
# NEVER touches `eigos-tokyo-mvp` or any real-money trader.
set -Eeuo pipefail

PIPE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUNS_ROOT="${RSI_RUNS_ROOT:-$PIPE_ROOT/runs}"
RUN_DIR="${STRATEGY_B_RUN_DIR:-$RUNS_ROOT/rsi-r8-hardened-wick-20261208}"
MODEL_FILE="$RUN_DIR/extracted/out/model_v2/strategy_b_gbdt_v2.json"
MANIFEST_FILE="$RUN_DIR/extracted/out/model_v2/model_manifest_v2.json"
RUNNER_FILE="$PIPE_ROOT/paper_engine/strategy_b_paper_runner.py"
DEPTHS_ARG="${STRATEGY_B_DEPTHS:-200}"

if [[ ! -f "$MODEL_FILE" || ! -f "$MANIFEST_FILE" ]]; then
  echo "ERROR: Frozen model files not found at $MODEL_FILE" >&2
  exit 1
fi

MODEL_SHA="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["model_sha256"])' "$MANIFEST_FILE")"
ACTUAL_SHA="$(shasum -a 256 "$MODEL_FILE" | awk '{print $1}')"
if [[ "$MODEL_SHA" != "$ACTUAL_SHA" ]]; then
  echo "ERROR: Model SHA mismatch ($ACTUAL_SHA != $MODEL_SHA)" >&2
  exit 1
fi

# Require explicit owner approval flag (`DEPLOY_PAPER_APPROVED=1`) — NEVER auto-deploy without approval!
if [[ "${DEPLOY_PAPER_APPROVED:-0}" != "1" ]]; then
  echo "REFUSED: Set DEPLOY_PAPER_APPROVED=1 after explicit owner approval." >&2
  exit 2
fi

IP="$(aliyun ecs DescribeInstances --RegionId ap-northeast-1 --InstanceName bybit-100usd-paper-tokyo | python3 -c 'import json,sys; print(json.load(sys.stdin)["Instances"]["Instance"][0]["PublicIpAddress"]["IpAddress"][0])')"
SSH=(ssh -i ~/.ssh/id_ed25519 -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "root@${IP}")
SCP=(scp -i ~/.ssh/id_ed25519 -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

echo "=== [1/4] Prepare isolated Paper venv on bybit-100usd-paper-tokyo ==="
"${SSH[@]}" 'dpkg -s python3.12-venv libgomp1 >/dev/null 2>&1 || (DEBIAN_FRONTEND=noninteractive apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq python3.12-venv libgomp1); mkdir -p /opt/bybit-paper/strategy-b-paper/state && if [[ ! -d /opt/bybit-paper/strategy-b-paper/venv ]]; then python3 -m venv /opt/bybit-paper/strategy-b-paper/venv; fi && /opt/bybit-paper/strategy-b-paper/venv/bin/pip install -q --upgrade pip && /opt/bybit-paper/strategy-b-paper/venv/bin/pip install -q numpy lightgbm requests websockets'

echo "=== [2/4] Upload SHA-256-verified frozen model & Paper runner ==="
"${SCP[@]}" "$MODEL_FILE" "$MANIFEST_FILE" "$RUNNER_FILE" "root@${IP}:/opt/bybit-paper/strategy-b-paper/"

echo "=== [3/4] Install & start systemd service (bybit-strategy-b-paper.service, PAPER ONLY) ==="
"${SSH[@]}" "cat > /etc/systemd/system/bybit-strategy-b-paper.service <<EOF
[Unit]
Description=Monday Strategy B (Long-Only Deep Wick GBDT-Top50) PAPER-ONLY Runner
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/bybit-paper/strategy-b-paper
Environment=STRATEGY_B_MODEL=/opt/bybit-paper/strategy-b-paper/strategy_b_gbdt_v2.json
Environment=STRATEGY_B_MODEL_SHA256=${MODEL_SHA}
Environment=STRATEGY_B_DEPTHS=${DEPTHS_ARG}
Environment=STRATEGY_B_STATE_DIR=/opt/bybit-paper/strategy-b-paper/state
ExecStart=/opt/bybit-paper/strategy-b-paper/venv/bin/python -u /opt/bybit-paper/strategy-b-paper/strategy_b_paper_runner.py
Restart=always
RestartSec=5
StandardOutput=append:/opt/bybit-paper/strategy-b-paper/state/runner.log
StandardError=append:/opt/bybit-paper/strategy-b-paper/state/runner.log

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable bybit-strategy-b-paper.service
systemctl restart bybit-strategy-b-paper.service
sleep 12
systemctl is-active bybit-strategy-b-paper.service"

echo "=== [4/4] Verify live Paper warmup & heartbeat ==="
"${SSH[@]}" 'tail -n 20 /opt/bybit-paper/strategy-b-paper/state/runner.log && echo "--- status.json ---" && cat /opt/bybit-paper/strategy-b-paper/state/status.json 2>/dev/null || true'
