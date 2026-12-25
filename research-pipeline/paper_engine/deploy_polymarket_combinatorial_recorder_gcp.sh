#!/usr/bin/env bash
# Deploy isolated read-only Polymarket Combinatorial Shock-Window L2 Recorder
# (`monday-polymarket-combinatorial-l2-recorder.service`) on `monday-control-plane-gcp`.
#
# SHADOW_ONLY_ZERO_REAL_MONEY:
#   - Zero private keys, zero order signing, zero execution authority
#   - Read-only public Polymarket Gamma/CLOB L2 + public Bybit/Binance BTC 1m shock probe
#   - Isolated state dir `/var/lib/monday-polymarket-combinatorial-l2`
#   - Does NOT restart or modify any existing MondayV3, collector, or trading service
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCANNER_SRC="$SCRIPT_DIR/polymarket_combinatorial_l2_scanner.py"
REPLAY_SRC="$SCRIPT_DIR/polymarket_maker_markout_replay.py"

GCP_HOST="${GCP_HOST:-monday-control-plane-gcp}"
GCP_ZONE="${GCP_ZONE:-asia-northeast1-b}"
REMOTE_APP_DIR="/opt/monday-polymarket-combinatorial-l2"
REMOTE_STATE_DIR="/var/lib/monday-polymarket-combinatorial-l2"
SERVICE_NAME="monday-polymarket-combinatorial-l2-recorder.service"
INTERVAL_SECS="${INTERVAL_SECS:-60}"
SHOCK_INTERVAL_SECS="${SHOCK_INTERVAL_SECS:-10}"
SHOCK_HOLD_SECS="${SHOCK_HOLD_SECS:-300}"
GAMMA_REFRESH_SECS="${GAMMA_REFRESH_SECS:-600}"
SOURCE_REV="$(git -C "$SCRIPT_DIR/../.." rev-parse HEAD 2>/dev/null || echo unknown)"

if [[ ! -f "$SCANNER_SRC" || ! -f "$REPLAY_SRC" ]]; then
  echo "ERROR: Missing scanner or replay source files in $SCRIPT_DIR" >&2
  exit 1
fi

SCANNER_SHA="$(shasum -a 256 "$SCANNER_SRC" | awk '{print $1}')"
REPLAY_SHA="$(shasum -a 256 "$REPLAY_SRC" | awk '{print $1}')"

echo "=== [1/4] Upload SHA-256 verified read-only recorder & replay engine to ${GCP_HOST} ==="
gcloud compute scp --zone="$GCP_ZONE" \
  "$SCANNER_SRC" "$REPLAY_SRC" \
  "${GCP_HOST}:/tmp/"

echo "=== [2/4] Install isolated directories, verify SHA-256, and bind RELEASE_INFO.json ==="
gcloud compute ssh "$GCP_HOST" --zone="$GCP_ZONE" --command="
set -Eeuo pipefail
sudo install -d -o monday -g monday -m 0750 '${REMOTE_APP_DIR}' '${REMOTE_STATE_DIR}' '${REMOTE_STATE_DIR}/state'
sudo install -o monday -g monday -m 0750 /tmp/polymarket_combinatorial_l2_scanner.py '${REMOTE_APP_DIR}/polymarket_combinatorial_l2_scanner.py'
sudo install -o monday -g monday -m 0750 /tmp/polymarket_maker_markout_replay.py '${REMOTE_APP_DIR}/polymarket_maker_markout_replay.py'
rm -f /tmp/polymarket_combinatorial_l2_scanner.py /tmp/polymarket_maker_markout_replay.py

ACTUAL_SCANNER_SHA=\$(sha256sum '${REMOTE_APP_DIR}/polymarket_combinatorial_l2_scanner.py' | awk '{print \$1}')
ACTUAL_REPLAY_SHA=\$(sha256sum '${REMOTE_APP_DIR}/polymarket_maker_markout_replay.py' | awk '{print \$1}')
if [[ \"\$ACTUAL_SCANNER_SHA\" != '${SCANNER_SHA}' || \"\$ACTUAL_REPLAY_SHA\" != '${REPLAY_SHA}' ]]; then
  echo 'ERROR: Remote SHA-256 mismatch!' >&2
  exit 1
fi

sudo tee '${REMOTE_STATE_DIR}/RELEASE_INFO.json' >/dev/null <<EOF
{
  \"service\": \"${SERVICE_NAME}\",
  \"mode\": \"SHADOW_ONLY_ZERO_REAL_MONEY\",
  \"source_revision\": \"${SOURCE_REV}\",
  \"scanner_sha256\": \"${SCANNER_SHA}\",
  \"replay_sha256\": \"${REPLAY_SHA}\",
  \"deployed_utc\": \"\$(date -u +%Y-%m-%dT%H:%M:%SZ)\"
}
EOF
sudo chown monday:monday '${REMOTE_STATE_DIR}/RELEASE_INFO.json'
sudo chmod 0640 '${REMOTE_STATE_DIR}/RELEASE_INFO.json'
"

echo "=== [3/4] Install and start hardened systemd service (${SERVICE_NAME}) ==="
gcloud compute ssh "$GCP_HOST" --zone="$GCP_ZONE" --command="
set -Eeuo pipefail
sudo tee '/etc/systemd/system/${SERVICE_NAME}' >/dev/null <<EOF
[Unit]
Description=Monday Read-Only Polymarket Combinatorial Shock-Window L2 Recorder (SHADOW_ONLY_ZERO_REAL_MONEY)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=monday
Group=monday
WorkingDirectory=${REMOTE_STATE_DIR}
ExecStart=/usr/bin/python3 -u ${REMOTE_APP_DIR}/polymarket_combinatorial_l2_scanner.py --daemon --state-dir ${REMOTE_STATE_DIR}/state --status-json ${REMOTE_STATE_DIR}/status.json --event-limit 80 --max-events 14 --max-legs 32 --workers 12 --top-depth-levels 5 --interval-secs ${INTERVAL_SECS} --shock-interval-secs ${SHOCK_INTERVAL_SECS} --shock-hold-secs ${SHOCK_HOLD_SECS} --gamma-refresh-secs ${GAMMA_REFRESH_SECS}
KillSignal=SIGINT
Restart=always
RestartSec=10
Nice=10
CPUQuota=20%
MemoryMax=256M
UMask=0027
PrivateTmp=true
NoNewPrivileges=true
ProtectSystem=strict
ReadWritePaths=${REMOTE_STATE_DIR}

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable '${SERVICE_NAME}'
sudo systemctl restart '${SERVICE_NAME}'
"

echo "=== [4/4] Wait for first live L2 snapshot and read back status + hash chain ==="
gcloud compute ssh "$GCP_HOST" --zone="$GCP_ZONE" --command="
set -Eeuo pipefail
for i in \$(seq 1 20); do
  if sudo test -s '${REMOTE_STATE_DIR}/status.json'; then
    break
  fi
  sleep 2
done
sudo systemctl is-active '${SERVICE_NAME}'
echo '--- RELEASE_INFO.json ---'
sudo cat '${REMOTE_STATE_DIR}/RELEASE_INFO.json'
echo '--- status.json ---'
sudo cat '${REMOTE_STATE_DIR}/status.json'
echo '--- snapshot lines ---'
sudo wc -l '${REMOTE_STATE_DIR}/state/snapshots.jsonl'
"
