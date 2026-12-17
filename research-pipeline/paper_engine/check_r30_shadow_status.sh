#!/usr/bin/env bash
# Strictly read-only status & shadow trade checker for RSI-R30 Live L2+OFP Shadow runner on `bybit-100usd-paper-tokyo`.
# NEVER prints public IPs, NEVER mutates any runtime or service.
set -Eeuo pipefail

IP="$(aliyun ecs DescribeInstances --RegionId ap-northeast-1 --InstanceName bybit-100usd-paper-tokyo | python3 -c 'import json,sys; print(json.load(sys.stdin)["Instances"]["Instance"][0]["PublicIpAddress"]["IpAddress"][0])')"
ssh -i ~/.ssh/id_ed25519 -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "root@${IP}" '
echo "=== systemd ==="
systemctl is-active bybit-r30-ofp-l2-shadow.service bybit-strategy-b-paper.service bybit-monday-l2-shadow.service
echo "=== status.json ==="
cat /opt/bybit-paper/r30-ofp-l2-shadow/state/status.json 2>/dev/null || echo "(warming up)"
echo "=== last 10 log lines ==="
tail -n 10 /opt/bybit-paper/r30-ofp-l2-shadow/state/runner.log 2>/dev/null || true
echo "=== last 5 shadow trades ==="
tail -n 5 /opt/bybit-paper/r30-ofp-l2-shadow/state/trades.jsonl 2>/dev/null || echo "(no shadow trades yet)"
'
