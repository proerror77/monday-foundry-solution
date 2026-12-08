#!/usr/bin/env bash
# Strictly read-only status & ledger checker for Strategy B v2 Paper runner on `bybit-100usd-paper-tokyo`.
# NEVER prints public IPs, NEVER touches `eigos-tokyo-mvp`.
set -Eeuo pipefail

IP="$(aliyun ecs DescribeInstances --RegionId ap-northeast-1 --InstanceName bybit-100usd-paper-tokyo | python3 -c 'import json,sys; print(json.load(sys.stdin)["Instances"]["Instance"][0]["PublicIpAddress"]["IpAddress"][0])')"
ssh -i ~/.ssh/id_ed25519 -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "root@${IP}" '
echo "=== systemd ==="
systemctl is-active bybit-strategy-b-paper.service
echo "=== status.json ==="
cat /opt/bybit-paper/strategy-b-paper/state/status.json 2>/dev/null || echo "(warming up)"
echo "=== last 5 trades ==="
tail -n 5 /opt/bybit-paper/strategy-b-paper/state/trades.jsonl 2>/dev/null || echo "(no closed trades yet)"
echo "=== last 3 signal heartbeats ==="
tail -n 3 /opt/bybit-paper/strategy-b-paper/state/signals.jsonl 2>/dev/null || echo "(no signals yet)"
'
