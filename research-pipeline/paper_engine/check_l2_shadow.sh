#!/usr/bin/env bash
# Strictly read-only status & L2 queue shadow checker for `bybit-monday-l2-shadow.service` on `bybit-100usd-paper-tokyo`.
# NEVER prints public IPs, NEVER touches `eigos-tokyo-mvp`.
set -Eeuo pipefail

IP="$(aliyun ecs DescribeInstances --RegionId ap-northeast-1 --InstanceName bybit-100usd-paper-tokyo | python3 -c 'import json,sys; print(json.load(sys.stdin)["Instances"]["Instance"][0]["PublicIpAddress"]["IpAddress"][0])')"
ssh -i ~/.ssh/id_ed25519 -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "root@${IP}" '
echo "=== systemd ==="
echo "bybit-monday-l2-shadow.service: $(systemctl is-active bybit-monday-l2-shadow.service)"
echo "bybit-strategy-b-paper.service: $(systemctl is-active bybit-strategy-b-paper.service)"
echo "=== memory ==="
free -h | grep -E "Mem|Swap"
echo "=== status.json ==="
cat /opt/bybit-paper/monday-l2-shadow/state/status.json 2>/dev/null || echo "(warming up)"
echo "=== last 3 signal heartbeats ==="
tail -n 3 /opt/bybit-paper/monday-l2-shadow/state/signals.jsonl 2>/dev/null || echo "(no signals yet)"
echo "=== last 5 L2 fills ==="
tail -n 5 /opt/bybit-paper/monday-l2-shadow/state/l2_fills.jsonl 2>/dev/null || echo "(no fills yet)"
'
