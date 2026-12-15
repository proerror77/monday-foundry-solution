"""Read public-market Paper files only. Sent to python3 over a pinned SSH connection."""
import hashlib
import json
import pathlib
import subprocess
import sys
from datetime import datetime


def read_json(path):
    if path.stat().st_size > 65536:
        raise ValueError("oversize status")
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def rows(path):
    if path.stat().st_size > 128 * 1024**2:
        raise ValueError("rotate or archive before auditing this file")
    with path.open("rb") as stream:
        for line in stream:
            yield json.loads(line)


def epoch(value):
    if not value.endswith("Z"):
        raise ValueError("UTC required")
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def collect(root, bounds):
    state = root / "state"
    status = read_json(state / "status.json")
    result = {
        "status": status,
        "codeDigest": digest(root / "strategy_b_paper_runner.py"),
        "modelDigest": digest(root / "strategy_b_gbdt_v2.json"),
    }
    if bounds:
        start, end = map(epoch, bounds)
        # Retain only the fields needed for the closed window and previous equity.
        result["signals"] = [
            [row["ts_utc"], row["cb_active"], row["open_positions"]]
            for row in rows(state / "signals.jsonl")
            if start <= epoch(row["ts_utc"]) < end
        ]
        trades = []
        count = 0
        for row in rows(state / "trades.jsonl"):
            count += 1
            if epoch(row["closed_utc"]) < end:
                trades.append(row)
        if count != status["total_trades"]:
            raise ValueError("status and ledger counts differ")
        result["trades"] = trades
    return result


def service_state():
    probe = subprocess.run(
        ["systemctl", "is-active", "bybit-strategy-b-paper.service"],
        check=False, capture_output=True, text=True, timeout=5,
    )
    state = probe.stdout.strip()
    # systemctl reports non-running services with a nonzero exit status.
    if probe.returncode not in (0, 3, 4) or not state or (state == "active" and probe.returncode != 0):
        raise ValueError("invalid service observation")
    return state


if __name__ == "__main__":
    root = pathlib.Path("/opt/bybit-paper/strategy-b-paper")
    data = collect(root, sys.argv[1:])
    data["service"] = service_state()
    print(json.dumps(data, allow_nan=False))
