#!/usr/bin/env bash
# Unified RSI Quant ML Assembly Line Runner
# Usage: ./run_pipeline.sh configs/<experiment>.json
set -Eeuo pipefail
umask 077

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <config.json>" >&2
  exit 2
fi

PIPE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CFG_PATH="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
STUDY_ID="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["study_id"])' "$CFG_PATH")"
WORKER_SCRIPT="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("worker","pipeline_worker.py"))' "$CFG_PATH")"
EMITTER_SCRIPT="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("emitter","lib/seam_emitter.py"))' "$CFG_PATH")"
GPU_TYPE="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("colab",{}).get("gpu","T4"))' "$CFG_PATH")"
TIMEOUT_MIN="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("colab",{}).get("timeout_minutes",35))' "$CFG_PATH")"
SESSION_PREFIX="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("colab",{}).get("session_prefix","rsi-pipe"))' "$CFG_PATH")"

RUN_DIR="$PIPE_ROOT/runs/$STUDY_ID"
mkdir -p "$RUN_DIR"
session="${RSI_SESSION:-${SESSION_PREFIX}-$(date -u +%m%d-%H%M)}"
remote="/content/rsi_pipeline"
rstage="$remote/stages"
cfg_colab="$RUN_DIR/colab.json"
cli=(colab --auth=adc --config "$cfg_colab")
started=0
tok=""
bundle=""

cx() {
  local to=$1 code out i
  code=$(cat)
  for i in 1 2 3 4 5 6; do
    if out=$(printf '%s\n' "$code" | gtimeout "$to" "${cli[@]}" exec -s "$session" 2>&1); then
      printf '%s\n' "$out"
      return 0
    fi
    printf 'exec attempt %s failed: %s\n' "$i" "$(grep -m1 -E 'Error|lost|timeout' <<<"$out" || echo unknown)" >&2
    sleep $((i * 10))
  done
  return 1
}

up() {
  local i
  for i in 1 2 3 4 5; do
    gtimeout 180s "${cli[@]}" upload -s "$session" "$1" "$2" && return 0
    sleep $((i * 10))
  done
  return 1
}

cleanup() {
  code=$?
  trap - EXIT
  if [[ -n "$tok" ]]; then rm -f -- "$tok"; fi
  if [[ -n "$bundle" ]]; then rm -f -- "$bundle"; fi
  if [[ $started == 1 ]]; then
    printf '%s\n' "import tarfile, pathlib
with tarfile.open('/content/rsi_results.tar.gz', 'w:gz') as a:
    for d in ('$remote/out', '$rstage'):
        p = pathlib.Path(d)
        if p.exists():
            a.add(str(p), arcname=p.name)
print('packed', pathlib.Path('/content/rsi_results.tar.gz').stat().st_size)" | cx 180s || true
    for i in 1 2 3; do
      gtimeout 300s "${cli[@]}" download -s "$session" /content/rsi_results.tar.gz "$RUN_DIR/rsi_results.tar.gz" && break
      sleep 15
    done
    gtimeout 60s "${cli[@]}" stop -s "$session" || true
    gtimeout 45s "${cli[@]}" sessions || true
  fi
  if [[ -f "$RUN_DIR/foundry_gate_receipt.json" ]]; then
    node "$PIPE_ROOT/foundry_pre_run_gate.mjs" release "$RUN_DIR/foundry_gate_receipt.json" "$session" "$code" || true
  fi
  printf 'pipeline_controller_exit=%s\n' "$code"
  exit "$code"
}
trap cleanup EXIT
trap 'exit 143' TERM INT HUP

echo "=== [0/5] Ontology V2 Pre-Run Gate (Study -> Plan -> Active Directives -> ComputeLease on 4780) ==="
if [[ "${RSI_SKIP_FOUNDRY_GATE:-0}" != "1" ]]; then
  node "$PIPE_ROOT/foundry_pre_run_gate.mjs" acquire "$CFG_PATH" "$RUN_DIR"
fi

echo "=== [1/5] Pre-registration SHA-256 lock ($STUDY_ID) ==="
{
  echo "pre-registered $(date -u +%Y-%m-%dT%H:%M:%SZ) BEFORE Colab execution"
  shasum -a 256 "$CFG_PATH" "$PIPE_ROOT/$WORKER_SCRIPT" "$PIPE_ROOT"/lib/*.py
} > "$RUN_DIR/prereg.txt"
cat "$RUN_DIR/prereg.txt"

echo "=== [2/5] Provision Colab GPU runtime ($GPU_TYPE --high-mem, session=$session) ==="
if [[ -n "$GPU_TYPE" && "$GPU_TYPE" != "none" ]]; then
  if gtimeout 180s "${cli[@]}" new -s "$session" --gpu "$GPU_TYPE" --high-mem; then
    echo "runtime: GPU $GPU_TYPE --high-mem"
  elif gtimeout 180s "${cli[@]}" new -s "$session" --gpu "$GPU_TYPE"; then
    echo "runtime: GPU $GPU_TYPE standard"
  else
    gtimeout 180s "${cli[@]}" new -s "$session" --high-mem
    echo "runtime: CPU --high-mem fallback"
  fi
else
  gtimeout 180s "${cli[@]}" new -s "$session" --high-mem
  echo "runtime: CPU --high-mem"
fi
started=1
if [[ -f "$RUN_DIR/foundry_gate_receipt.json" ]]; then
  node "$PIPE_ROOT/foundry_pre_run_gate.mjs" allocated "$RUN_DIR/foundry_gate_receipt.json" "$session"
fi

printf '%s\n' "import os, shutil, subprocess
os.makedirs('$remote/out', exist_ok=True)
os.makedirs('$remote/data', exist_ok=True)
print('cpus:', os.cpu_count(), 'disk_free_gb:', round(shutil.disk_usage('/content').free / 2**30, 1))
try:
    import torch
    print('torch:', torch.__version__, 'cuda:', torch.cuda.is_available(), torch.cuda.get_device_name(0) if torch.cuda.is_available() else '')
except Exception as e:
    print('torch check:', e)
try:
    import lightgbm
    print('lightgbm:', lightgbm.__version__)
except Exception:
    subprocess.check_call(['pip', 'install', '-q', 'lightgbm'])
    import lightgbm
    print('installed lightgbm:', lightgbm.__version__)" | cx 180s

echo "=== [3/5] Upload pipeline code bundle, config & ephemeral GCS token ==="
bundle="$(mktemp /tmp/rsi_pipe_bundle.XXXXXX.tar.gz)"
tar -czf "$bundle" -C "$PIPE_ROOT" "$WORKER_SCRIPT" lib
up "$bundle" "/content/rsi_pipe_bundle.tar.gz"
up "$CFG_PATH" "$remote/config.json"
printf '%s\n' "import tarfile
with tarfile.open('/content/rsi_pipe_bundle.tar.gz', 'r:gz') as a:
    a.extractall('$remote')
print('extracted pipeline bundle')" | cx 60s

tok="$(mktemp)"
gcloud auth print-access-token > "$tok"
up "$tok" "$remote/.gcs_tok"
rm -f -- "$tok"
tok=""

echo "=== [4/5] Run unified ML/DL pipeline on Colab ==="
rlog="$rstage/pipeline.log"
rrc="$rstage/pipeline.rc"
rpid="$rstage/pipeline.pid"
logf="$RUN_DIR/stage_pipeline.log"
: > "$logf"
printf '%s\n' "import os, subprocess, sys
os.makedirs('$rstage', exist_ok=True)
env = dict(os.environ)
env['RSI_PIPE_OUT'] = '$remote/out'
env['RSI_PIPE_DATA'] = '$remote/data'
env['GCS_TOKEN_FILE'] = '$remote/.gcs_tok'
cmd = sys.executable + ' -u $remote/$WORKER_SCRIPT $remote/config.json > $rlog 2>&1; echo \$? > $rrc.tmp; mv $rrc.tmp $rrc'
p = subprocess.Popen(['bash', '-c', cmd], env=env, cwd='$remote', start_new_session=True,
                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
open('$rpid', 'w').write(str(p.pid))
print('launched pipeline pid', p.pid, flush=True)" | cx 120s | tee -a "$logf"

deadline=$(( $(date +%s) + TIMEOUT_MIN * 60 ))
off=0
while :; do
  sleep 15
  if out=$(printf '%s\n' "import os, sys
off = $off
rc = open('$rrc').read().strip() if os.path.exists('$rrc') else '-'
data = b''
if os.path.exists('$rlog'):
    with open('$rlog', 'rb') as f:
        f.seek(off)
        data = f.read() if rc != '-' else f.read(4000000)
if rc == '-':
    data = data[:data.rfind(b'\n') + 1]
print('@@POLL', off + len(data), rc or 'empty', flush=True)
sys.stdout.write(data.decode('utf-8', 'replace'))
sys.stdout.flush()" | gtimeout 120s "${cli[@]}" exec -s "$session" 2>&1) && hdr=$(grep -m1 '^@@POLL ' <<<"$out"); then
    read -r _ noff rc <<<"$hdr"
    off=$noff
    sed '1,/^@@POLL /d' <<<"$out" | tee -a "$logf"
    if [[ "$rc" != "-" ]]; then
      [[ "$rc" == "0" ]] || { echo "pipeline_worker exited rc=$rc"; exit 1; }
      grep -q "@@STAGE_OK pipeline@@" "$logf" || { echo "missing @@STAGE_OK pipeline@@"; exit 1; }
      break
    fi
  fi
  if (( $(date +%s) >= deadline )); then
    echo "Timed out after ${TIMEOUT_MIN}m" >&2
    exit 124
  fi
done

echo "=== [5/5] Download results, stop Colab, extract & emit monday-foundry-seam/v1 ==="
# Perform download + stop now so seam emission runs cleanly before exit
printf '%s\n' "import tarfile, pathlib
with tarfile.open('/content/rsi_results.tar.gz', 'w:gz') as a:
    for d in ('$remote/out', '$rstage'):
        p = pathlib.Path(d)
        if p.exists():
            a.add(str(p), arcname=p.name)
print('packed', pathlib.Path('/content/rsi_results.tar.gz').stat().st_size)" | cx 180s
gtimeout 300s "${cli[@]}" download -s "$session" /content/rsi_results.tar.gz "$RUN_DIR/rsi_results.tar.gz"
gtimeout 60s "${cli[@]}" stop -s "$session" || true
gtimeout 45s "${cli[@]}" sessions || true
started=0
if [[ -f "$RUN_DIR/foundry_gate_receipt.json" ]]; then
  node "$PIPE_ROOT/foundry_pre_run_gate.mjs" release "$RUN_DIR/foundry_gate_receipt.json" "$session" 0
fi

mkdir -p "$RUN_DIR/extracted"
tar -xzf "$RUN_DIR/rsi_results.tar.gz" -C "$RUN_DIR/extracted"
python3 "$PIPE_ROOT/$EMITTER_SCRIPT" "$RUN_DIR" "$CFG_PATH"
echo "=== UNIFIED PIPELINE COMPLETE: $RUN_DIR ==="
