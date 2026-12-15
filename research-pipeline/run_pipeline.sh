#!/usr/bin/env bash
# Unified RSI Quant ML Assembly Line Runner
# Usage: ./run_pipeline.sh configs/<experiment>.json <zero-fit-artifact> <authorized-lease-id>
set -Eeuo pipefail
umask 077

if [[ $# != 3 ]]; then
  echo "Usage: $0 <config.json> <zero-fit-artifact> <authorized-lease-id>" >&2
  exit 2
fi

PIPE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GATE="$PIPE_ROOT/foundry_pre_run_gate.mjs"
STUDY_ID="$(python3 -c 'import json,re,sys; key=json.load(open(sys.argv[1]))["study_id"]; assert re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", key); print(key)' "$1")"
RUN_DIR="$PIPE_ROOT/runs/$STUDY_ID"
mkdir -p "$RUN_DIR"
ATTEMPT_DIR="$(mktemp -d "$RUN_DIR/admission.XXXXXXXX")"
RECEIPT="$ATTEMPT_DIR/foundry_gate_receipt.json"
session=""
remote="/content/rsi_pipeline"
rstage="$remote/stages"
cfg_colab="$ATTEMPT_DIR/colab.json"
cli=(colab --auth=adc --config "$cfg_colab")
started=0
released=0
output_dir="$ATTEMPT_DIR"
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
      gtimeout 300s "${cli[@]}" download -s "$session" /content/rsi_results.tar.gz "$output_dir/rsi_results.tar.gz" && break
      sleep 15
    done
    if gtimeout 60s "${cli[@]}" stop -s "$session"; then
      started=0
    else
      echo "Sandbox stop was not confirmed. Retaining lease receipt at $RECEIPT." >&2
      code=1
    fi
    gtimeout 45s "${cli[@]}" sessions || true
  fi
  if [[ $started == 0 && $released == 0 && -f "$RECEIPT" ]]; then
    node "$GATE" release "$RECEIPT" "$session" "$code" || code=1
  fi
  rmdir "$RUN_DIR/.pipeline-lock" || code=1
  printf 'pipeline_controller_exit=%s\n' "$code"
  exit "$code"
}
mkdir "$RUN_DIR/.pipeline-lock"
trap cleanup EXIT
trap 'exit 143' TERM INT HUP

echo "=== [0/5] Check independent MondayV2 approval and authorize compute ==="
cp "$1" "$ATTEMPT_DIR/request.json"
[[ "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["study_id"])' "$ATTEMPT_DIR/request.json")" == "$STUDY_ID" ]]
MODEL_COUNT="$(node "$PIPE_ROOT/research.mjs" validate "$ATTEMPT_DIR/request.json")"
node "$GATE" acquire "$ATTEMPT_DIR/request.json" "$ATTEMPT_DIR" "$2" "$3"
INPUT_DIR="$ATTEMPT_DIR/inputs"
CFG_PATH="$INPUT_DIR/config.json"
WORKER_SCRIPT="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("worker","pipeline_worker.py"))' "$CFG_PATH")"
EMITTER_SCRIPT="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("emitter","lib/seam_emitter.py"))' "$CFG_PATH")"
GPU_TYPE="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("colab",{}).get("gpu","T4"))' "$CFG_PATH")"
TIMEOUT_MIN="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("colab",{}).get("timeout_minutes",35))' "$CFG_PATH")"
SESSION_PREFIX="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("colab",{}).get("session_prefix","rsi-pipe"))' "$CFG_PATH")"
session="${RSI_SESSION:-${SESSION_PREFIX}-${ATTEMPT_DIR##*.}}"

echo "=== [1/5] Verify approved input snapshot ==="
(cd "$INPUT_DIR" && shasum -a 256 -c "$ATTEMPT_DIR/prereg.txt")

echo "=== [2/5] Provision approved Colab runtime ==="
if [[ "$GPU_TYPE" == "none" ]]; then
  gtimeout 180s "${cli[@]}" new -s "$session" --high-mem
else
  gtimeout 180s "${cli[@]}" new -s "$session" --gpu "$GPU_TYPE" --high-mem
fi
started=1
node "$GATE" allocated "$RECEIPT" "$session"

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
tar -czf "$bundle" -C "$INPUT_DIR" "$WORKER_SCRIPT" lib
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
logf="$output_dir/stage_pipeline.log"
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
gtimeout 300s "${cli[@]}" download -s "$session" /content/rsi_results.tar.gz "$output_dir/rsi_results.tar.gz"
gtimeout 60s "${cli[@]}" stop -s "$session"
gtimeout 45s "${cli[@]}" sessions || true
started=0
mkdir "$output_dir/extracted"
python3 - "$output_dir" <<'PYTHON'
import pathlib, sys, tarfile
root = pathlib.Path(sys.argv[1])
with tarfile.open(root / "rsi_results.tar.gz") as archive:
    for member in archive:
        if not (member.isfile() or member.isdir()):
            raise ValueError("Expected only regular files and directories")
        archive.extract(member, root / "extracted", filter="data")
PYTHON
if [[ "$EMITTER_SCRIPT" == "lib/seam_emitter_r10.py" ]]; then
  python3 "$INPUT_DIR/$EMITTER_SCRIPT" "$output_dir"
else
  python3 "$INPUT_DIR/$EMITTER_SCRIPT" "$output_dir" "$CFG_PATH"
fi
node "$GATE" release-outputs "$RECEIPT" "$session"
released=1
if [[ "$MODEL_COUNT" == 0 ]]; then
  node "$PIPE_ROOT/research.mjs" readback "$ATTEMPT_DIR"
elif [[ -n "${FOUNDRY_REGISTRY_WRITER_TOKEN_FILE:-}" ]]; then
  node "$PIPE_ROOT/research.mjs" publish "$ATTEMPT_DIR"
else
  echo "Registry publication pending. Run node $PIPE_ROOT/research.mjs publish $ATTEMPT_DIR with the registry writer." >&2
  exit 3
fi
echo "=== RESEARCH OUTPUTS VERIFIED: $output_dir ==="
