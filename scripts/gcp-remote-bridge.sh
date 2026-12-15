#!/usr/bin/env bash
# Zero-local-load GCP remote build helper for Monday (`monday-gcp-lab`, 8 vCPU / 32 GB RAM):
#   - `build [cargo-args]`: runs Rust check/build/test remotely on monday-gcp-lab
#   - `status`: checks GCP VM power state (keep TERMINATED when idle)
set -euo pipefail

GCP_PROJECT="${MONDAY_GCP_PROJECT:?Set MONDAY_GCP_PROJECT before invoking gcp-remote-bridge.sh}"
GCP_ZONE="${MONDAY_GCP_ZONE:-asia-northeast1-b}"
GCP_VM="${MONDAY_GCP_VM:-monday-gcp-lab}"

cmd="${1:-status}"
shift || true

case "$cmd" in
  build)
    ARGS=("$@")
    if [[ ${#ARGS[@]} -eq 0 ]]; then
      ARGS=(check --manifest-path rust_hft/Cargo.toml --locked -p hft-foundry-seam)
    fi
    gcloud compute ssh "$GCP_VM" --project "$GCP_PROJECT" --zone "$GCP_ZONE" --quiet --command \
      "export PATH=\"\$HOME/.cargo/bin:\$PATH\"; cd \"\$HOME/remote-repos/monday\" && cargo ${ARGS[*]}"
    ;;
  status)
    gcloud compute instances describe "$GCP_VM" --project "$GCP_PROJECT" --zone "$GCP_ZONE" \
      --format="value(name,status,machineType.basename())"
    ;;
  *)
    echo "Usage: $0 <build [cargo-args...]|status>" >&2
    exit 2
    ;;
esac
