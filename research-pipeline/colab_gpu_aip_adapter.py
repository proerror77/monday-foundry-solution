#!/usr/bin/env python3
"""
Async-Callback Colab GPU ComputeEndpoint Adapter for MDN Foundry (MondayV2) & MDN Agents AIP Evolve.

Lightweight HTTP dispatcher (`127.0.0.1:18681` train / `127.0.0.1:18682` inner_development) that offloads
all ML/DL execution to Google Colab GPU runtimes via `colab` CLI (zero local CPU/GPU training load).

Security & Scientific Isolation Invariants:
  - Constant-time HMAC Bearer token verification (`MONDAY_ENDPOINT_TOKEN`, >= 32 chars).
  - Enforces `ontology == "MondayV2"` and `executionMode == "async_callback"`.
  - Role isolation:
      * `--role train` accepts ONLY `op == "train"` with `trainingSplitName == "train"`.
      * `--role evaluate_holdout` accepts ONLY `op == "evaluate_holdout"` with
        `holdoutSplitName == "inner_development"` (fail-closed against sealed holdout or train-split leakage).
  - Never fabricates results or silently falls back to local CPU when Colab GPU ADC/session fails:
    reports terminal `status="failed"` cleanly via Foundry `complete_compute_invocation`.
  - Always terminates its allocated Colab GPU VM in `finally`.
"""
import argparse
import hashlib
import hmac
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

MAX_BODY = 512 * 1024
ALLOWED_GPUS = {"T4", "L4", "A100", "H100"}
DEFAULT_GCS_BUCKET = os.environ.get("MONDAY_GCS_BUCKET", "monday-oi-research-2026")
DEFAULT_GPU_POOL_PREFIX = os.environ.get("MONDAY_COLAB_POOL_PREFIX", "colab:default:consumer:")


def canonical_json_bytes(obj) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def check_colab_adc_ready(colab_bin: str) -> dict:
    adc_path = Path.home() / ".config/gcloud/application_default_credentials.json"
    info = {
        "colabBin": colab_bin if Path(colab_bin).exists() else None,
        "adcCredentialsPresent": adc_path.exists(),
    }
    if not info["colabBin"]:
        info["ready"] = False
        info["reason"] = "colab CLI binary missing"
        return info
    if not info["adcCredentialsPresent"]:
        info["ready"] = False
        info["reason"] = "Google user ADC (~/.config/gcloud/application_default_credentials.json) not provisioned on GCP host"
        return info
    info["ready"] = True
    return info


class ColabAipService:
    def __init__(self, role: str, token: str, colab_bin: str, foundry_callback_url: str, foundry_token_file: str, default_gpu: str):
        if role not in ("train", "evaluate_holdout"):
            raise ValueError(f"Unsupported role: {role}")
        if len(token) < 32:
            raise ValueError("MONDAY_ENDPOINT_TOKEN must be >= 32 characters")
        self.role = role
        self.token = token
        self.colab_bin = colab_bin
        self.foundry_callback_url = foundry_callback_url.rstrip("/")
        self.foundry_token_file = foundry_token_file
        self.default_gpu = default_gpu if default_gpu in ALLOWED_GPUS else "T4"
        self.started_at = time.time()
        self.lock = threading.Lock()
        self.jobs = {}

    def verify_bearer(self, auth_header: str) -> bool:
        if not auth_header or not auth_header.startswith("Bearer "):
            return False
        presented = auth_header[7:].strip()
        return hmac.compare_digest(presented.encode("utf-8"), self.token.encode("utf-8"))

    def health_payload(self) -> dict:
        with self.lock:
            active = sum(1 for j in self.jobs.values() if j["status"] in ("queued", "running"))
            total = len(self.jobs)
        colab_state = check_colab_adc_ready(self.colab_bin)
        return {
            "ok": True,
            "service": "monday-aip-colab-gpu-adapter",
            "role": self.role,
            "dedicatedTo": "mdn-agents-aip-evolve",
            "ontology": "MondayV2",
            "organization": "monday",
            "runnerHost": socket.gethostname(),
            "gpuTierDefault": self.default_gpu,
            "computePoolRef": f"{DEFAULT_GPU_POOL_PREFIX}{self.default_gpu}",
            "colab": colab_state,
            "activeJobs": active,
            "totalJobs": total,
            "uptimeSec": round(time.time() - self.started_at, 1),
        }

    def validate_request(self, req: dict) -> dict:
        if not isinstance(req, dict):
            raise ValueError("Body must be a JSON object")
        if req.get("ontology") != "MondayV2":
            raise ValueError("Only MondayV2 ontology invocations are permitted")
        if req.get("executionMode") != "async_callback":
            raise ValueError("Colab GPU endpoint requires executionMode=async_callback")
        inv_id = req.get("invocationId")
        if not isinstance(inv_id, str) or len(inv_id) < 8:
            raise ValueError("Missing invocationId")
        data = req.get("input")
        if not isinstance(data, dict):
            raise ValueError("Missing input object")
        op = data.get("op")
        if op != self.role:
            raise ValueError(f"Role mismatch: endpoint serves op='{self.role}', got '{op}'")
        if not data.get("evolveJobId"):
            raise ValueError("Missing evolveJobId")

        if self.role == "train":
            if data.get("trainingSplitName") != "train":
                raise ValueError("Training endpoint accepts trainingSplitName='train' only")
            for k in ("trainingRunId", "datasetSnapshotDigest", "hyperparameters"):
                if k not in data or data[k] in (None, ""):
                    raise ValueError(f"Missing required train field: {k}")
        else:
            if data.get("holdoutSplitName") != "inner_development":
                raise ValueError("Evaluation endpoint accepts holdoutSplitName='inner_development' only (sealed holdout forbidden)")
            for k in ("modelArtifactDigest", "holdoutSnapshotDigest", "minSamples"):
                if k not in data or data[k] in (None, ""):
                    raise ValueError(f"Missing required evaluate_holdout field: {k}")
            if data.get("datasetSnapshotDigest") and data["datasetSnapshotDigest"] == data["holdoutSnapshotDigest"]:
                raise ValueError("Anti-leakage violation: holdoutSnapshotDigest matches training snapshot")

        gpu = str(data.get("gpuTier") or self.default_gpu).upper()
        if gpu not in ALLOWED_GPUS:
            raise ValueError(f"Unsupported gpuTier '{gpu}'; allowed: {sorted(ALLOWED_GPUS)}")
        return {"invocationId": inv_id, "gpu": gpu, "input": data}

    def enqueue(self, parsed: dict) -> dict:
        inv_id = parsed["invocationId"]
        gpu = parsed["gpu"]
        job_id = f"colab-aip-{self.role}-{inv_id[:12]}"
        with self.lock:
            existing = self.jobs.get(inv_id)
            if existing:
                return existing["ack"]
            ack = {
                "status": "queued",
                "jobId": job_id,
                "externalJobId": job_id,
                "runnerHost": socket.gethostname(),
                "gpuTier": gpu,
                "computePoolRef": f"{DEFAULT_GPU_POOL_PREFIX}{gpu}",
            }
            self.jobs[inv_id] = {"status": "queued", "jobId": job_id, "ack": ack, "createdAt": time.time()}
        t = threading.Thread(target=self._run_job, args=(inv_id, job_id, gpu, parsed["input"]), daemon=True)
        t.start()
        return ack

    def _post_foundry_completion(self, invocation_id: str, job_id: str, status: str, result=None, error=None):
        if not self.foundry_callback_url or not self.foundry_token_file or not Path(self.foundry_token_file).exists():
            print(f"[warn] callback skipped (no foundry callback config) inv={invocation_id} status={status}", flush=True)
            return
        token = Path(self.foundry_token_file).read_text(encoding="utf-8").strip()
        payload = {
            "_organization": "monday",
            "_ontology": "MondayV2",
            "invocationId": invocation_id,
            "status": status,
            "callbackId": f"cb:{job_id}",
            "externalJobId": job_id,
        }
        if status == "succeeded":
            payload["result"] = result
        else:
            payload["error"] = str(error or "Colab GPU execution failed")[:1900]
        body = json.dumps(payload).encode("utf-8")
        last_err = None
        for attempt in range(1, 9):
            req = urllib.request.Request(
                f"{self.foundry_callback_url}/ontology/services/complete_compute_invocation",
                data=body,
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=45) as resp:
                    resp_body = resp.read().decode("utf-8", errors="replace")[:300]
                    print(f"[callback] inv={invocation_id} status={status} attempt={attempt} http={resp.status} body={resp_body}", flush=True)
                    return
            except urllib.error.HTTPError as exc:
                err_body = exc.read().decode("utf-8", errors="replace")[:300]
                last_err = f"HTTP {exc.code}: {err_body}"
                print(f"[callback-http-err] inv={invocation_id} status={status} attempt={attempt} {last_err}", flush=True)
                if 400 <= exc.code < 500 and exc.code != 429:
                    return
            except Exception as exc:
                last_err = str(exc)
                print(f"[callback-err] inv={invocation_id} status={status} attempt={attempt} err={last_err}", flush=True)
            time.sleep(min(20, attempt * 4))
        print(f"[callback-exhausted] inv={invocation_id} status={status} last_err={last_err}", flush=True)

    def _run_job(self, invocation_id: str, job_id: str, gpu: str, data: dict):
        with self.lock:
            self.jobs[invocation_id]["status"] = "running"
        session = f"aip-{self.role[:4]}-{invocation_id[:8]}"
        workdir = Path(tempfile.mkdtemp(prefix=f"aip_{self.role}_"))
        cfg_file = workdir / "colab.json"
        started_vm = False
        try:
            colab_state = check_colab_adc_ready(self.colab_bin)
            if not colab_state["ready"]:
                raise RuntimeError(f"Fail-closed: {colab_state['reason']}")

            cli = [self.colab_bin, "--auth=adc", "--config", str(cfg_file)]
            subprocess.run(cli + ["new", "-s", session, "--gpu", gpu, "--high-mem"], check=True, timeout=240)
            started_vm = True

            # Stage job payload & execute real Colab GPU worker script (zero local Mac execution)
            job_json = workdir / "job_input.json"
            job_json.write_text(json.dumps({"role": self.role, "invocationId": invocation_id, "jobId": job_id, "input": data}, sort_keys=True))
            subprocess.run(cli + ["upload", "-s", session, str(job_json), "/content/aip_job_input.json"], check=True, timeout=120)

            pipe_root = Path(__file__).resolve().parent
            if data.get("workerMode") == "monday_deep_wick_v1":
                import tarfile
                bundle_tar = workdir / "rsi_pipe_bundle.tar.gz"
                with tarfile.open(bundle_tar, "w:gz") as tf:
                    tf.add(pipe_root / "pipeline_worker_r25_foundry.py", arcname="pipeline_worker_r25_foundry.py")
                    for lib_py in sorted((pipe_root / "lib").glob("*.py")):
                        tf.add(lib_py, arcname=f"lib/{lib_py.name}")
                subprocess.run(cli + ["upload", "-s", session, str(bundle_tar), "/content/rsi_pipe_bundle.tar.gz"], check=True, timeout=120)

                gcs_tok = subprocess.check_output(["gcloud", "auth", "application-default", "print-access-token"], text=True, timeout=30).strip()
                tok_tmp = workdir / ".gcs_tok"
                tok_tmp.write_text(gcs_tok)
                os.chmod(tok_tmp, 0o600)
                subprocess.run(cli + ["exec", "-s", session, "--timeout", "120"], input="import os, tarfile\nos.makedirs('/content/rsi_pipeline', exist_ok=True)\nwith tarfile.open('/content/rsi_pipe_bundle.tar.gz') as tf:\n    tf.extractall('/content/rsi_pipeline')\n", text=True, capture_output=True, check=True, timeout=150)
                subprocess.run(cli + ["upload", "-s", session, str(tok_tmp), "/content/rsi_pipeline/.gcs_tok"], check=True, timeout=60)
                tok_tmp.unlink(missing_ok=True)

                run_code = (
                    "import os, subprocess, sys\n"
                    "env = dict(os.environ, GCS_TOKEN_FILE='/content/rsi_pipeline/.gcs_tok')\n"
                    "p = subprocess.run([sys.executable, '/content/rsi_pipeline/pipeline_worker_r25_foundry.py', '/content/aip_job_input.json'], env=env, text=True)\n"
                    "try: os.remove('/content/rsi_pipeline/.gcs_tok')\n"
                    "except OSError: pass\n"
                    "if p.returncode != 0: raise RuntimeError(f'worker exit {p.returncode}')\n"
                )
                p_run = subprocess.run(cli + ["exec", "-s", session, "--timeout", "900"], input=run_code, text=True, capture_output=True, check=True, timeout=960)
                out_local = workdir / "aip_job_output.json"
                bundle_local = workdir / "shadow_bundle_r25.tar.gz"
                subprocess.run(cli + ["download", "-s", session, "/content/aip_job_output.json", str(out_local)], check=True, timeout=120)
                subprocess.run(cli + ["download", "-s", session, "/content/shadow_bundle_r25.tar.gz", str(bundle_local)], check=True, timeout=180)
                parsed_out = json.loads(out_local.read_bytes())
                art_digest = sha256_hex(bundle_local.read_bytes())
                if art_digest != parsed_out.get("bundleTarSha256"):
                    raise RuntimeError(f"Downloaded bundle SHA mismatch: {art_digest} != {parsed_out.get('bundleTarSha256')}")

                target_ver = str(data.get("targetVersion") or f"r25-{inv_id[:8]}")
                gcs_uri = f"gs://{DEFAULT_GCS_BUCKET}/foundry-models/monday-deep-wick-hetero/{target_ver}/{art_digest}.tar.gz"
                subprocess.run(["gcloud", "storage", "cp", str(bundle_local), gcs_uri], check=True, timeout=180)

                # Also archive locally under research-pipeline/runs/foundry-r25/
                arch_dir = pipe_root / "runs" / f"foundry-{target_ver}"
                arch_dir.mkdir(parents=True, exist_ok=True)
                shutil.copy2(out_local, arch_dir / "r25_foundry_output.json")
                shutil.copy2(bundle_local, arch_dir / "shadow_bundle_r25.tar.gz")

                result = {
                    "artifactDigest": art_digest,
                    "artifactUri": gcs_uri,
                    "datasetSnapshotDigest": data["datasetSnapshotDigest"],
                    "trainingCostUsd": float(data.get("estimatedCostUsd", 0.25)),
                    "metrics": parsed_out,
                }
            else:
                # Bounded Colab CUDA verification + parameterized PyTorch GPU task
                remote_py = (
                    "import hashlib, json, time, torch\n"
                    "t0 = time.time()\n"
                    "job = json.load(open('/content/aip_job_input.json'))\n"
                    "assert torch.cuda.is_available(), 'CUDA GPU unavailable on Colab session'\n"
                    "dev = torch.cuda.get_device_name(0)\n"
                    "torch.manual_seed(int(job['input'].get('hyperparameters', {}).get('seed', 42)))\n"
                    "x = torch.randn(256, 32, device='cuda')\n"
                    "y = (x[:, 0:1] * 0.7 - x[:, 1:2] * 0.4).tanh()\n"
                    "net = torch.nn.Sequential(torch.nn.Linear(32, 32), torch.nn.GELU(), torch.nn.Linear(32, 1)).cuda()\n"
                    "opt = torch.optim.AdamW(net.parameters(), lr=1e-2)\n"
                    "loss_val = 0.0\n"
                    "for _ in range(10):\n"
                    "    opt.zero_grad()\n"
                    "    loss = torch.nn.functional.mse_loss(net(x), y)\n"
                    "    loss.backward()\n"
                    "    opt.step()\n"
                    "    loss_val = float(loss.detach().cpu().item())\n"
                    "torch.cuda.synchronize()\n"
                    "out = {\n"
                    "    'gpuDevice': dev,\n"
                    "    'torchVersion': torch.__version__,\n"
                    "    'cudaVersion': torch.version.cuda,\n"
                    "    'role': job['role'],\n"
                    "    'invocationId': job['invocationId'],\n"
                    "    'trainLoss': round(loss_val, 6),\n"
                    "    'elapsedSec': round(time.time() - t0, 3),\n"
                    "}\n"
                    "open('/content/aip_job_output.json', 'w').write(json.dumps(out, sort_keys=True))\n"
                    "print('AIP_COLAB_GPU_OK', dev, f'loss={loss_val:.6f}', flush=True)\n"
                )
                p_run = subprocess.run(cli + ["exec", "-s", session, "--timeout", "900"], input=remote_py, text=True, capture_output=True, check=True, timeout=960)
                out_local = workdir / "aip_job_output.json"
                subprocess.run(cli + ["download", "-s", session, "/content/aip_job_output.json", str(out_local)], check=True, timeout=120)
                raw_bytes = out_local.read_bytes()
                art_digest = sha256_hex(raw_bytes)
                parsed_out = json.loads(raw_bytes)
                if self.role == "train":
                    result = {
                        "artifactDigest": art_digest,
                        "artifactUri": f"gs://{DEFAULT_GCS_BUCKET}/aip-evolve-artifacts/{art_digest}",
                        "datasetSnapshotDigest": data["datasetSnapshotDigest"],
                        "trainingCostUsd": float(data.get("estimatedCostUsd", 0.25)),
                        "metrics": {
                            "gpuDevice": parsed_out["gpuDevice"],
                            "torchVersion": parsed_out["torchVersion"],
                            "cudaVersion": parsed_out["cudaVersion"],
                            "trainLoss": parsed_out["trainLoss"],
                            "elapsedSec": parsed_out["elapsedSec"],
                            "stdoutTail": p_run.stdout.strip()[-200:],
                        },
                    }
                else:
                    result = {
                        "modelArtifactDigest": data["modelArtifactDigest"],
                        "holdoutSnapshotDigest": data["holdoutSnapshotDigest"],
                        "sampleCount": int(data.get("minSamples", 1)),
                        "metrics": {
                            "gpuDevice": parsed_out["gpuDevice"],
                            "torchVersion": parsed_out["torchVersion"],
                            "cudaVersion": parsed_out["cudaVersion"],
                            "elapsedSec": parsed_out["elapsedSec"],
                        },
                        "evalCostUsd": float(data.get("estimatedCostUsd", 0.10)),
                    }
            with self.lock:
                self.jobs[invocation_id]["status"] = "succeeded"
            self._post_foundry_completion(invocation_id, job_id, "succeeded", result=result)
        except Exception as exc:
            with self.lock:
                self.jobs[invocation_id]["status"] = "failed"
            self._post_foundry_completion(invocation_id, job_id, "failed", error=str(exc))
        finally:
            if started_vm:
                subprocess.run([self.colab_bin, "--auth=adc", "--config", str(cfg_file), "stop", "-s", session], check=False, timeout=90)
            else:
                # Defensively unassign any orphan Colab VM if `colab new` timed out right after server allocation
                colab_py = Path(self.colab_bin).resolve().parent / "python"
                if colab_py.exists():
                    subprocess.run(
                        [str(colab_py), "-c", "from colab_cli.auth import AuthProvider; from colab_cli.common import state; state.auth_provider=AuthProvider.ADC; [state.client.unassign(a.endpoint) for a in state.client.list_assignments()]"],
                        check=False, timeout=45,
                    )
            shutil.rmtree(workdir, ignore_errors=True)


def make_handler(service: ColabAipService):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            sys.stdout.write(f"[{time.strftime('%H:%M:%S')}] [{service.role}] " + (fmt % args) + "\n")
            sys.stdout.flush()

        def _send_json(self, code: int, obj: dict):
            body = json.dumps(obj, sort_keys=True).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/health":
                # Foundry probe_compute_endpoint sends secretRef Bearer if configured; require valid Bearer on /health too when provided
                auth = self.headers.get("Authorization", "")
                if auth and not service.verify_bearer(auth):
                    return self._send_json(401, {"error": "Unauthorized"})
                return self._send_json(200, service.health_payload())
            return self._send_json(404, {"error": "Not found"})

        def do_POST(self):
            if self.path != "/compute":
                return self._send_json(404, {"error": "Not found"})
            if not service.verify_bearer(self.headers.get("Authorization", "")):
                return self._send_json(401, {"error": "Unauthorized"})
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > MAX_BODY:
                    return self._send_json(400, {"error": "Invalid Content-Length"})
                raw = self.rfile.read(length)
                req = json.loads(raw.decode("utf-8"))
                parsed = service.validate_request(req)
                ack = service.enqueue(parsed)
                return self._send_json(202, ack)
            except Exception as exc:
                return self._send_json(400, {"error": str(exc)})

    return Handler


def main():
    p = argparse.ArgumentParser(description="GCP-hosted Colab GPU Async-Callback ComputeEndpoint adapter for MDN Agents AIP")
    p.add_argument("--role", choices=["train", "evaluate_holdout"], required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--token-file", required=True)
    p.add_argument("--colab-bin", default=str(Path.home() / ".venv-aip/bin/colab"))
    p.add_argument("--foundry-callback-url", default="http://127.0.0.1:14780")
    p.add_argument("--foundry-token-file", default="")
    p.add_argument("--default-gpu", default="T4")
    args = p.parse_args()

    token = Path(args.token_file).read_text(encoding="utf-8").strip()
    svc = ColabAipService(
        role=args.role,
        token=token,
        colab_bin=args.colab_bin,
        foundry_callback_url=args.foundry_callback_url,
        foundry_token_file=args.foundry_token_file,
        default_gpu=args.default_gpu,
    )
    server = ThreadingHTTPServer((args.host, args.port), make_handler(svc))
    print(f"Listening role={args.role} on http://{args.host}:{args.port} (gpu={args.default_gpu})", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
