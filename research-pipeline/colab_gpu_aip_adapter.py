#!/usr/bin/env python3
"""
Async-Callback Colab GPU ComputeEndpoint Adapter for MDN Foundry (MondayV2) & MDN Agents AIP Evolve.

Lightweight HTTP dispatcher (`127.0.0.1:18681` train / `127.0.0.1:18682` inner_development) that offloads
all ML/DL execution to Google Colab GPU runtimes via `colab` CLI (zero local CPU/GPU training load).

Security & Scientific Isolation Invariants:
  - Constant-time HMAC Bearer token verification (`MONDAY_ENDPOINT_TOKEN`, >= 32 chars).
  - Enforces `ontology == "MondayV2"` and `executionMode == "async_callback"`.
  - Role & workerMode isolation (fail-closed — ZERO synthetic fallback):
      * `--role train` accepts ONLY `op == "train"`, `trainingSplitName == "train"`,
        `workerMode == "monday_deep_wick_v1"`, and exact pinned `datasetSnapshotDigest`.
      * `--role evaluate_holdout` accepts ONLY `op == "evaluate_holdout"`,
        `holdoutSplitName == "inner_development"`, `workerMode == "monday_deep_wick_eval_v1"`,
        pinned `holdoutSnapshotDigest` (`< 2026-12-08T00:00:00Z`), and trusted `gs://` `modelArtifactUri`;
        never fabricates synthetic metrics or sample counts.
  - Derives completion `datasetSnapshotDigest` strictly from verified worker output.
  - Restricts orphan Colab VM cleanup strictly to allocations created by THIS invocation (never unassigns
    pre-existing or concurrent jobs' healthy GPU runtimes).
"""
import argparse
import fcntl
import hashlib
import hmac
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

MAX_BODY = 512 * 1024
ALLOWED_GPUS = {"T4", "L4", "A100", "H100"}
SUPPORTED_TRAIN_WORKER_MODES = {"monday_deep_wick_v1", "monday_deep_wick_r26_cql_v1", "monday_micro_dl_v1", "monday_xs_dl_4h_v1", "monday_micro_mm_v1", "monday_ofp_l2_cascade_v1"}
SUPPORTED_EVAL_WORKER_MODES = {"monday_deep_wick_eval_v1"}
PINNED_DEEP_WICK_DATASET_SHA256 = "c8cabbfe884d77549344a7fab4f7a5085f969f4a51d1eae9a632affcd65d4e96"
PINNED_MICRO_5D_SPEC_SHA256 = hashlib.sha256(
    b"monday_micro_dl_v1|market_raw/2026-12-03..2026-12-07|36sym|5s|sealed<2026-12-08T00:00:00Z"
).hexdigest()
PINNED_XS_183D_DATASET_SHA256 = "955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03"
PINNED_MICRO_PANEL_SHA256 = "88681d3d6d2611af0819eeedcfea2da95a8d90d4912929525275392bd2a4d994"
PINNED_R30_OFP_L2_PANEL_SHA256 = "c1d30bc2af94beebe7b6552ec8ea7aac076adc6bdc88863189957a08c2111208"
PINNED_INNER_DEV_DEC1_7_SHA256 = "9273d1e251dbd07ad7bda671f3275c6b7e2221bbdaf1b870c04f798bd9e37731"
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
DEFAULT_GCS_BUCKET = os.environ.get("MONDAY_GCS_BUCKET", "monday-oi-research-2026")
DEFAULT_GPU_POOL_PREFIX = os.environ.get("MONDAY_COLAB_POOL_PREFIX", "colab:default:consumer:")


def canonical_json_bytes(obj) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def resolve_worker_bundle_spec(role: str, worker_mode: str) -> dict:
    """Resolve worker script, extra workers, and extra relative files packaged into Colab bundle tarball."""
    if role == "train":
        if worker_mode == "monday_deep_wick_v1":
            return {
                "worker_script": "pipeline_worker_r25_foundry.py",
                "extra_workers": [],
                "extra_files": [],
                "remote_tar_name": "shadow_bundle_r25.tar.gz",
                "expected_manifest": "shadow_bundle_r25/shadow_manifest_r25.json",
                "model_gcs_family": "monday-deep-wick-hetero",
                "exec_timeout": 900,
            }
        if worker_mode == "monday_deep_wick_r26_cql_v1":
            return {
                "worker_script": "pipeline_worker_r26_foundry.py",
                "extra_workers": ["pipeline_worker_r25_foundry.py"],
                "extra_files": [],
                "remote_tar_name": "shadow_bundle_r26.tar.gz",
                "expected_manifest": "shadow_bundle_r26/shadow_manifest_r26.json",
                "model_gcs_family": "monday-deep-wick-r26-cql",
                "exec_timeout": 900,
            }
        if worker_mode == "monday_micro_dl_v1":
            return {
                "worker_script": "pipeline_worker_r27_micro_dl_foundry.py",
                "extra_workers": [],
                "extra_files": [],
                "remote_tar_name": "shadow_bundle_r27.tar.gz",
                "expected_manifest": "shadow_bundle_r27/shadow_manifest_r27.json",
                "model_gcs_family": "monday-micro-dl-5s",
                "exec_timeout": 1800,
            }
        if worker_mode == "monday_xs_dl_4h_v1":
            return {
                "worker_script": "pipeline_worker_r28_xs_dl_foundry.py",
                "extra_workers": [],
                "extra_files": [
                    "v3-rsi/r28_factor_lineage.py",
                    "v3-rsi/r28-factor-inventory.json",
                ],
                "remote_tar_name": "shadow_bundle_r28.tar.gz",
                "expected_manifest": "shadow_bundle_r28/shadow_manifest_r28.json",
                "model_gcs_family": "monday-xs-dl-4h",
                "exec_timeout": 1800,
            }
        if worker_mode == "monday_micro_mm_v1":
            return {
                "worker_script": "pipeline_worker_r29_micro_mm_foundry.py",
                "extra_workers": ["pipeline_worker_r27_micro_dl_foundry.py"],
                "extra_files": [],
                "remote_tar_name": "shadow_bundle_r29.tar.gz",
                "expected_manifest": "shadow_bundle_r29/shadow_manifest_r29.json",
                "model_gcs_family": "monday-micro-mm-5s",
                "exec_timeout": 1200,
            }
        if worker_mode == "monday_ofp_l2_cascade_v1":
            return {
                "worker_script": "pipeline_worker_r30_ofp_cascade_foundry.py",
                "extra_workers": [],
                "extra_files": [],
                "remote_tar_name": "shadow_bundle_r30.tar.gz",
                "expected_manifest": "shadow_bundle_r30/shadow_manifest_r30.json",
                "model_gcs_family": "monday-ofp-l2-cascade-5s",
                "exec_timeout": 1200,
            }
        raise RuntimeError(f"Fail-closed: unsupported train workerMode {worker_mode!r}")

    if worker_mode != "monday_deep_wick_eval_v1":
        raise RuntimeError(f"Fail-closed: unsupported eval workerMode {worker_mode!r}")
    return {
        "worker_script": "eval_worker_r25_foundry.py",
        "extra_workers": [],
        "extra_files": [],
        "remote_tar_name": None,
        "expected_manifest": None,
        "model_gcs_family": None,
        "exec_timeout": 900,
    }


def build_worker_bundle_tar(pipe_root: Path, bundle_tar: Path, role: str, worker_mode: str) -> dict:
    """Package worker script, sibling workers, lib/*.py, and worker-specific extra files into bundle_tar."""
    spec = resolve_worker_bundle_spec(role, worker_mode)
    worker_script = spec["worker_script"]
    extra_workers = spec["extra_workers"]
    extra_files = spec["extra_files"]

    required_rel_paths = [worker_script, *extra_workers, *extra_files]
    for rel_path in required_rel_paths:
        src = pipe_root / rel_path
        if not src.is_file():
            raise FileNotFoundError(f"Missing required Colab bundle dependency: {src}")

    with tarfile.open(bundle_tar, "w:gz") as tf:
        for rel_path in required_rel_paths:
            tf.add(pipe_root / rel_path, arcname=rel_path)
        for lib_py in sorted((pipe_root / "lib").glob("*.py")):
            tf.add(lib_py, arcname=f"lib/{lib_py.name}")
    return spec


def check_colab_adc_ready(colab_bin: str) -> dict:
    adc_path = Path.home() / ".config/gcloud/application_default_credentials.json"
    info = {
        "colabBin": colab_bin if Path(colab_bin).exists() else None,
        "adcCredentialsPresent": adc_path.exists(),
    }
    if not info["colabBin"]:
        info["ready"] = False
        info["reason"] = f"colab CLI not found at {colab_bin}"
        return info
    if not adc_path.exists():
        info["ready"] = False
        info["reason"] = "GCP Application Default Credentials missing (~/.config/gcloud/application_default_credentials.json)"
        return info
    try:
        p = subprocess.run([colab_bin, "--auth=adc", "sessions"], capture_output=True, text=True, timeout=20)
        info["sessionsProbeExit"] = p.returncode
        if p.returncode == 0:
            info["ready"] = True
            info["reason"] = "Colab ADC authenticated and reachable"
        else:
            info["ready"] = False
            info["reason"] = (p.stderr or p.stdout or "colab sessions failed").strip()[:300]
    except Exception as exc:
        info["ready"] = False
        info["reason"] = f"colab probe error: {exc}"
    return info


def list_colab_assignment_endpoints(colab_bin: str):
    """Return the verified set of currently assigned Colab endpoints, or None if the probe fails."""
    colab_py = Path(colab_bin).resolve().parent / "python"
    if not colab_py.exists():
        return None
    try:
        p = subprocess.run(
            [
                str(colab_py),
                "-c",
                (
                    "import json; from colab_cli.auth import AuthProvider; from colab_cli.common import state; "
                    "state.auth_provider=AuthProvider.ADC; "
                    "print(json.dumps([a.endpoint for a in state.client.list_assignments()]))"
                ),
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except Exception:
        return None
    if p.returncode != 0:
        return None
    try:
        items = json.loads(p.stdout.strip())
        if not isinstance(items, list):
            return None
        return {str(ep) for ep in items if ep}
    except Exception:
        return None


def unassign_specific_colab_endpoints(colab_bin: str, endpoints: set) -> list:
    if not endpoints:
        return []
    colab_py = Path(colab_bin).resolve().parent / "python"
    if not colab_py.exists():
        return []
    target_list = sorted(endpoints)
    subprocess.run(
        [
            str(colab_py),
            "-c",
            (
                "import json, sys; from colab_cli.auth import AuthProvider; from colab_cli.common import state; "
                "state.auth_provider=AuthProvider.ADC; "
                "[state.client.unassign(ep) for ep in json.loads(sys.argv[1])]"
            ),
            json.dumps(target_list),
        ],
        check=False,
        timeout=45,
    )
    return target_list


def _with_cross_process_alloc_lock():
    lock_path = Path(os.environ.get("MONDAY_COLAB_ALLOC_LOCK", str(Path(tempfile.gettempdir()) / "monday_colab_alloc.lock")))
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fp = open(lock_path, "a+")
    fcntl.flock(fp.fileno(), fcntl.LOCK_EX)
    return fp


def _release_cross_process_alloc_lock(fp):
    if fp is None:
        return
    try:
        fcntl.flock(fp.fileno(), fcntl.LOCK_UN)
    finally:
        fp.close()


class ColabAipService:
    def __init__(self, role: str, token: str, colab_bin: str, foundry_callback_url: str, foundry_token_file: str, default_gpu: str = "T4"):
        if role not in ("train", "evaluate_holdout"):
            raise ValueError(f"Unsupported role: {role}")
        if len(token) < 32:
            raise ValueError("MONDAY_ENDPOINT_TOKEN must be >= 32 characters")
        self.role = role
        self.token = token.encode("utf-8")
        self.colab_bin = colab_bin
        self.foundry_callback_url = foundry_callback_url.rstrip("/")
        self.foundry_token_file = foundry_token_file
        self.default_gpu = default_gpu.upper()
        self.lock = threading.Lock()
        self.alloc_lock = threading.Lock()
        self.jobs = {}

    def verify_bearer(self, header_value: str) -> bool:
        if not header_value or not header_value.startswith("Bearer "):
            return False
        got = header_value[7:].strip().encode("utf-8")
        return hmac.compare_digest(got, self.token)

    def health_payload(self) -> dict:
        colab = check_colab_adc_ready(self.colab_bin)
        ready = bool(colab.get("ready"))
        with self.lock:
            active = sum(1 for j in self.jobs.values() if j["status"] in ("queued", "running"))
        return {
            "ok": ready,
            "healthy": ready,
            "status": "ok" if ready else "unhealthy",
            "service": "monday-aip-colab-gpu-adapter",
            "role": self.role,
            "executionMode": "async_callback",
            "host": socket.gethostname(),
            "defaultGpu": self.default_gpu,
            "activeJobs": active,
            "colab": colab,
            "supportedTrainWorkerModes": sorted(SUPPORTED_TRAIN_WORKER_MODES),
            "supportedEvalWorkerModes": sorted(SUPPORTED_EVAL_WORKER_MODES),
            "pinnedDatasetSha256": PINNED_DEEP_WICK_DATASET_SHA256,
            "pinnedInnerDevSha256": PINNED_INNER_DEV_DEC1_7_SHA256,
        }

    def validate_request(self, req: dict) -> dict:
        if not isinstance(req, dict):
            raise ValueError("Request body must be a JSON object")
        if req.get("ontology") != "MondayV2":
            raise ValueError(f"Expected ontology='MondayV2', got {req.get('ontology')!r}")
        if req.get("executionMode") != "async_callback":
            raise ValueError(f"Expected executionMode='async_callback', got {req.get('executionMode')!r}")
        inv_id = str(req.get("invocationId") or "").strip()
        if not inv_id:
            raise ValueError("Missing invocationId")
        data = req.get("input")
        if not isinstance(data, dict):
            raise ValueError("Missing input object")
        if "evolveJobId" in data and (not isinstance(data["evolveJobId"], str) or not data["evolveJobId"].strip()):
            raise ValueError("Invalid evolveJobId")
        op = data.get("op")
        if op != self.role:
            raise ValueError(f"Endpoint role '{self.role}' refuses op '{op}'")

        worker_mode = str(data.get("workerMode") or (data.get("hyperparameters") or {}).get("workerMode") or "").strip()

        if self.role == "train":
            if data.get("trainingSplitName") != "train":
                raise ValueError(f"Training endpoint requires trainingSplitName='train', got {data.get('trainingSplitName')!r}")
            for k in ("trainingRunId", "datasetSnapshotDigest", "hyperparameters"):
                if k not in data or data[k] in (None, ""):
                    raise ValueError(f"Missing required train field: {k}")
            if worker_mode not in SUPPORTED_TRAIN_WORKER_MODES:
                raise ValueError(
                    f"Unsupported or missing workerMode {worker_mode!r}; synthetic training fallback is disabled. "
                    f"Supported modes: {sorted(SUPPORTED_TRAIN_WORKER_MODES)}"
                )
            ds_digest = str(data["datasetSnapshotDigest"]).strip()
            expected_by_mode = {
                "monday_micro_dl_v1": PINNED_MICRO_5D_SPEC_SHA256,
                "monday_xs_dl_4h_v1": PINNED_XS_183D_DATASET_SHA256,
                "monday_micro_mm_v1": PINNED_MICRO_PANEL_SHA256,
                "monday_ofp_l2_cascade_v1": PINNED_R30_OFP_L2_PANEL_SHA256,
            }
            expected_ds = expected_by_mode.get(worker_mode, PINNED_DEEP_WICK_DATASET_SHA256)
            if ds_digest != expected_ds:
                raise ValueError(
                    f"Snapshot provenance mismatch: requested datasetSnapshotDigest '{ds_digest}' "
                    f"does not match pinned worker dataset '{expected_ds}'"
                )
            data = dict(data, workerMode=worker_mode)
        else:
            if data.get("holdoutSplitName") != "inner_development":
                raise ValueError(f"Inner-dev endpoint refuses holdoutSplitName={data.get('holdoutSplitName')!r} (must be 'inner_development')")
            for k in ("modelArtifactDigest", "modelArtifactUri", "holdoutSnapshotDigest", "minSamples"):
                if k not in data or data[k] in (None, ""):
                    raise ValueError(f"Missing required evaluate_holdout field: {k}")
            if worker_mode not in SUPPORTED_EVAL_WORKER_MODES:
                raise ValueError(
                    f"Unsupported or missing evaluate_holdout workerMode {worker_mode!r}; "
                    f"synthetic evaluation fallback is prohibited. Supported modes: {sorted(SUPPORTED_EVAL_WORKER_MODES)}"
                )
            art_sha = str(data["modelArtifactDigest"]).strip()
            if not HEX64_RE.match(art_sha):
                raise ValueError(f"Invalid modelArtifactDigest: {art_sha!r}")
            art_uri = str(data["modelArtifactUri"]).strip()
            expected_prefix = f"gs://{DEFAULT_GCS_BUCKET}/"
            if not art_uri.startswith(expected_prefix) or ".." in art_uri[len(expected_prefix):].split("/") or "?" in art_uri or "#" in art_uri:
                raise ValueError(f"Untrusted or invalid modelArtifactUri {art_uri!r}; expected prefix {expected_prefix!r}")
            holdout_sha = str(data["holdoutSnapshotDigest"]).strip()
            if holdout_sha != PINNED_INNER_DEV_DEC1_7_SHA256:
                raise ValueError(
                    f"Inner-dev snapshot provenance mismatch: requested holdoutSnapshotDigest '{holdout_sha}' "
                    f"does not match pinned pre-Dec-8 snapshot '{PINNED_INNER_DEV_DEC1_7_SHA256}'"
                )
            if data.get("datasetSnapshotDigest") and str(data["datasetSnapshotDigest"]).strip() == holdout_sha:
                raise ValueError("Anti-leakage violation: holdoutSnapshotDigest matches training snapshot")
            min_samples = data["minSamples"]
            if not isinstance(min_samples, int) or isinstance(min_samples, bool) or min_samples < 1:
                raise ValueError(f"Invalid minSamples (must be positive int): {min_samples!r}")
            data = dict(data, workerMode=worker_mode, modelArtifactDigest=art_sha, modelArtifactUri=art_uri, holdoutSnapshotDigest=holdout_sha)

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
        alloc_attempted = False
        pre_existing_endpoints = None
        own_endpoints = None
        try:
            colab_state = check_colab_adc_ready(self.colab_bin)
            if not colab_state["ready"]:
                raise RuntimeError(f"Fail-closed: {colab_state['reason']}")

            cli = [self.colab_bin, "--auth=adc", "--config", str(cfg_file)]
            # Serialize allocation snapshot + `colab new` across threads and processes so orphan cleanup touches ONLY this invocation's allocation
            with self.alloc_lock:
                lock_fp = _with_cross_process_alloc_lock()
                try:
                    pre_existing_endpoints = list_colab_assignment_endpoints(self.colab_bin)
                    alloc_attempted = True
                    try:
                        subprocess.run(cli + ["new", "-s", session, "--gpu", gpu, "--high-mem"], check=True, timeout=240)
                        started_vm = True
                        after_endpoints = list_colab_assignment_endpoints(self.colab_bin)
                        if pre_existing_endpoints is not None and after_endpoints is not None:
                            own_endpoints = after_endpoints - pre_existing_endpoints
                    except Exception:
                        if pre_existing_endpoints is not None:
                            after_endpoints = list_colab_assignment_endpoints(self.colab_bin)
                            if after_endpoints is not None:
                                orphan_endpoints = after_endpoints - pre_existing_endpoints
                                if orphan_endpoints:
                                    unassign_specific_colab_endpoints(self.colab_bin, orphan_endpoints)
                        raise
                finally:
                    _release_cross_process_alloc_lock(lock_fp)

            job_json = workdir / "job_input.json"
            job_json.write_text(json.dumps({"role": self.role, "invocationId": invocation_id, "jobId": job_id, "input": data}, sort_keys=True))
            subprocess.run(cli + ["upload", "-s", session, str(job_json), "/content/aip_job_input.json"], check=True, timeout=120)

            pipe_root = Path(__file__).resolve().parent
            bundle_tar = workdir / "rsi_pipe_bundle.tar.gz"
            bundle_spec = build_worker_bundle_tar(pipe_root, bundle_tar, self.role, str(data.get("workerMode") or ""))
            worker_script = bundle_spec["worker_script"]
            remote_tar_name = bundle_spec["remote_tar_name"]
            expected_manifest = bundle_spec["expected_manifest"]
            model_gcs_family = bundle_spec["model_gcs_family"]
            exec_timeout = bundle_spec["exec_timeout"]
            subprocess.run(cli + ["upload", "-s", session, str(bundle_tar), "/content/rsi_pipe_bundle.tar.gz"], check=True, timeout=120)

            gcs_tok = subprocess.check_output(["gcloud", "auth", "application-default", "print-access-token"], text=True, timeout=30).strip()
            tok_tmp = workdir / ".gcs_tok"
            tok_tmp.write_text(gcs_tok)
            os.chmod(tok_tmp, 0o600)
            extract_code = (
                "import os, tarfile\nos.makedirs('/content/rsi_pipeline', exist_ok=True)\n"
                "with tarfile.open('/content/rsi_pipe_bundle.tar.gz') as tf:\n    tf.extractall('/content/rsi_pipeline')\n"
            )
            for ext_att in range(2):
                try:
                    subprocess.run(
                        cli + ["exec", "-s", session, "--timeout", "120"],
                        input=extract_code,
                        text=True, capture_output=True, check=True, timeout=150,
                    )
                    break
                except Exception:
                    if ext_att == 1:
                        raise
                    time.sleep(5)
            subprocess.run(cli + ["upload", "-s", session, str(tok_tmp), "/content/rsi_pipeline/.gcs_tok"], check=True, timeout=60)
            tok_tmp.unlink(missing_ok=True)

            run_code = (
                "import os, subprocess, sys\n"
                "env = dict(os.environ, GCS_TOKEN_FILE='/content/rsi_pipeline/.gcs_tok')\n"
                f"p = subprocess.run([sys.executable, '/content/rsi_pipeline/{worker_script}', '/content/aip_job_input.json'], env=env, text=True, capture_output=True)\n"
                "try: os.remove('/content/rsi_pipeline/.gcs_tok')\n"
                "except OSError: pass\n"
                "print(p.stdout[-4000:], flush=True)\n"
                "if p.returncode != 0:\n"
                "    tail = ((p.stderr or '') + '\\n' + (p.stdout or ''))[-1500:]\n"
                "    raise RuntimeError(f'worker exit {p.returncode}: {tail}')\n"
            )
            exec_res = subprocess.run(cli + ["exec", "-s", session, "--timeout", str(exec_timeout)], input=run_code, text=True, capture_output=True, timeout=exec_timeout + 60)
            if exec_res.returncode != 0:
                err_tail = ((exec_res.stderr or "") + "\n" + (exec_res.stdout or ""))[-1500:]
                raise RuntimeError(f"Colab worker exec failed (rc={exec_res.returncode}): {err_tail}")
            out_local = workdir / "aip_job_output.json"
            subprocess.run(cli + ["download", "-s", session, "/content/aip_job_output.json", str(out_local)], check=True, timeout=120)
            parsed_out = json.loads(out_local.read_bytes())

            research_root = Path(os.environ.get("RSI_RESEARCH_ROOT", str(Path.home() / "Documents" / "monday-research" / "rsi-pipeline")))
            if self.role == "train":
                bundle_local = workdir / remote_tar_name
                subprocess.run(cli + ["download", "-s", session, f"/content/{remote_tar_name}", str(bundle_local)], check=True, timeout=180)
                art_digest = sha256_hex(bundle_local.read_bytes())
                if art_digest != parsed_out.get("bundleTarSha256"):
                    raise RuntimeError(f"Downloaded bundle SHA mismatch: {art_digest} != {parsed_out.get('bundleTarSha256')}")
                verified_ds_digest = str(parsed_out.get("datasetSnapshotDigest") or "").strip()
                if verified_ds_digest != str(data["datasetSnapshotDigest"]).strip():
                    raise RuntimeError(
                        f"Worker verified datasetSnapshotDigest mismatch: worker={verified_ds_digest!r} != request={data['datasetSnapshotDigest']!r}"
                    )

                # Verify shadow manifest is present inside the downloaded tarball before publishing
                with tarfile.open(bundle_local, "r:gz") as tf:
                    names = set(tf.getnames())
                    if expected_manifest not in names:
                        raise RuntimeError(f"Missing {expected_manifest} inside exported bundle tarball")

                target_ver = str(data.get("targetVersion") or f"r25-{invocation_id[:8]}")
                gcs_uri = f"gs://{DEFAULT_GCS_BUCKET}/foundry-models/{model_gcs_family}/{target_ver}/{art_digest}.tar.gz"
                subprocess.run(["gcloud", "storage", "cp", str(bundle_local), gcs_uri], check=True, timeout=180)

                arch_dir = research_root / "runs" / f"foundry-{target_ver}"
                arch_dir.mkdir(parents=True, exist_ok=True)
                shutil.copy2(out_local, arch_dir / "foundry_output.json")
                shutil.copy2(bundle_local, arch_dir / remote_tar_name)

                result = {
                    "artifactDigest": art_digest,
                    "artifactUri": gcs_uri,
                    "datasetSnapshotDigest": verified_ds_digest,
                    "trainingCostUsd": float(data.get("estimatedCostUsd", 0.25)),
                    "metrics": parsed_out,
                }
            else:
                ver_art = str(parsed_out.get("modelArtifactDigest") or "").strip()
                ver_snap = str(parsed_out.get("holdoutSnapshotDigest") or "").strip()
                ver_split = str(parsed_out.get("holdoutSplitName") or "").strip()
                sample_cnt = parsed_out.get("sampleCount")
                if ver_art != data["modelArtifactDigest"]:
                    raise RuntimeError(f"Worker verified modelArtifactDigest mismatch: {ver_art!r} != {data['modelArtifactDigest']!r}")
                if ver_snap != data["holdoutSnapshotDigest"]:
                    raise RuntimeError(f"Worker verified holdoutSnapshotDigest mismatch: {ver_snap!r} != {data['holdoutSnapshotDigest']!r}")
                if ver_split != "inner_development":
                    raise RuntimeError(f"Worker verified holdoutSplitName mismatch: {ver_split!r}")
                if not isinstance(sample_cnt, int) or isinstance(sample_cnt, bool) or sample_cnt < int(data["minSamples"]):
                    raise RuntimeError(f"Worker sampleCount {sample_cnt!r} below minSamples={data['minSamples']}")

                arch_dir = research_root / "runs" / f"foundry-eval-{invocation_id[:12]}"
                arch_dir.mkdir(parents=True, exist_ok=True)
                shutil.copy2(out_local, arch_dir / "r25_inner_dev_eval_output.json")

                result = {
                    "modelArtifactDigest": ver_art,
                    "holdoutSnapshotDigest": ver_snap,
                    "holdoutSplitName": ver_split,
                    "sampleCount": sample_cnt,
                    "metrics": parsed_out["metrics"],
                    "evalCostUsd": float(parsed_out.get("evalCostUsd", data.get("estimatedCostUsd", 0.05))),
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
                try:
                    stop_p = subprocess.run([self.colab_bin, "--auth=adc", "--config", str(cfg_file), "stop", "-s", session], check=False, timeout=90)
                    stop_rc = stop_p.returncode
                except Exception:
                    stop_rc = 1
                if own_endpoints:
                    cur_endpoints = list_colab_assignment_endpoints(self.colab_bin)
                    if cur_endpoints is not None:
                        still_alive = cur_endpoints & own_endpoints
                        if still_alive:
                            unassign_specific_colab_endpoints(self.colab_bin, still_alive)
                    elif stop_rc != 0:
                        unassign_specific_colab_endpoints(self.colab_bin, own_endpoints)
            elif alloc_attempted and pre_existing_endpoints is not None:
                # Re-check strictly for endpoints newly created after a verified baseline snapshot (never account-wide)
                with self.alloc_lock:
                    lock_fp = _with_cross_process_alloc_lock()
                    try:
                        cur_endpoints = list_colab_assignment_endpoints(self.colab_bin)
                        if cur_endpoints is not None:
                            orphan_endpoints = cur_endpoints - pre_existing_endpoints
                            if orphan_endpoints:
                                unassign_specific_colab_endpoints(self.colab_bin, orphan_endpoints)
                    finally:
                        _release_cross_process_alloc_lock(lock_fp)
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
                auth = self.headers.get("Authorization", "")
                if auth and not service.verify_bearer(auth):
                    return self._send_json(401, {"error": "Unauthorized"})
                payload = service.health_payload()
                return self._send_json(200 if payload["ok"] else 503, payload)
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
    p = argparse.ArgumentParser(description="Colab GPU Async-Callback ComputeEndpoint adapter for MDN Agents AIP")
    p.add_argument("--role", choices=["train", "evaluate_holdout"], required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--token-file", required=True)
    p.add_argument("--colab-bin", default=str(Path.home() / ".local/bin/colab"))
    p.add_argument("--foundry-callback-url", default="http://127.0.0.1:4780")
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
