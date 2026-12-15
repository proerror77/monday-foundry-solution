"""Colab transport for one admitted training or evaluation attempt. The controller owns the claim and callback."""

import hashlib
import json
import math
import os
import re
import runpy
import subprocess
import tempfile
import time
import zipfile
from pathlib import Path


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def check(ok):
    if not ok:
        raise ValueError("Invalid Colab attempt")


# The sandbox gets the same worker bytes and data contract as the synchronous adapter.
# The network uses Python math. Checking the requested runtime does not prove GPU acceleration.
REMOTE = """
import hashlib, json, runpy, subprocess, tempfile, time, zipfile
from pathlib import Path
archive = Path(f'/content/monday-{expected_digest}.zip')
if hashlib.sha256(archive.read_bytes()).hexdigest() != expected_digest:
    raise ValueError('Staged input mismatch')
gpu = subprocess.check_output(['nvidia-smi', '--query-gpu=name', '--format=csv,noheader'], text=True)
if 'T4' not in gpu.split():
    raise ValueError('Unexpected Colab runtime')
with tempfile.TemporaryDirectory() as temp, zipfile.ZipFile(archive) as bundle:
    root = Path(temp)
    policy = json.loads(bundle.read('policy.json'))
    if time.time() >= policy['deadline']:
        raise ValueError('Expired attempt')
    for name in ['evolve_endpoint.py', 'view.json'] + ([] if policy['op'] == 'train' else ['model.json']):
        (root / name).write_bytes(bundle.read(name))
    worker = runpy.run_path(str(root / 'evolve_endpoint.py'))
    rows = worker['load_rows'](root, policy)
    if policy['op'] == 'train':
        result, model = worker['fit'](rows, policy)
    else:
        result, model = worker['score'](root, rows, policy)
    payload = worker['encode']({'inputDigest': expected_digest, 'result': result,
                                'model': model.decode() if model is not None else None})
    Path(f'/content/monday-{expected_digest}.json').write_bytes(payload)
    print('MONDAY_RESULT_' + hashlib.sha256(payload).hexdigest(), flush=True)
"""


def pinned_worker(policy):
    path = Path(__file__).with_name("evolve_endpoint.py")
    raw = path.read_bytes()
    check(sha(raw) == policy["workerDigest"] and sha(Path(__file__).read_bytes()) == policy["transportDigest"])
    return raw, runpy.run_path(str(path))


def stage(directory, policy, invocation_id, archive, deadline):
    worker, api = pinned_worker(policy)
    cost = api["ROUND_TRIP_BPS"]
    check(policy.get("roundTripBps", cost) == cost)
    view = (directory / "view.json").read_bytes()
    check(sha(view) == policy["snapshotDigest"])
    training = policy["op"] == "train"
    data = policy["input"]
    check(data["op"] == policy["op"] and (training or policy["op"] == "evaluate_holdout"))
    check(data["trainingSplitName"] == "train" if training else data["holdoutSplitName"] == "inner_development")
    check(policy["startMs"] < policy["endMs"] <= policy["sealedFromMs"])
    snapshot = json.loads(view)
    check(snapshot["split"] == ("train" if training else "inner_development"))
    check(set(snapshot) == {"rows", "feature", "split"})
    check(all(set(row) == {"availableMs", "decisionMs", "realizedMs", "signal", "forwardBps"}
              for row in snapshot["rows"]))
    rows = api["load_rows"](directory, policy)
    horizon = rows[0][3] - rows[0][2]
    # Do not serialize the whole admission, registry request, local paths or CLI configuration.
    job = {k: policy[k] for k in ("op", "feature", "snapshotDigest", "startMs", "endMs", "sealedFromMs", "costUsd")}
    job.update(invocationId=invocation_id, deadline=deadline, trainingStages=policy["trainingStages"])
    with zipfile.ZipFile(archive, "x", compression=zipfile.ZIP_DEFLATED) as bundle:
        if training:
            job["artifactPrefix"] = "model:"
            job["input"] = {"trainingRunId": data["trainingRunId"],
                            "hyperparameters": {"learningRate": api["learning_rate"](data["hyperparameters"])}}
        else:
            model = (directory / "model.json").read_bytes()
            check(sha(model) == data["modelArtifactDigest"] == policy["modelDigest"])
            artifact = json.loads(model)
            api["validate_model"](artifact)
            check(artifact["trainingStages"] == job["trainingStages"])
            bundle.writestr("model.json", model)
            job["roundTripBps"] = policy["roundTripBps"]
            job["input"] = {k: data[k] for k in ("trainingRunId", "modelArtifactDigest", "isBaseline", "minSamples") if k in data}
        bundle.writestr("evolve_endpoint.py", worker)
        bundle.writestr("view.json", view)
        bundle.writestr("policy.json", json.dumps(job, allow_nan=False))
    return sha(archive.read_bytes()), len(snapshot["rows"]), horizon


def verify(raw, stdout, expected, policy, samples, horizon):
    markers = [line for line in stdout.splitlines() if line.startswith(b"MONDAY_RESULT_")]
    check(markers == [b"MONDAY_RESULT_" + sha(raw).encode()])
    output = json.loads(raw)
    check(output["inputDigest"] == expected)
    result = output["result"]
    if policy["op"] == "train":
        model = output["model"].encode()
        check(sha(model) == result["artifactDigest"] and result["datasetSnapshotDigest"] == policy["snapshotDigest"])
        check(result["trainingCostUsd"] == policy["costUsd"] and result["metrics"]["sampleCount"] == samples)
        _, api = pinned_worker(policy)
        artifact = json.loads(model)
        api["validate_model"](artifact)
        check(artifact["trainingStages"] == policy["trainingStages"] and
              artifact["horizonMs"] == horizon and
              artifact["learningRate"] == api["learning_rate"](policy["input"]["hyperparameters"]) and
              artifact["trainingRunId"] == policy["input"]["trainingRunId"] and
              artifact["trainingSnapshot"] == policy["snapshotDigest"] and
              artifact["trainingEndMs"] == policy["endMs"] and artifact["feature"] == policy["feature"])
        result["artifactUri"] = policy["artifactPrefix"].rstrip("/") + "/" + sha(model)
        return result, model
    check(output["model"] is None and result["modelArtifactDigest"] == policy["modelDigest"])
    check(result["holdoutSnapshotDigest"] == policy["snapshotDigest"] and result["evalCostUsd"] == policy["costUsd"])
    check(type(result["sampleCount"]) is int and result["sampleCount"] == samples)
    metrics = result["metrics"]
    check(isinstance(metrics, dict) and set(metrics) == {"meanNetBps", "executedCount", "safetyScore"})
    mean, executed, safety = metrics["meanNetBps"], metrics["executedCount"], metrics["safetyScore"]
    check(type(mean) in (int, float) and math.isfinite(mean))
    check(type(executed) is int and 0 <= executed <= samples)
    check(type(safety) in (int, float) and 0 <= safety <= 1)
    if executed:
        check(round(safety * executed) / executed == safety)
    else:
        check(safety == 0 and mean == 0)
    return result, None


def run_colab(directory: Path, policy: dict, invocation_id: str, session: str) -> tuple[dict, bytes | None]:
    check(policy["executionMode"] == "async_callback" and policy["backend"] == "colab")
    check(policy["gpu"] == "T4" and policy["poolRef"].endswith(":T4") and invocation_id)
    seconds = policy["timeoutSeconds"]
    check(type(seconds) is int and 120 <= seconds <= 3600)
    deadline = min(policy["expiresAt"], time.time() + seconds)
    check(math.isfinite(deadline) and deadline - time.time() > 90)
    work_until = deadline - 60
    # The controller verifies the Allocated lease and receipt. Only its owner starts or stops the session.
    check(isinstance(session, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", session))
    config = directory / "colab.json"
    check(config.is_file() and not config.is_symlink())
    state = directory / "colab"
    env = {key: os.environ[key] for key in ("HOME", "PATH")}
    cli = ["colab", "--auth=adc", "--config", str(config.resolve())]

    def call(operation, *args, code=None):
        remaining = work_until - time.time()
        if remaining <= 0:
            raise TimeoutError("Colab attempt expired")
        return subprocess.run(
            [*cli, operation, "-s", session, *args], env=env, input=code or b"",
            stdout=subprocess.PIPE if code else subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            timeout=min(remaining, 240), check=True,
        ).stdout

    with tempfile.TemporaryDirectory(dir=directory) as temp:
        archive, output = Path(temp) / "attempt.zip", Path(temp) / "result.json"
        identity, samples, horizon = stage(directory, policy, invocation_id, archive, work_until)
        # Do not repeat a dispatch after an ambiguous response. Keep the session for reconciliation.
        state.mkdir(mode=0o700)
        (state / "session.json").write_text(json.dumps({
            "session": session, "invocationId": invocation_id, "inputDigest": identity,
        }))
        remote = f"/content/monday-{identity}"
        call("upload", str(archive), remote + ".zip")
        stdout = call("exec", code=(f"expected_digest = '{identity}'\n" + REMOTE).encode())
        call("download", remote + ".json", str(output))
        result = verify(output.read_bytes(), stdout, identity, policy, samples, horizon)
        check(time.time() < deadline)
        return result
