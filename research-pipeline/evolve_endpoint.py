"""Loopback Foundry adapter for one controller-admitted Ridge attempt."""

import argparse
import hashlib
import hmac
import json
import math
import os
import runpy
import sys
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

MAX_BODY = 64 * 1024


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def require(condition):
    if not condition:
        raise ValueError("Invalid research input")


def number(value):
    require(type(value) in (int, float) and math.isfinite(value))
    return value


def check_request(request, policy):
    require(request["ontology"] == "MondayV2" and request["executionMode"] == policy.get("executionMode", "sync"))
    require(request["executionMode"] in ("sync", "async_callback"))
    require(request["ontologyRelease"] == policy["release"])
    require(request["endpointRid"] == policy["endpointRid"])
    require(request["invocationId"] and request.get("functionName") is None)
    require(not {"modelArtifactDigest", "modelName", "modelVersion", "modelBindingId"} & request.keys())
    data = request["input"]
    require(encode(data) == encode(policy["input"]))
    require(data["evolveJobId"] and data["op"] == policy["op"])
    if data["op"] == "train":
        require(data["trainingSplitName"] == "train")
        require(data["datasetSnapshotDigest"] == policy["snapshotDigest"])
        require(data["trainingRunId"] and data["modelName"] and data["targetVersion"])
        require(set(data["hyperparameters"]) == {"alpha"})
        require(number(data["hyperparameters"]["alpha"]) > 0)
    else:
        require(data["op"] == "evaluate_holdout")
        require(data["holdoutSplitName"] == "inner_development")
        require(data["holdoutSnapshotDigest"] == policy["snapshotDigest"])
        require(data["primaryMetric"] == "meanNetBps")
        require(type(data["minSamples"]) is int and data["minSamples"] > 0)
        require(data["modelArtifactId"] and data["modelArtifactDigest"] == policy["modelDigest"])
        if data.get("isBaseline") is True:
            require("roundNumber" not in data and "trainingRunId" not in data)
            return
        require(data["trainingRunId"])
    require(type(data["roundNumber"]) is int and data["roundNumber"] > 0)


def load_rows(directory, policy):
    raw = (directory / "view.json").read_bytes()
    require(digest(raw) == policy["snapshotDigest"])
    view = json.loads(raw)
    training = policy["op"] == "train"
    require(view["split"] == ("train" if training else "inner_development"))
    require(view["feature"] == policy["feature"])
    start, end = policy["startMs"], policy["endMs"]
    require(all(type(t) is int for t in (start, end, policy["sealedFromMs"])))
    require(start < end <= policy["sealedFromMs"])
    previous_end = start
    rows = []
    for row in view["rows"]:
        available, decision, realized = row["availableMs"], row["decisionMs"], row["realizedMs"]
        require(all(type(t) is int for t in (available, decision, realized)))
        require(available <= decision and previous_end <= decision < realized < end)
        previous_end = realized
        rows.append((number(row["signal"]), number(row["forwardBps"])))
    require(len(rows) >= 2)
    return rows


def fit(rows, policy):
    data = policy["input"]
    alpha = data["hyperparameters"]["alpha"]
    x_mean = math.fsum(x for x, _ in rows) / len(rows)
    y_mean = math.fsum(y for _, y in rows) / len(rows)
    variance = math.fsum((x - x_mean) ** 2 for x, _ in rows)
    require(variance > 0)
    covariance = math.fsum((x - x_mean) * (y - y_mean) for x, y in rows)
    slope = covariance / (variance + alpha)
    model = encode({
        "feature": policy["feature"], "slope": slope, "intercept": y_mean - slope * x_mean,
        "trainingEndMs": policy["endMs"], "trainingSnapshot": policy["snapshotDigest"],
        "trainingRunId": data["trainingRunId"], "alpha": alpha,
    })
    identity = digest(model)
    return {
        "artifactDigest": identity, "artifactUri": policy["artifactPrefix"].rstrip("/") + "/" + identity,
        "datasetSnapshotDigest": policy["snapshotDigest"], "trainingCostUsd": policy["costUsd"],
        "metrics": {"sampleCount": len(rows)},
    }, model


def score(directory, rows, policy):
    data = policy["input"]
    raw = (directory / "model.json").read_bytes()
    require(digest(raw) == data["modelArtifactDigest"])
    model = json.loads(raw)
    require(model["feature"] == policy["feature"])
    require(model["trainingSnapshot"] != policy["snapshotDigest"])
    require(model["trainingEndMs"] <= policy["startMs"])
    number(model["slope"])
    number(model["intercept"])
    if data.get("isBaseline") is not True:
        require(model["trainingRunId"] == data["trainingRunId"])
    require(len(rows) >= data["minSamples"])
    cost = number(policy["roundTripBps"])
    require(cost > 0)
    executed_returns = []
    for x, y in rows:
        forecast = number(model["slope"] * x + model["intercept"])
        if abs(forecast) > cost:
            executed_returns.append(math.copysign(1, forecast) * y - cost)
    executed = len(executed_returns)
    nonnegative = sum(outcome >= 0 for outcome in executed_returns)
    return {
        "modelArtifactDigest": digest(raw), "holdoutSnapshotDigest": policy["snapshotDigest"],
        "metrics": {
            "meanNetBps": math.fsum(executed_returns) / len(rows),
            "executedCount": executed,
            "safetyScore": nonnegative / executed if executed else 0,
        },
        "sampleCount": len(rows), "evalCostUsd": policy["costUsd"],
    }, None


def publish(path, content):
    temporary = path.with_suffix(".pending")
    with temporary.open("xb") as stream:
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())
    os.link(temporary, path)
    temporary.unlink()


def controller_event(invocation_id, event, **payload):
    # The controller reads and writes the Registry with its own credentials.
    print(json.dumps({"invocationId": invocation_id, "event": event, **payload}, allow_nan=False), flush=True)
    reply = sys.stdin.readline()
    if event == "dispatch":
        return json.loads(reply)["session"]
    require(reply == "matched\n")


def invoke(directory, request, key, managed=False, acknowledge=None):
    # The external controller owns admission, revocation and the per-attempt directory.
    policy_bytes = (directory / "admission.json").read_bytes()
    policy = json.loads(policy_bytes)
    require(key and key == policy["idempotencyKey"])
    require(all(policy[field] for field in ("studyId", "planVersionId", "leaseId", "attemptId")))
    require(time.time() < number(policy["expiresAt"]) and number(policy["costUsd"]) >= 0)
    check_request(request, policy)
    identity = digest(encode({"policy": digest(policy_bytes), "request": request, "key": key}))
    callback = request["executionMode"] == "async_callback"
    invocation_id = request["invocationId"]
    if callback:
        require(managed and acknowledge and policy["backend"] == "colab")
    if managed:
        controller_event(invocation_id, "admit", hash=digest(policy_bytes))
        require(time.time() < policy["expiresAt"])
    claim = directory / "claim"
    receipt = directory / "receipt.json"
    try:
        with claim.open("x") as stream:
            stream.write(identity)
    except FileExistsError:
        if callback or claim.read_text() != identity or not receipt.exists():
            raise FileExistsError("Attempt requires reconciliation")
        recorded = json.loads(receipt.read_bytes())
        require(recorded["identity"] == identity)
        result = recorded["result"]
        if policy["op"] == "train":
            require(digest((directory / result["artifactDigest"]).read_bytes()) == result["artifactDigest"])
        return result

    rows = load_rows(directory, policy)
    if callback:
        transport = Path(__file__).with_name("evolve_colab.py")
        require(digest(transport.read_bytes()) == policy["transportDigest"])
        acknowledge()
        session = controller_event(invocation_id, "dispatch", hash=digest(policy_bytes))
        run_colab = runpy.run_path(str(transport))["run_colab"]
        result, model = run_colab(directory, policy, invocation_id, session)
    elif policy["op"] == "train":
        result, model = fit(rows, policy)
    else:
        result, model = score(directory, rows, policy)
    require((directory / "admission.json").read_bytes() == policy_bytes and time.time() < policy["expiresAt"])
    if managed:
        controller_event(invocation_id, "publish", hash=digest(policy_bytes))
        require(time.time() < policy["expiresAt"])
    if model is not None:
        publish(directory / result["artifactDigest"], model)
    publish(receipt, encode({
        "identity": identity, "invocationId": request["invocationId"], "result": result,
        "studyId": policy["studyId"], "planVersionId": policy["planVersionId"],
        "leaseId": policy["leaseId"], "attemptId": policy["attemptId"],
        "evolveJobId": request["input"]["evolveJobId"],
        "trainingRunId": request["input"].get("trainingRunId"),
    }))
    return result


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def respond(self, status, payload):
        output = encode(payload)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(output)))
        self.end_headers()
        self.wfile.write(output)
        self.wfile.flush()

    def do_POST(self):
        queued = False

        def acknowledge():
            nonlocal queued
            self.respond(202, {"status": "queued", "jobId": "monday:" + request["invocationId"]})
            queued = True

        try:
            require(self.path == "/compute")
            require(hmac.compare_digest(self.headers.get("Authorization", ""), self.server.authorization))
            length = int(self.headers["Content-Length"])
            require(0 < length <= MAX_BODY)
            request = json.loads(self.rfile.read(length))
            require(request["invocationId"] == self.headers["x-mdn-compute-invocation-id"])
            require(request["endpointRid"] == self.headers["x-mdn-compute-endpoint-rid"])
            require(self.headers["x-mdn-ontology"] == "MondayV2")
            result = invoke(self.server.directory, request, self.headers["x-idempotency-key"],
                            self.server.managed, acknowledge)
        except Exception as error:
            if not queued:
                if isinstance(error, FileExistsError):
                    self.send_error(409, "Attempt requires reconciliation")
                else:
                    self.send_error(400, "Research request rejected")
                return
            event = "failed"
        else:
            if not queued:
                self.respond(200, result)
                return
            event = "succeeded"
        # One queued attempt owns this process. Its terminal status must be read back by the controller.
        controller_event(request["invocationId"], event, result=result if event == "succeeded" else None)
        raise SystemExit(0)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--port", type=int, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--managed", action="store_true")
    mode.add_argument("--fixture", action="store_true")
    args = parser.parse_args()
    require(args.managed or args.port == 0)
    os.umask(0o077)
    token = os.environ.pop("MONDAY_ENDPOINT_TOKEN").strip()
    require(len(token) >= 32)
    with HTTPServer(("127.0.0.1", args.port), Handler) as server:
        server.managed = args.managed
        server.directory = args.directory
        server.authorization = "Bearer " + token
        print(server.server_port, flush=True)
        server.serve_forever()
