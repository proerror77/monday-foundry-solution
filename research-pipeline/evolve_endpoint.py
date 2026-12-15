"""Loopback Foundry adapter for one controller-admitted training or evaluation attempt."""

import argparse
import hashlib
import hmac
import json
import math
import os
import random
import re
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
    validate_stages(policy.get("trainingStages"))
    require(data["op"] == policy["op"])
    if "evolveJobId" in data:
        require(type(data["evolveJobId"]) is str and data["evolveJobId"].strip())
    if data["op"] == "train":
        require(data["trainingSplitName"] == "train")
        require(data["datasetSnapshotDigest"] == policy["snapshotDigest"])
        require(data["trainingRunId"] and data["modelName"] and data["targetVersion"])
        learning_rate(data["hyperparameters"])
        require(number(policy.get("roundTripBps", ROUND_TRIP_BPS)) == ROUND_TRIP_BPS)
    else:
        require(data["op"] == "evaluate_holdout")
        require(number(policy["roundTripBps"]) == ROUND_TRIP_BPS)
        require(data["holdoutSplitName"] == "inner_development")
        require(data["holdoutSnapshotDigest"] == policy["snapshotDigest"])
        require(data["primaryMetric"] == "meanNetBps")
        require(type(data["minSamples"]) is int and data["minSamples"] > 0)
        require(data["modelArtifactId"] and data["modelArtifactDigest"] == policy["modelDigest"])
        if data.get("isBaseline") is True:
            require("roundNumber" not in data and "trainingRunId" not in data)
            return
        require(data["trainingRunId"])
    # Foundry compute_ml supplies these together. Ordinary research attempts have neither.
    require(("evolveJobId" in data) == ("roundNumber" in data))
    if "roundNumber" in data:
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
        rows.append((row["signal"], row["forwardBps"], decision, realized))
    _, stages = training_recipe(policy.get("trainingStages"))
    horizon(rows, training and offline_dqn in stages)
    return rows


ROUND_TRIP_BPS = 15
ACTIONS = (-1, 0, 1)
WIDTH = 6
DISCOUNT = 0.9


def learning_rate(params):
    require(isinstance(params, dict) and set(params) == {"learningRate"})
    rate = number(params["learningRate"])
    require(0.001 <= rate <= 0.03)
    return rate


def horizon(rows, require_transition):
    require(len(rows) >= 2)
    duration = rows[0][3] - rows[0][2]
    require(duration > 0)
    previous = None
    connected = False
    for signal, forward, decision, realized in rows:
        number(signal)
        number(forward)
        require(type(decision) is int and type(realized) is int and realized - decision == duration)
        require(previous is None or previous <= decision)
        connected |= previous == decision
        previous = realized
    require(connected or not require_transition)
    return duration


def forward_pass(layers, signal):
    # Each neuron stores input weights followed by one bias.
    activations = [[signal]]
    for i, layer in enumerate(layers):
        values = [number(neuron[-1] + sum(w * x for w, x in zip(neuron, activations[-1])))
                  for neuron in layer]
        activations.append(values if i == len(layers) - 1 else [math.tanh(v) for v in values])
    return activations


def zeros(layers):
    return [[[0.0] * len(neuron) for neuron in layer] for layer in layers]


def optimize(layers, signals, targets, rate, epochs):
    # Full-batch Adam on squared error. Reset moments for each fixed target.
    first, second = zeros(layers), zeros(layers)
    for step in range(1, epochs + 1):
        gradients = zeros(layers)
        for signal, target in zip(signals, targets):
            values = forward_pass(layers, signal)
            delta = [y - t for y, t in zip(values[-1], target)]
            for i in reversed(range(len(layers))):
                inputs = values[i]
                for grad, error in zip(gradients[i], delta):
                    for j, x in enumerate(inputs):
                        grad[j] += error * x
                    grad[-1] += error
                if i:
                    delta = [(1 - x*x) * sum(w[j] * d for w, d in zip(layers[i], delta))
                             for j, x in enumerate(inputs)]
        for layer, gradient, m, v in zip(layers, gradients, first, second):
            for weights, grad, mean, square in zip(layer, gradient, m, v):
                for j, g in enumerate(grad):
                    g /= len(signals)
                    mean[j] = 0.9 * mean[j] + 0.1 * g
                    square[j] = 0.999 * square[j] + 0.001 * g*g
                    m_hat = mean[j] / (1 - 0.9**step)
                    v_hat = square[j] / (1 - 0.999**step)
                    weights[j] -= rate * m_hat / (math.sqrt(v_hat) + 1e-8)


def bellman_targets(rows, q_values, return_scale):
    # Actions expire at realization. The next market state is exogenous.
    # Use all three counterfactual rewards and never bootstrap across a gap.
    targets = []
    for i, (_, forward, _, realized) in enumerate(rows):
        connected = i + 1 < len(rows) and rows[i + 1][2] == realized
        continuation = DISCOUNT * max(q_values[i + 1]) if connected else 0
        targets.append([(a * forward - abs(a) * ROUND_TRIP_BPS) / return_scale + continuation
                        for a in ACTIONS])
    return targets


def supervised_return(layers, dense, rows, signals, return_scale, rate):
    layers.append(dense(WIDTH, 1))
    optimize(layers, signals, [[row[1] / return_scale] for row in rows], rate, 24)
    # A return estimate yields a net reward for each action, also usable as a warm start.
    head = layers[-1][0]
    layers[-1] = [[a*w for w in head[:-1]] + [a*head[-1] - abs(a)*ROUND_TRIP_BPS / return_scale]
                  for a in ACTIONS]


def offline_dqn(layers, dense, rows, signals, return_scale, rate):
    if len(layers) == 2:
        layers.append(dense(WIDTH, len(ACTIONS)))
    for _ in range(8):
        # Freeze every target prediction before fitting the next Q network.
        q_values = [forward_pass(layers, x)[-1] for x in signals]
        optimize(layers, signals, bellman_targets(rows, q_values, return_scale), rate, 3)


# Only these ordered compositions may run. Never resolve executable names from request data.
RECIPES = {
    ("supervised_return",): ("supervised_return_v1", (supervised_return,)),
    ("offline_dqn",): ("offline_dqn_v1", (offline_dqn,)),
    ("supervised_return", "offline_dqn"): ("dlrl_dqn_v1", (supervised_return, offline_dqn)),
}


def training_recipe(stages):
    require(type(stages) is list and all(type(name) is str for name in stages))
    require(tuple(stages) in RECIPES)
    return RECIPES[tuple(stages)]


def validate_stages(stages):
    kind, _ = training_recipe(stages)
    return kind


def validate_model(model):
    require(isinstance(model, dict) and set(model) == {
        "kind", "trainingStages", "feature", "trainingRunId", "trainingSnapshot", "trainingEndMs", "learningRate",
        "horizonMs", "roundTripBps", "signalMean", "signalScale", "returnScale", "layers",
    })
    require(model["kind"] == validate_stages(model["trainingStages"]))
    require(number(model["roundTripBps"]) == ROUND_TRIP_BPS)
    learning_rate({"learningRate": model["learningRate"]})
    require(all(type(model[k]) is str and model[k].strip() for k in ("feature", "trainingRunId")))
    require(isinstance(model["trainingSnapshot"], str) and re.fullmatch("[a-f0-9]{64}", model["trainingSnapshot"]))
    require(type(model["horizonMs"]) is int and model["horizonMs"] > 0)
    require(type(model["trainingEndMs"]) is int and model["trainingEndMs"] > model["horizonMs"])
    number(model["signalMean"])
    require(number(model["signalScale"]) > 0 and number(model["returnScale"]) >= ROUND_TRIP_BPS)
    require(type(model["layers"]) is list and len(model["layers"]) == 3)
    for layer, inputs, outputs in zip(model["layers"], (1, WIDTH, WIDTH), (WIDTH, WIDTH, len(ACTIONS))):
        require(type(layer) is list and len(layer) == outputs)
        for neuron in layer:
            require(type(neuron) is list and len(neuron) == inputs + 1)
            for weight in neuron:
                number(weight)


def standardize(signal, mean, scale):
    z = (number(signal) - mean) / scale
    require(abs(z) <= 1e6)
    return z


def predict(model, signal):
    validate_model(model)
    z = standardize(signal, model["signalMean"], model["signalScale"])
    q = forward_pass(model["layers"], z)[-1]
    return ACTIONS[q.index(max(q))] if q.count(max(q)) == 1 else 0


def predict_registered(model, signal, hyperparameters):
    require(learning_rate(hyperparameters) == model["learningRate"])
    return predict(model, signal)


def fit(rows, policy):
    data = policy["input"]
    require(number(policy.get("roundTripBps", ROUND_TRIP_BPS)) == ROUND_TRIP_BPS)
    rate = learning_rate(data["hyperparameters"])
    kind, stages = training_recipe(policy.get("trainingStages"))
    duration = horizon(rows, offline_dqn in stages)
    require(rows[-1][3] < policy["endMs"])
    mean = math.fsum(row[0] for row in rows) / len(rows)
    scale = math.sqrt(math.fsum((row[0] - mean)**2 for row in rows) / len(rows))
    require(number(scale) > 0)
    return_scale = max(ROUND_TRIP_BPS, math.sqrt(math.fsum(row[1]**2 for row in rows) / len(rows)))
    signals = [standardize(row[0], mean, scale) for row in rows]
    rng = random.Random(42)

    def dense(inputs, outputs):
        limit = math.sqrt(6 / (inputs + outputs))
        return [[rng.uniform(-limit, limit) for _ in range(inputs)] + [0.0] for _ in range(outputs)]

    layers = [dense(1, WIDTH), dense(WIDTH, WIDTH)]
    for train_stage in stages:
        train_stage(layers, dense, rows, signals, return_scale, rate)

    artifact = {
        "kind": kind, "trainingStages": policy["trainingStages"], "feature": policy["feature"], "learningRate": rate,
        "trainingEndMs": policy["endMs"], "trainingSnapshot": policy["snapshotDigest"],
        "trainingRunId": data["trainingRunId"], "horizonMs": duration, "roundTripBps": ROUND_TRIP_BPS,
        "signalMean": mean, "signalScale": scale, "returnScale": return_scale, "layers": layers,
    }
    validate_model(artifact)
    model = encode(artifact)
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
    validate_model(model)
    require(model["trainingStages"] == policy.get("trainingStages"))
    require(model["feature"] == policy["feature"])
    require(model["trainingSnapshot"] != policy["snapshotDigest"])
    require(model["trainingEndMs"] <= policy["startMs"])
    require(horizon(rows, False) == model["horizonMs"])
    if data.get("isBaseline") is not True:
        require(model["trainingRunId"] == data["trainingRunId"])
    require(len(rows) >= data["minSamples"])
    cost = number(policy["roundTripBps"])
    require(cost == ROUND_TRIP_BPS)
    executed_returns = []
    for x, y, _, _ in rows:
        action = predict(model, x)
        if action:
            executed_returns.append(action * y - cost)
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
        "evolveJobId": request["input"].get("evolveJobId"),
        "trainingStages": policy["trainingStages"],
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
