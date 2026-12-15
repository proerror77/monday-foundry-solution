"""Validate training stages and views or compute a training-only zero-fit diagnostic."""

import json
import math
import runpy
import sys
from pathlib import Path


def zero_fit(rows, primary_cost):
    # Funding is already in forwardBps. Freeze actions once for both cost scenarios.
    actions = [(x > 0) - (x < 0) for x, *_ in rows]
    gross = [a * row[1] for a, row in zip(actions, rows) if a]
    count = len(rows)
    executed = len(gross)

    def scenario(cost):
        net = [value - cost for value in gross]
        nonloss = sum(value >= 0 for value in net)
        # Flat actions do not change the cumulative net path.
        cumulative = peak = drawdown = 0.0
        for value in net:
            cumulative += value
            peak = max(peak, cumulative)
            drawdown = max(drawdown, peak - cumulative)
        return dict(roundTripBps=cost, meanCostBps=cost * executed / count,
                    meanNetBps=math.fsum(net) / count, nonlossCount=nonloss,
                    lossCount=executed - nonloss, safetyScore=nonloss / executed if executed else 0,
                    worstExecutedBps=min(net, default=None), maxAdditiveDrawdownBps=drawdown)

    return dict(sampleCount=count, executedCount=executed, flatCount=count - executed,
                longCount=actions.count(1), shortCount=actions.count(-1),
                meanGrossBps=math.fsum(gross) / count, primary=scenario(primary_cost), stress=scenario(25))


def validate(root, plan):
    worker = Path(__file__).with_name("evolve_endpoint.py")
    api = runpy.run_path(str(worker))
    require = api["require"]
    require(api["digest"](worker.read_bytes()) == plan["workerDigest"])
    api["validate_stages"](plan["trainingStages"])

    def load(split, op):
        directory = root / split
        path = directory / "view.json"
        require(not directory.is_symlink() and not path.is_symlink() and path.is_file())
        policy = dict(plan[split], op=op, feature=plan["feature"], sealedFromMs=plan["sealedFromMs"],
                      trainingStages=plan["trainingStages"])
        rows = api["load_rows"](directory, policy)
        # Colab transports only these fields. Verify the same bytes before parsing them.
        raw = path.read_bytes()
        require(api["digest"](raw) == policy["snapshotDigest"])
        view = json.loads(raw)
        require(set(view) == {"rows", "feature", "split"})
        require(all(set(row) == {"availableMs", "decisionMs", "realizedMs", "signal", "forwardBps"}
                    for row in view["rows"]))
        return rows

    train = load("train", "train")
    if plan.get("zeroFit") is True:
        return api["encode"](zero_fit(train, api["ROUND_TRIP_BPS"]))
    dev = load("inner_development", "evaluate_holdout")
    require(train[0][3] - train[0][2] == dev[0][3] - dev[0][2])
    return b""


if __name__ == "__main__":
    sys.stdout.buffer.write(validate(Path(sys.argv[1]), json.load(sys.stdin)))
