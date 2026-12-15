"""Check the two local views with the pinned worker before proposing a plan."""

import json
import runpy
import sys
from pathlib import Path


def validate(root, plan):
    worker = Path(__file__).with_name("evolve_endpoint.py")
    api = runpy.run_path(str(worker))
    require = api["require"]
    require(api["digest"](worker.read_bytes()) == plan["workerDigest"])
    horizon = None
    for split, op in (("train", "train"), ("inner_development", "evaluate_holdout")):
        directory = root / split
        path = directory / "view.json"
        require(not directory.is_symlink() and not path.is_symlink() and path.is_file())
        policy = dict(plan[split], op=op, feature=plan["feature"], sealedFromMs=plan["sealedFromMs"])
        rows = api["load_rows"](directory, policy)
        duration = rows[0][3] - rows[0][2]
        require(horizon is None or horizon == duration)
        horizon = duration
        # Colab transports only these fields. Verify the same bytes before parsing them.
        raw = path.read_bytes()
        require(api["digest"](raw) == policy["snapshotDigest"])
        view = json.loads(raw)
        require(set(view) == {"rows", "feature", "split"})
        require(all(set(row) == {"availableMs", "decisionMs", "realizedMs", "signal", "forwardBps"}
                    for row in view["rows"]))


if __name__ == "__main__":
    validate(Path(sys.argv[1]), json.load(sys.stdin))
