"""Independent client process for the scheduler contention test."""

import json
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from dispatch import Fixture
from trace_queue import Ready, TraceQueue


class SlowFixture(Fixture):
    def fetch(self, work, env, query_id, lease, engine):
        with (root / "events").open("a") as f:
            print(env, query_id, "start", file=f, flush=True)
            time.sleep(0.08)
            rows = super().fetch(work, env, query_id, lease, engine)
            print(env, query_id, "end", file=f, flush=True)
        return rows


if __name__ == "__main__":
    root = Path(sys.argv[1])
    queue = TraceQueue(root, SlowFixture(sys.argv[2]), poll=0.01)
    requests = json.loads((root / "ready.json").read_bytes())
    results = queue.dispatch(Ready(**request) for request in requests)
    print(json.dumps(sum(r["success"] for r in results.values())))
