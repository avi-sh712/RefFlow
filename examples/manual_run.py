"""Exercise RefFlow locally. Only the 'live' scenario can call OpenAI."""

import argparse
from dataclasses import asdict
from graphlib import CycleError
import json

from refflow import Advice, DAG, LocalRunner, RecoveryAgent


class DemoAgent(RecoveryAgent):
    """Make a predictable decision for the offline recovery scenarios."""

    def __init__(self, action):
        self.action = action

    def decide(self, task, error):
        return Advice(self.action, f"Demo decision for {task.name}: {self.action}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=[
        "success", "fail", "cycle", "suggest", "retry", "fallback", "live"
    ])
    case = parser.parse_args().case
    dag = DAG("manual_test")
    calls = 0

    def fetch():
        nonlocal calls
        calls += 1
        if case in ("success", "cycle") or (case == "retry" and calls == 2):
            print("Fetched sample input")
            return
        raise TimeoutError("Sample input timed out")

    source = dag.python(
        "fetch", fetch, retry_safe=(case == "retry"),
        fallback=(lambda: print("Using sample cache")) if case == "fallback" else None,
        ai_hint="This example simulates a timeout while fetching sample input.",
    )
    report = dag.python("report", lambda: print("Ran report"))
    dag.python("independent", lambda: print("Ran independent task"))
    dag.depends(report, on=[source])
    if case == "cycle":
        dag.depends(source, on=[report])

    agent = None
    if case in ("suggest", "retry", "fallback"):
        agent = DemoAgent(case)
    elif case == "live":
        agent = RecoveryAgent()

    try:
        run = LocalRunner(agent=agent).run(dag)
    except CycleError as error:
        print(error)
        return 1
    print(json.dumps(asdict(run), indent=2))
    return int(run.state == "failed")


if __name__ == "__main__":
    raise SystemExit(main())
