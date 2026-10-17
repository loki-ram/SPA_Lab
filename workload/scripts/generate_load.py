import os
import sys
import argparse
import time
import yaml
from ..app.runner import RequestRunner
from ..app.telemetry.emitter import emitter

def main():
    parser = argparse.ArgumentParser(description="Run real workflow requests and emit telemetry.")
    parser.add_argument("--rounds", type=int, default=1, help="Number of times to run the query set.")
    parser.add_argument("--interval", type=float, default=0.0, help="Seconds to wait between requests.")
    args = parser.parse_args()

    runner = RequestRunner()
    project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
    q_file = os.path.join(project_root, "workload", "queries", "queries.yaml")
    if not os.path.exists(q_file):
        raise FileNotFoundError(f"Query file not found: {q_file}")

    with open(q_file, "r") as f:
        data = yaml.safe_load(f)
        queries = data.get("queries", [])
        try:
            for round_number in range(args.rounds):
                for query_number, query in enumerate(queries):
                    run_id = f"real-run-{round_number + 1}-{query_number + 1}"
                    runner.run_single(query["query"], query["task_type"], run_id)
                    if args.interval > 0:
                        time.sleep(args.interval)
        finally:
            emitter.flush()
                
if __name__ == "__main__":
    main()
