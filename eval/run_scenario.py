import argparse
import yaml
import json
import os
import random
import time
import signal
from elasticsearch import Elasticsearch
from datetime import datetime

class Runner:
    def __init__(self, scenario_path, run_id, seed):
        self.scenario_path = scenario_path
        self.run_id = run_id
        self.seed = seed
        self.state_file = f".state/{run_id}.json"
        self.faults_file = ".state/faults_active.json"
        self.ground_truth_file = f"eval/results/{run_id}/ground_truth.jsonl"
        self.es = Elasticsearch(hosts=[os.environ.get('ES_HOST', 'http://localhost:9200')])
        self.state = {"completed_phases": [], "interrupted_fault": None}
        self.running = True
        
        os.makedirs(os.path.dirname(self.ground_truth_file), exist_ok=True)
        os.makedirs(".state", exist_ok=True)
        
        if os.path.exists(self.state_file):
            with open(self.state_file, 'r') as f:
                self.state = json.load(f)

    def save_state(self):
        with open(self.state_file, 'w') as f:
            json.dump(self.state, f)

    def write_gt(self, record):
        with open(self.ground_truth_file, 'a') as f:
            f.write(json.dumps(record) + "\n")
        try:
            index = f"llm-groundtruth-{datetime.utcnow().strftime('%Y.%m.%d')}"
            self.es.index(index=index, document=record)
        except Exception as e:
            print(f"Failed to index ground truth: {e}")

    def run_requests(self, count, task_mix):
        print(f"Running {count} requests with mix: {task_mix}")
        # In a real impl, this would call workload/app/runner.py or simulate it
        time.sleep(count * 0.1)

    def run(self):
        with open(self.scenario_path, 'r') as f:
            scenario = yaml.safe_load(f)['scenario']
            
        random.seed(self.seed)

        for phase in scenario['phases']:
            phase_name = phase['phase']
            if phase_name in self.state["completed_phases"]:
                print(f"Skipping completed phase: {phase_name}")
                continue
                
            print(f"Starting phase: {phase_name}")
            start_ts = int(time.time() * 1000)

            if phase_name == 'warmup' or phase_name == 'soak':
                self.run_requests(phase['requests'], phase['task_mix'])
                self.write_gt({"phase_id": f"{self.run_id}_{phase_name}", "run_id": self.run_id, "phase": phase_name, "start_ts": start_ts, "end_ts": int(time.time() * 1000), "requests": phase['requests']})
                self.state["completed_phases"].append(phase_name)
                self.save_state()

            elif phase_name == 'checkpoint':
                print(phase['message'].replace('<run_id>', self.run_id))
                return

            elif phase_name == 'fault_episodes':
                episodes = phase['episodes']
                random.shuffle(episodes)
                
                for ep in episodes:
                    if not self.running: return
                    ep_name = ep['name']
                    if ep_name in self.state.get("completed_episodes", []):
                        continue
                        
                    print(f"Starting episode: {ep_name}")
                    
                    with open(self.faults_file, 'w') as f:
                        json.dump({"fault_type": ep['fault_type'], "scope": ep['scope'], "params": ep['params']}, f)
                        
                    ep_start = int(time.time() * 1000)
                    self.run_requests(ep['fault_requests'], ep['fault_task_mix'])
                    
                    if os.path.exists(self.faults_file):
                        os.remove(self.faults_file)
                        
                    self.run_requests(ep['normal_requests'], {"simple_qa": 0.25, "technical_research": 0.25, "current_events": 0.25, "hybrid_research": 0.25})
                    ep_end = int(time.time() * 1000)
                    
                    self.write_gt({
                        "fault_id": f"{self.run_id}_{ep_name}",
                        "run_id": self.run_id,
                        "fault_type": ep['fault_type'],
                        "scope": ep['scope'],
                        "params": ep['params'],
                        "start_ts": ep_start,
                        "end_ts": ep_end,
                        "expected_anomaly_types": [ep['fault_type']],
                        "secondary_types": [],
                        "expected_stages": [ep['scope'].get('stage')],
                        "interrupted": not self.running,
                        "rules_expected_to_catch": True
                    })
                    
                    if not self.state.get("completed_episodes"):
                        self.state["completed_episodes"] = []
                    self.state["completed_episodes"].append(ep_name)
                    self.save_state()
                
                self.state["completed_phases"].append(phase_name)
                self.save_state()

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--scenario', required=True)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--seed', type=int, default=42)
    args = parser.parse_args()
    
    runner = Runner(args.scenario, args.run_id, args.seed)
    
    def handler(signum, frame):
        print("Stopping...")
        runner.running = False
        
    signal.signal(signal.SIGINT, handler)
    signal.signal(signal.SIGTERM, handler)
    
    runner.run()

if __name__ == '__main__':
    main()
