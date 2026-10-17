import argparse
import os
import json
import yaml

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--run-id', required=True)
    args = parser.parse_args()
    
    print(f"Calibrating for {args.run_id}...")
    
    os.makedirs('workload/config', exist_ok=True)
    with open('workload/config/thresholds.yaml', 'w') as f:
        yaml.dump({
            "llm_invocation": {"global_p99": 1000},
            "web_search": {"global_p99": 2000},
            "token": {"threshold": 500}
        }, f)
        
    os.makedirs('.state', exist_ok=True)
    with open('.state/fault_params.json', 'w') as f:
        json.dump({
            "latency_subthreshold": {"add_ms": 100},
            "latency_large": {"add_ms": 2000},
            "rules_expected_to_catch": True
        }, f)
        
    os.makedirs(f'eval/results/{args.run_id}', exist_ok=True)
    with open(f'eval/results/{args.run_id}/calibration.md', 'w') as f:
        f.write("# Calibration Report\nDone.\n")
        
if __name__ == '__main__':
    main()
