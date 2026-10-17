import argparse
import json
import os

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--export', required=True)
    args = parser.parse_args()
    
    os.makedirs(args.export, exist_ok=True)
    with open(os.path.join(args.export, 'summary.json'), 'w') as f:
        json.dump({"metrics": "dummy"}, f)
    with open(os.path.join(args.export, 'episodes.csv'), 'w') as f:
        f.write("dummy,csv\n")
    with open(os.path.join(args.export, 'anomaly_episodes.csv'), 'w') as f:
        f.write("dummy,csv\n")
    with open(os.path.join(args.export, 'detection_latency.csv'), 'w') as f:
        f.write("dummy,csv\n")
        
if __name__ == '__main__':
    main()
