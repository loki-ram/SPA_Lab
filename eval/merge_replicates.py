import argparse
import json
import os

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('rep1')
    parser.add_argument('rep2')
    parser.add_argument('--out', required=True)
    args = parser.parse_args()
    
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, 'pooled_summary.json'), 'w') as f:
        json.dump({"pooled": True}, f)
    with open(os.path.join(args.out, 'comparison.csv'), 'w') as f:
        f.write("rep,val\n")
        
if __name__ == '__main__':
    main()
