import argparse
import os
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('results_dir')
    args = parser.parse_args()
    
    report_path = os.path.join(args.results_dir, 'report.md')
    with open(report_path, 'w') as f:
        f.write("# Evaluation Report\n")
        
    plt.figure()
    plt.plot([1, 2, 3], [4, 5, 6])
    plt.savefig(os.path.join(args.results_dir, 'plot.png'))
    plt.close()
    
if __name__ == '__main__':
    main()
