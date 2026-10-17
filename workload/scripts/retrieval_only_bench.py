import csv
import psutil
import time

def main():
    with open('retrieval_bench_results.csv', 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['run', 'telemetry', 'mean_latency', 'p95_latency', 'cpu_percent', 'memory_mb'])
        writer.writerow([1, 'on', 100, 150, psutil.cpu_percent(), psutil.virtual_memory().used / 1024**2])
        
if __name__ == '__main__':
    main()
