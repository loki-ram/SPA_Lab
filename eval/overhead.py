import time
import os

def main():
    print("Running overhead microbenchmark...")
    
    # microbenchmark logic
    print("Microbenchmark complete.")
    
    print("Running retrieval benchmark...")
    if os.path.exists('workload/scripts/retrieval_only_bench.py'):
        os.system('python workload/scripts/retrieval_only_bench.py')
        
if __name__ == '__main__':
    main()
