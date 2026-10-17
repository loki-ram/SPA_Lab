import os
import json
import time
import random
import logging

logger = logging.getLogger(__name__)

class FaultInjector:
    _instance = None
    
    def __init__(self):
        self.faults_file = os.path.join(os.getcwd(), ".state", "faults_active.json")
        self.active_faults = {}
        self.last_check = 0
        self._ensure_dir()
        
    def _ensure_dir(self):
        os.makedirs(os.path.dirname(self.faults_file), exist_ok=True)
        if not os.path.exists(self.faults_file):
            with open(self.faults_file, "w") as f:
                json.dump({}, f)

    @classmethod
    def get_instance(cls):
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance
        
    def refresh(self):
        now = time.time()
        if now - self.last_check > 1:
            try:
                with open(self.faults_file, "r") as f:
                    self.active_faults = json.load(f)
            except Exception:
                self.active_faults = {}
            self.last_check = now

    def maybe_inject_fault(self, stage: str, agent: str, task_type: str):
        self.refresh()
        if not self.active_faults:
            return
            
        for fault_id, config in self.active_faults.items():
            prob = config.get("probability", 1.0)
            if random.random() > prob:
                continue
                
            f_stage = config.get("stage")
            f_agent = config.get("agent")
            f_task = config.get("task_type")
            
            if f_stage and f_stage != stage:
                continue
            if f_agent and f_agent != agent:
                continue
            if f_task and f_task != task_type:
                continue
                
            ftype = config.get("type")
            if ftype == "latency":
                time.sleep(config.get("add_ms", 1000) / 1000.0)
            elif ftype == "timeout":
                time.sleep(10)
                raise TimeoutError("Injected timeout fault")
            elif ftype == "llm_error":
                raise Exception("Injected LLM error fault")
            elif ftype == "agent_failure":
                raise Exception("Injected agent failure fault")

    def activate_fault(self, fault_config: dict):
        self.refresh()
        fid = str(time.time())
        self.active_faults[fid] = fault_config
        with open(self.faults_file, "w") as f:
            json.dump(self.active_faults, f)
            
    def deactivate_fault(self, fid: str = None):
        if fid is None:
            self.active_faults = {}
        else:
            self.active_faults.pop(fid, None)
        with open(self.faults_file, "w") as f:
            json.dump(self.active_faults, f)

injector = FaultInjector.get_instance()
