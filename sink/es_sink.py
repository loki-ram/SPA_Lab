import os
import sys
import json
import time
import signal
import logging
from datetime import datetime
from glob import glob
from confluent_kafka import Consumer, KafkaError
from elasticsearch import Elasticsearch, helpers

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger('es_sink')

KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
ES_HOST = os.environ.get('ES_HOST', 'http://localhost:9200')
TOPICS = ['llm-telemetry', 'llm-metrics', 'llm-anomalies', 'llm-traces']
BATCH_SIZE = 500
BATCH_TIMEOUT = 1.0

running = True

def signal_handler(sig, frame):
    global running
    logger.info("Gracefully shutting down...")
    running = False

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

def apply_templates(es):
    template_dir = os.path.join('infra', 'config', 'elasticsearch', 'templates')
    if not os.path.exists(template_dir):
        logger.warning(f"Template directory not found: {template_dir}")
        return
    for tpl_file in glob(os.path.join(template_dir, '*.json')):
        with open(tpl_file, 'r') as f:
            template = json.load(f)
            name = os.path.basename(tpl_file).replace('.json', '')
            try:
                es.indices.put_index_template(name=name, body=template)
                logger.info(f"Applied index template: {name}")
            except Exception as e:
                logger.error(f"Failed to apply template {name}: {e}")

def get_doc_info(topic, msg_value):
    try:
        doc = json.loads(msg_value)
    except Exception as e:
        logger.error(f"Failed to parse JSON: {e} - {msg_value}")
        return None, None, None

    doc_id = None
    ts_field = None
    
    if topic == 'llm-telemetry':
        doc_id = doc.get('event_id')
        ts_field = doc.get('timestamp')
    elif topic == 'llm-metrics':
        if 'contextKey' in doc and 'windowStart' in doc:
            doc_id = f"{doc['contextKey']}|{doc['windowStart']}"
        ts_field = doc.get('window_start')
    elif topic == 'llm-anomalies':
        doc_id = doc.get('anomaly_id')
        ts_field = doc.get('timestamp')
    elif topic == 'llm-traces':
        doc_id = doc.get('trace_id')
        ts_field = doc.get('end_timestamp')

    if ts_field:
        doc['@timestamp'] = ts_field
        try:
            if isinstance(ts_field, (int, float)):
                if ts_field > 1e11: 
                    dt = datetime.fromtimestamp(ts_field / 1000.0)
                else:
                    dt = datetime.fromtimestamp(ts_field)
            else:
                dt = datetime.fromisoformat(ts_field.replace('Z', '+00:00'))
            index = f"{topic}-{dt.strftime('%Y.%m.%d')}"
        except Exception:
            index = f"{topic}-{datetime.utcnow().strftime('%Y.%m.%d')}"
    else:
        doc['@timestamp'] = int(time.time() * 1000)
        index = f"{topic}-{datetime.utcnow().strftime('%Y.%m.%d')}"

    return index, doc_id, doc

def bulk_index_with_retry(es, actions):
    retries = [1, 2, 4]
    for attempt, delay in enumerate(retries + [0]):
        try:
            helpers.bulk(es, actions, raise_on_error=False, raise_on_exception=False)
            return True
        except Exception as e:
            if attempt < len(retries):
                logger.warning(f"Bulk index failed: {e}. Retrying in {delay}s...")
                time.sleep(delay)
            else:
                logger.error(f"Bulk index failed after {len(retries)} retries: {e}")
                return False

def main():
    es = Elasticsearch(hosts=[ES_HOST])
    
    while True:
        try:
            if es.ping():
                break
        except:
            pass
        logger.info("Waiting for Elasticsearch...")
        time.sleep(5)
        
    apply_templates(es)

    conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'es-sink',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    }

    consumer = Consumer(conf)
    consumer.subscribe(TOPICS)

    batch = []
    last_flush = time.time()
    
    logger.info("Started consuming...")

    try:
        while running:
            msg = consumer.poll(timeout=0.1)
            
            if msg is not None:
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                        continue
                
                topic = msg.topic()
                val = msg.value()
                
                index, doc_id, doc = get_doc_info(topic, val)
                if doc is not None:
                    action = {
                        '_index': index,
                        '_source': doc
                    }
                    if doc_id:
                        action['_id'] = doc_id
                        
                    if topic == 'llm-metrics':
                        action['_op_type'] = 'index'
                        
                    batch.append(action)

            now = time.time()
            if len(batch) >= BATCH_SIZE or (len(batch) > 0 and now - last_flush >= BATCH_TIMEOUT):
                success = bulk_index_with_retry(es, batch)
                if success:
                    consumer.commit(asynchronous=False)
                batch.clear()
                last_flush = now
                
    finally:
        consumer.close()
        logger.info("Consumer closed.")

if __name__ == '__main__':
    main()
