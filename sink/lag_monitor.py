import os
import time
import logging
from datetime import datetime
from confluent_kafka import Consumer, TopicPartition, KafkaException
from confluent_kafka.admin import AdminClient
from elasticsearch import Elasticsearch

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger('lag_monitor')

KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
ES_HOST = os.environ.get('ES_HOST', 'http://localhost:9200')
GROUP_ID = 'llm-observability-streams'
TOPIC = 'llm-telemetry'

def main():
    es = Elasticsearch(hosts=[ES_HOST])
    admin = AdminClient({'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS})
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'lag-monitor-internal',
        'enable.auto.commit': False
    })
    
    last_end_offsets = {}
    last_committed_offsets = {}
    last_time = time.time()
    
    logger.info("Starting lag monitor...")
    
    while True:
        try:
            time.sleep(10)
            now = time.time()
            delta_time = now - last_time
            
            metadata = admin.list_topics(topic=TOPIC, timeout=10)
            if TOPIC not in metadata.topics:
                continue
                
            partitions = metadata.topics[TOPIC].partitions.keys()
            
            tps = [TopicPartition(TOPIC, p) for p in partitions]
            
            committed = consumer.committed(tps, timeout=10)
            
            end_offsets = {}
            for tp in tps:
                low, high = consumer.get_watermark_offsets(tp, timeout=10)
                end_offsets[tp.partition] = high
                
            total_lag = 0
            current_committed_offsets = {}
            
            for tp in committed:
                p = tp.partition
                c_offset = tp.offset if tp.offset > 0 else 0
                e_offset = end_offsets[p]
                lag = e_offset - c_offset if e_offset > c_offset else 0
                total_lag += lag
                current_committed_offsets[p] = c_offset
                
            delta_end = 0
            delta_committed = 0
            
            if last_end_offsets:
                for p in partitions:
                    delta_end += max(0, end_offsets[p] - last_end_offsets.get(p, 0))
                    delta_committed += max(0, current_committed_offsets[p] - last_committed_offsets.get(p, 0))
                    
            produced_per_sec = delta_end / delta_time if delta_time > 0 else 0
            processed_per_sec = delta_committed / delta_time if delta_time > 0 else 0
            
            last_end_offsets = end_offsets
            last_committed_offsets = current_committed_offsets
            last_time = now
            
            doc = {
                "@timestamp": int(now * 1000),
                "group": GROUP_ID,
                "topic": TOPIC,
                "total_lag": total_lag,
                "produced_per_sec": produced_per_sec,
                "processed_per_sec": processed_per_sec
            }
            
            index = f"llm-pipeline-{datetime.utcnow().strftime('%Y.%m.%d')}"
            es.index(index=index, document=doc)
            logger.info(f"Lag: {total_lag}, Produced/s: {produced_per_sec:.2f}, Processed/s: {processed_per_sec:.2f}")
            
        except Exception as e:
            logger.error(f"Error in lag monitor: {e}")

if __name__ == '__main__':
    main()
