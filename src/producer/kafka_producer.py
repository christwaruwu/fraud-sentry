import json
import time
import pandas as pd
from kafka import KafkaProducer
from datetime import datetime
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s'
)
logger = logging.getLogger(__name__)


class FraudTransactionProducer:
    
    def __init__(self, bootstrap_servers='localhost:9093',
                 topic='transactions-raw', rate_per_second=10):
        self.topic = topic
        self.rate  = rate_per_second
        
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=3,
        )
        logger.info(f"Producer connected! Topic: {topic}, Rate: {rate_per_second} txn/s")
    
    def load_dataset(self, filepath):
        df = pd.read_csv(filepath)
        if 'Unnamed: 0' in df.columns:
            df = df.drop(columns=['Unnamed: 0'])
        return df
    
    def row_to_event(self, row):
        return {
            "event_id":       str(row.get('trans_num', '')),
            "timestamp":      datetime.now().isoformat(),
            "cc_num":         str(row.get('cc_num', '')),
            "merchant":       str(row.get('merchant', '')),
            "category":       str(row.get('category', '')),
            "amount":         float(row.get('amt', 0)),
            "first":          str(row.get('first', '')),
            "last":           str(row.get('last', '')),
            "gender":         str(row.get('gender', '')),
            "city":           str(row.get('city', '')),
            "state":          str(row.get('state', '')),
            "zip":            int(row.get('zip', 0)),
            "lat":            float(row.get('lat', 0)),
            "long":           float(row.get('long', 0)),
            "city_pop":       int(row.get('city_pop', 0)),
            "job":            str(row.get('job', '')),
            "dob":            str(row.get('dob', '')),
            "merch_lat":      float(row.get('merch_lat', 0)),
            "merch_long":     float(row.get('merch_long', 0)),
            "is_fraud_label": int(row.get('is_fraud', 0)),
        }
    
    def produce_stream(self, filepath, max_rows=1000):
        df       = self.load_dataset(filepath)
        df       = df.head(max_rows)
        interval = 1.0 / self.rate
        
        logger.info(f"Streaming {len(df)} transaksi...")
        
        for i, (_, row) in enumerate(df.iterrows()):
            event = self.row_to_event(row)
            self.producer.send(
                self.topic,
                value=event,
                key=event['cc_num'].encode('utf-8')
            )
            
            if (i + 1) % 100 == 0:
                logger.info(f"Terkirim: {i+1} transaksi")
            
            time.sleep(interval)
        
        self.producer.flush()
        logger.info(f"Selesai! Total {len(df)} transaksi terkirim")


if __name__ == "__main__":
    producer = FraudTransactionProducer(
        bootstrap_servers='localhost:9093',
        topic='transactions-raw',
        rate_per_second=10
    )
    producer.produce_stream(
        filepath='data/raw/fraudTest.csv',
        max_rows=500
    )