from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
import pickle
import numpy as np
import math
import os

#Load ML artifacts
BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

with open(f'{BASE_DIR}/data/models/xgb_fraud_model.pkl', 'rb') as f:
    ML_MODEL = pickle.load(f)
with open(f'{BASE_DIR}/data/models/feature_cols.pkl', 'rb') as f:
    FEATURE_COLS = pickle.load(f)
with open(f'{BASE_DIR}/data/models/optimal_threshold.pkl', 'rb') as f:
    THRESHOLD = pickle.load(f)
with open(f'{BASE_DIR}/data/models/label_encoders.pkl', 'rb') as f:
    LABEL_ENCODERS = pickle.load(f)

print(f"Model loaded! Threshold: {THRESHOLD}")
print(f"Features: {len(FEATURE_COLS)}")

#Inisialisasi Spark
spark = SparkSession.builder \
    .appName("FraudSentry") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("Spark session started!")

#Schema JSON dari Kafka
TXN_SCHEMA = StructType([
    StructField("event_id",       StringType(),  True),
    StructField("timestamp",      StringType(),  True),
    StructField("cc_num",         StringType(),  True),
    StructField("merchant",       StringType(),  True),
    StructField("category",       StringType(),  True),
    StructField("amount",         DoubleType(),  True),
    StructField("first",          StringType(),  True),
    StructField("last",           StringType(),  True),
    StructField("gender",         StringType(),  True),
    StructField("city",           StringType(),  True),
    StructField("state",          StringType(),  True),
    StructField("zip",            IntegerType(), True),
    StructField("lat",            DoubleType(),  True),
    StructField("long",           DoubleType(),  True),
    StructField("city_pop",       IntegerType(), True),
    StructField("job",            StringType(),  True),
    StructField("dob",            StringType(),  True),
    StructField("merch_lat",      DoubleType(),  True),
    StructField("merch_long",     DoubleType(),  True),
    StructField("is_fraud_label", IntegerType(), True),
])

#Baca dari Kafka
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9093") \
    .option("subscribe", "transactions-raw") \
    .option("startingOffsets", "latest") \
    .load()

#Parse JSON
parsed_stream = raw_stream \
    .select(F.from_json(
        F.col("value").cast("string"), TXN_SCHEMA
    ).alias("txn")) \
    .select("txn.*")

#Feature Engineering
featured = parsed_stream \
    .withColumn("trans_dt",
        F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")) \
    .withColumn("hour",       F.hour("trans_dt")) \
    .withColumn("day_of_week",F.dayofweek("trans_dt")) \
    .withColumn("month",      F.month("trans_dt")) \
    .withColumn("is_weekend", (F.col("day_of_week") >= 5).cast("int")) \
    .withColumn("is_night",
        ((F.col("hour") >= 22) | (F.col("hour") <= 4)).cast("int")) \
    .withColumn("log_amt",    F.log1p(F.col("amount"))) \
    .withColumn("log_city_pop", F.log1p(F.col("city_pop"))) \
    .withColumn("is_rural",   (F.col("city_pop") < 10000).cast("int")) \
    .withColumn("gender_enc", (F.col("gender") == "M").cast("int"))

#Prediksi ML via foreachBatch
def predict_batch(batch_df, batch_id):
    if batch_df.count() == 0:
        return
    
    import psycopg2
    from psycopg2.extras import execute_batch
    
    pdf = batch_df.toPandas()
    results = []
    
    cat_mapping   = {l: i for i, l in enumerate(LABEL_ENCODERS['category'].classes_)}
    state_mapping = {l: i for i, l in enumerate(LABEL_ENCODERS['state'].classes_)}
    
    for _, row in pdf.iterrows():
        try:
            def haversine(lat1, lon1, lat2, lon2):
                R = 6371.0
                p1, p2 = math.radians(lat1), math.radians(lat2)
                dp = math.radians(lat2-lat1)
                dl = math.radians(lon2-lon1)
                a = math.sin(dp/2)**2 + math.cos(p1)*math.cos(p2)*math.sin(dl/2)**2
                return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1-a))
            
            distance = haversine(
                row.get('lat', 0), row.get('long', 0),
                row.get('merch_lat', 0), row.get('merch_long', 0)
            )
            
            feat = {
                'amt':               float(row.get('amount', 0)),
                'log_amt':           float(row.get('log_amt', 0)),
                'city_pop':          float(row.get('city_pop', 0)),
                'log_city_pop':      float(row.get('log_city_pop', 0)),
                'hour':              float(row.get('hour', 0)),
                'day_of_week':       float(row.get('day_of_week', 0)),
                'month':             float(row.get('month', 0)),
                'is_weekend':        float(row.get('is_weekend', 0)),
                'is_night':          float(row.get('is_night', 0)),
                'distance_km':       distance,
                'is_far_merchant':   1.0 if distance > 100 else 0.0,
                'lat':               float(row.get('lat', 0)),
                'long':              float(row.get('long', 0)),
                'merch_lat':         float(row.get('merch_lat', 0)),
                'merch_long':        float(row.get('merch_long', 0)),
                'amt_vs_cat_avg':    1.0,
                'category_fraud_rate': 0.005,
                'age':               35.0,
                'gender_enc':        float(row.get('gender_enc', 0)),
                'is_rural':          float(row.get('is_rural', 0)),
                'category_enc':      float(cat_mapping.get(str(row.get('category', '')), -1)),
                'state_enc':         float(state_mapping.get(str(row.get('state', '')), -1)),
            }
            
            X           = np.array([[feat.get(f, 0) for f in FEATURE_COLS]])
            fraud_score = float(ML_MODEL.predict_proba(X)[0][1])
            is_fraud    = 1 if fraud_score >= THRESHOLD else 0
            
            if fraud_score >= 0.9:
                decision = "BLOCK"
            elif fraud_score >= THRESHOLD:
                decision = "FLAG_REVIEW"
            elif fraud_score >= 0.3:
                decision = "MONITOR"
            else:
                decision = "ALLOW"
            
            results.append({
                'event_id':    str(row.get('event_id', '')),
                'cc_num':      str(row.get('cc_num', '')),
                'amount':      float(row.get('amount', 0)),
                'category':    str(row.get('category', '')),
                'fraud_score': round(fraud_score, 4),
                'is_fraud':    is_fraud,
                'decision':    decision,
                'actual_label':int(row.get('is_fraud_label', 0)),
            })
            
        except Exception as e:
            print(f"Error: {e}")
            continue
    
    if not results:
        return
    
    #Tampilkan di terminal
    fraud_count = sum(1 for r in results if r['is_fraud'] == 1)
    print(f"\n{'='*60}")
    print(f"Batch {batch_id}: {len(results)} transaksi | Fraud: {fraud_count}")
    print(f"{'='*60}")
    for r in results:
        if r['decision'] != 'ALLOW':
            print(f"⚠️  [{r['decision']}] {r['event_id'][:8]}... "
                  f"${r['amount']:.2f} Score:{r['fraud_score']:.3f}")
    
    #Simpan ke PostgreSQL
    try:
        conn = psycopg2.connect(
            host='localhost', port=5433,
            dbname='fraud_db', user='fraud_user', password='fraud_pass'
        )
        cur = conn.cursor()
        
        INSERT_SQL = """
            INSERT INTO transaction_scores
                (event_id, cc_num, amount, category,
                 fraud_score, is_fraud, decision, actual_label)
            VALUES
                (%(event_id)s, %(cc_num)s, %(amount)s, %(category)s,
                 %(fraud_score)s, %(is_fraud)s, %(decision)s, %(actual_label)s)
            ON CONFLICT (event_id) DO NOTHING
        """
        execute_batch(cur, INSERT_SQL, results, page_size=100)
        
        #Simpan fraud alerts
        fraud_results = [r for r in results if r['is_fraud'] == 1]
        if fraud_results:
            ALERT_SQL = """
                INSERT INTO fraud_alerts
                    (event_id, cc_num, amount, fraud_score, decision)
                VALUES
                    (%(event_id)s, %(cc_num)s, %(amount)s,
                     %(fraud_score)s, %(decision)s)
            """
            execute_batch(cur, ALERT_SQL, fraud_results, page_size=100)
        
        conn.commit()
        cur.close()
        conn.close()
        print(f"✅ {len(results)} records tersimpan ke PostgreSQL")
        
    except Exception as e:
        print(f"❌ PostgreSQL error: {e}")

#Start Streaming
query = featured.writeStream \
    .foreachBatch(predict_batch) \
    .option("checkpointLocation", "/tmp/fraud_checkpoint") \
    .trigger(processingTime="5 seconds") \
    .start()

print("\nSpark Streaming berjalan! Menunggu transaksi...")
print("Tekan Ctrl+C untuk berhenti\n")

query.awaitTermination()