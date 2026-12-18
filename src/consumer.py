import json
import duckdb
from kafka import KafkaConsumer


con = duckdb.connect('warehouse.duckdb')
con.execute("""
    CREATE TABLE IF NOT EXISTS trades (
        symbol VARCHAR,
        action VARCHAR,
        price DOUBLE,
        volume INTEGER,
        timestamp BIGINT
    )
""")


consumer = KafkaConsumer(
    'market-orders',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

batch = []
print("waiting for market orders...")

for message in consumer:
    batch.append(message.value)
    
    if len(batch) >= 10:
        con.executemany("""
            INSERT INTO trades VALUES (?, ?, ?, ?, ?)
        """, [(x['symbol'], x['action'], x['price'], x['volume'], x['timestamp']) for x in batch])
        
        con.commit()
        print(f"done batch of {len(batch)} trades written to DuckDB")
        batch = [] 