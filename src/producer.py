import json
import random
import time
from kafka import KafkaProducer


producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

symbols = ['AAPL', 'MSFT', 'NVDA', 'TSLA']
actions = ['BUY', 'SELL']

print("starting sending market orders...")

while True:
    order = {
        'symbol': random.choice(symbols),
        'action': random.choice(actions),
        'price': round(random.uniform(100.0, 600.0), 2),
        'volume': random.randint(1, 50),
        'timestamp': int(time.time() * 1000)
    }
    
    producer.send('market-orders', order)
    print(f"sent done {order}")

    
    time.sleep(0.5)