"""가상 주식 시세를 0.001초 간격으로 Kafka market-ticks 토픽에 보낸다."""

import json
import os
import random
import time
from datetime import datetime

from kafka import KafkaProducer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
TOPIC = "market-ticks"
SYMBOLS = ["AAPL", "TSLA", "MSFT", "NVDA", "SAMSUNG"]

producer = KafkaProducer(
    bootstrap_servers=[BOOTSTRAP],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"시세 전송 시작: {BOOTSTRAP} / {TOPIC} (종료: Ctrl+C)")

sent = 0
try:
    while True:
        tick = {
            "symbol": random.choice(SYMBOLS),
            "price": round(random.uniform(100.0, 500.0), 2),
            "volume": random.randint(1, 100),
            "timestamp": datetime.now().isoformat(),
        }
        producer.send(TOPIC, value=tick)
        sent += 1
        if sent % 1000 == 0:
            print(f"{sent}건 전송, 마지막 시세: {tick}")
        time.sleep(0.001)
except KeyboardInterrupt:
    print(f"\n전송 중단. 총 {sent}건")
finally:
    producer.flush()
    producer.close()
