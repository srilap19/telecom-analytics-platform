from kafka import KafkaProducer
from faker import Faker
import random
import json
import time

fake = Faker()

producer = None

while producer is None:
    try:
        producer = KafkaProducer(
            bootstrap_servers='redpanda:29092',
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )

        print("Connected to Redpanda")

    except Exception as e:
        print("Waiting for Redpanda...", e)
        time.sleep(5)

while True:

    event = {

        "cdr_data_partition_key": random.choice(
            ["HYD101","BLR201","CHE301"]
        ),

        "external_id": fake.msisdn()[:10],

        "type_id_usg": random.randint(100,500),

        "jurisdiction": random.randint(1,5),

        "primary_units": random.randint(50,1000),

        "second_units": random.randint(1,500),

        "third_units": random.randint(1,100),

        "rate_usage_id": random.randint(1,10),

        "amount": round(
            random.uniform(1,100),2
        ),

        "implied_decimal": 2
    }

    producer.send(
        'cdr-topic',
        event
    )

    print(event)

    time.sleep(2)