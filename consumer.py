from kafka import KafkaConsumer
import json
import os
import subprocess
from datetime import datetime

consumer = KafkaConsumer(
    "traffic",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    group_id="traffic_group",
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

BATCH_SIZE = 20
buffer = []

print("Consumer started...")

for message in consumer:

    buffer.append(message.value)

    print(message.value)

    if len(buffer) >= BATCH_SIZE:

        filename = "traffic_" + datetime.now().strftime("%Y%m%d_%H%M%S") + ".txt"

        with open(filename,"w") as f:

            for record in buffer:
                f.write(json.dumps(record))
                f.write("\n")

        subprocess.run([
            "hdfs",
            "dfs",
            "-put",
            "-f",
            filename,
            "/traffic/"
        ])

        os.remove(filename)

        print("Uploaded:", filename)

        buffer.clear()
