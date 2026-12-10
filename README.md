Real-Time Traffic Data Pipeline (Kafka → HDFS)

A streaming data pipeline that simulates real-time traffic data, publishes it to Apache Kafka, and uses a consumer to batch records and upload them to Hadoop HDFS for storage and later analysis.

PROJECT STRUCTURE
.
├── producer.py        # Kafka producer that generates synthetic traffic data
├── consumer.py        # Kafka consumer that batches records and uploads to HDFS
├── requirements.txt   # Python dependencies
└── README.md          # This file

ARCHITECTURE
Producer (producer.py) --> Kafka topic "traffic" --> Consumer (consumer.py, batch=20) --> HDFS /traffic/

1. Producer generates a random traffic record every 2 seconds and publishes it to the Kafka topic traffic.
2. Kafka buffers the streamed records.
3. Consumer subscribes to traffic, accumulates records in a buffer, and once 20 records are collected it:
   - Writes them to a timestamped local .txt file (traffic_YYYYMMDD_HHMMSS.txt)
   - Uploads the file to HDFS under /traffic/
   - Deletes the local file
   - Clears the buffer
4. HDFS stores the batched files for downstream processing.

DATA SCHEMA
Each traffic record is a JSON object with:
- vehicle_id (int): Random ID between 1000 and 9999
- road (string): Road name (Bole Road, Megenagna, CMC, ...)
- vehicle_type (string): Car, Bus, Truck, or Motorcycle
- speed (int): Speed in km/h (20–120)
- lane (int): Lane number (1–4)
- timestamp (string): Timestamp in YYYY-MM-DD HH:MM:SS format

Example record:
{
  "vehicle_id": 4821,
  "road": "Bole Road",
  "vehicle_type": "Car",
  "speed": 65,
  "lane": 2,
  "timestamp": "2025-01-15 14:32:07"
}

PREREQUISITES
Ensure the following are installed and running:
- Python 3.8+
- Apache Kafka (broker at localhost:9092)
- Apache Hadoop / HDFS (with the hdfs CLI available on PATH)
- The HDFS directory /traffic/ must exist.

Create the HDFS target directory:
hdfs dfs -mkdir -p /traffic

SETUP
1. Clone the repository and enter the project directory:
   git clone <your-repo-url>
   cd <project-directory>

2. Create and activate a virtual environment (recommended):
   python -m venv venv
   source venv/bin/activate        # Linux / macOS
   venv\Scripts\activate           # Windows

3. Install dependencies:
   pip install -r requirements.txt

4. Start Kafka and ZooKeeper (if not already running) so the broker is listening on localhost:9092.

5. Start HDFS and verify the hdfs command works:
   hdfs dfs -ls /

RUNNING THE PIPELINE
Open two terminals (both with the virtual environment activated).

Terminal 1 – Start the consumer:
python consumer.py
Expected output:
Consumer started...

Terminal 2 – Start the producer:
python producer.py
Expected output:
Traffic producer started...
{'vehicle_id': 4821, 'road': 'Bole Road', ...}
{'vehicle_id': 9130, 'road': 'CMC', ...}
...

Verify uploads to HDFS:
Every 20 messages, the consumer uploads a file. Check HDFS:
hdfs dfs -ls /traffic/
You should see files such as:
traffic_20250115_143210.txt
traffic_20250115_143252.txt

To inspect a file:
hdfs dfs -cat /traffic/traffic_20250115_143210.txt

HOW IT WORKS
Producer (producer.py):
- Creates a KafkaProducer connected to localhost:9092 with acks='all' for reliable delivery.
- Serializes each message to JSON.
- Continuously generates a random traffic record every 2 seconds and sends it to the traffic topic.
- Calls producer.flush() to ensure each message is delivered immediately.

Consumer (consumer.py):
- Creates a KafkaConsumer subscribed to traffic with:
  - group_id="traffic_group" – allows resuming from where it left off
  - auto_offset_reset="earliest" – starts from the beginning if no offset exists
  - JSON deserializer – automatically parses each message
- Appends each message to an in-memory buffer (BATCH_SIZE = 20).
- When 20 records are buffered:
  1. Writes them as newline-delimited JSON to a timestamped local file.
  2. Uploads the file to /traffic/ in HDFS using hdfs dfs -put -f.
  3. Deletes the local temp file.
  4. Clears the buffer.

CONFIGURATION
Parameter           | File          | Default          | Description
bootstrap_servers   | both          | localhost:9092   | Kafka broker address
topic               | both          | traffic          | Kafka topic name
group_id            | consumer.py   | traffic_group    | Consumer group ID
BATCH_SIZE          | consumer.py   | 20               | Records per HDFS file
sleep interval      | producer.py   | 2 seconds        | Delay between generated messages
HDFS target path    | consumer.py   | /traffic/        | Destination directory in HDFS

TROUBLESHOOTING
Issue: NoBrokersAvailable
Solution: Ensure Kafka is running on localhost:9092

Issue: hdfs: command not found
Solution: Add Hadoop bin directory to PATH or run the consumer on a node with HDFS client installed

Issue: put: /traffic/ is not a directory
Solution: Run hdfs dfs -mkdir -p /traffic first

Issue: Consumer keeps reprocessing messages
Solution: Delete/reset the consumer group offsets or use a new group_id

Issue: Permission denied on HDFS
Solution: Check HDFS user permissions or run hdfs dfs -chmod on /traffic/

NOTES & LIMITATIONS
- The producer generates synthetic data; replace the random generator with a real data source for production use.
- The consumer writes a local temp file before uploading; ensure the working directory is writable.
- Batching only flushes when BATCH_SIZE is reached. If the stream stops, the last partial batch remains buffered. For production, consider adding a time-based flush.
- acks='all' on the producer improves durability but slightly reduces throughput.
- No schema registry or validation is used; consumers assume well-formed JSON.

POSSIBLE EXTENSIONS
- Add a time-based flush (e.g., every 30 seconds) in addition to the size-based batch.
- Write to Parquet/Avro instead of plain text for efficient querying.
- Use Spark Structured Streaming to process the Kafka stream directly.
- Add monitoring with Prometheus/Grafana for throughput and lag.
- Containerize the pipeline with Docker Compose (Kafka + Hadoop + producer + consumer).

LICENSE
This project is for educational purposes. Feel free to adapt and extend it.

REQUIREMENTS.TXT (content)
kafka-python==2.0.2

Note: json, os, subprocess, and datetime are part of the Python standard library and do not need to be listed. The hdfs command is provided by your Hadoop installation, not a Python package. If you later want to interact with HDFS directly from Python (instead of shelling out), add hdfs==2.7.3 or pyarrow for HDFS/Parquet support.
