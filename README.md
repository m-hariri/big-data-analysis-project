# Phase 1: Ethereum Transaction Replay to Kafka

A pipeline that reads historical Ethereum transactions from a Parquet file, converts each record to a JSON message, and publishes it to a Kafka topic (`raw-tx-stream`) at a configurable rate.

## Project structure

```text
project/
├── README.md
├── docker-compose.yml
├── requirements.txt
├── reset_topic.sh              # deletes and recreates the topic
├── data/                       # NOT in the repo: put ethereum_1.2M.parquet here
├── producer/
│   ├── replayer.py             # Parquet -> JSON -> Kafka at a target rate
│   ├── verify.py               # compares consumed messages with the source file
│   ├── check_quality.py        # data-quality report
│   └── inspect_parquet.py      # schema / null counts
├── report/
└── outputs/                    # run logs and evidence
```

## Prerequisites

| Tool | Version used |
|---|---|
| Python | [fill in: `python --version`] (3.10+ required) |
| Docker | [fill in: `docker --version`] |
| Docker Compose | [fill in: `docker compose version`] |
| Git | [fill in: `git --version`] |
| Kafka image | `apache/kafka:3.7.0` (KRaft, single broker) |

Python libraries are pinned in `requirements.txt` (`pandas`, `pyarrow`, `confluent-kafka`, `numpy`).

## Setup

```bash
pip install -r requirements.txt
mkdir -p data outputs
# copy the shared dataset to data/ethereum_1.2M.parquet
```

The dataset is large and is not committed to the repository (see `.gitignore`).

## 1. Start Kafka

```bash
docker compose up -d
sleep 10
```

## 2. Create the topic

One partition, replication factor 1:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create \
  --topic raw-tx-stream --partitions 1 --replication-factor 1 \
  --bootstrap-server localhost:9092

docker exec kafka /opt/kafka/bin/kafka-topics.sh --describe \
  --topic raw-tx-stream --bootstrap-server localhost:9092
```

To delete and recreate the topic between runs (so the end offset equals the number of messages sent):

```bash
chmod +x reset_topic.sh
./reset_topic.sh
```

## 3. Run the replayer

```bash
python producer/replayer.py --rate 100 --limit 10000
```

| Argument | Meaning | Default |
|---|---|---|
| `--rate` | target send rate (messages/second) | required |
| `--limit` | number of records to send | required |
| `--file` | path to the Parquet file | `data/ethereum_1.2M.parquet` |
| `--topic` | Kafka topic | `raw-tx-stream` |
| `--bootstrap` | Kafka bootstrap server | `localhost:9092` |

After each run the script prints: messages sent, errors, duration, and the actual rate (`sent / duration`).

Experiments used in the report:

```bash
./reset_topic.sh
python producer/replayer.py --rate 100 --limit 100000 | tee outputs/run_100.txt
./reset_topic.sh
python producer/replayer.py --rate 500 --limit 100000 | tee outputs/run_500.txt
```

## 4. View the messages

Console consumer:

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --topic raw-tx-stream --from-beginning --max-messages 3 \
  --bootstrap-server localhost:9092
```

Check the message count (last number = number of messages in the topic):

```bash
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic raw-tx-stream
```

Automated verification against the source file (prints sample records and `RESULT: PASS/FAIL`):

```bash
python producer/verify.py --n 1000 --show 3
```

## Message format

Every message contains all 21 source columns plus `ingestion_time`:

- `block_timestamp` and `event_time`: historical time from the dataset (ISO 8601), preserved unchanged.
- `ingestion_time`: UTC time at which the replayer sent the message (event time vs. arrival time are kept separate).
- `value` and `gas_price`: sent as **integer strings** to avoid JSON number precision problems.
- `to_address` and `receipt_contract_address`: `null` when there is no recipient / no created contract.

## Data-handling policy

- The dataset has no real nulls, NaN values, negative values, or duplicate hashes.
- 698 contract-creation transactions store the literal text `"None"` in `to_address`. They are valid transactions, so they are **kept** and `to_address` is sent as `null`.
- 3,574 transactions have `gas_price = 0`. They are valid and kept.
- `value` is a `double` in the source file, so precision beyond 2^53 is already lost in the dataset (474,533 rows). The replayer sends the exact integer the double represents, as a string.
- Records are dropped (and counted in the log) if they have a malformed hash or sender address, a missing timestamp, `block_number <= 0`, a negative or NaN `value`, `gas <= 0`, a negative `gas_price`, or a duplicate hash. In this dataset 0 records were dropped.
- Replay order: sorted by (`block_number`, `transaction_index`); the first `--limit` records are sent.

## Stop

```bash
docker compose down        # add -v to remove data volumes
```