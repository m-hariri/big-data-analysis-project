"""Reads messages from Kafka and compares them with the source parquet file."""
import argparse, json, uuid
import pandas as pd
from confluent_kafka import Consumer

ap = argparse.ArgumentParser()
ap.add_argument("--file", default="data/ethereum_1.2M.parquet")
ap.add_argument("--topic", default="raw-tx-stream")
ap.add_argument("--n", type=int, default=200)
ap.add_argument("--show", type=int, default=3, help="sample records to print")
args = ap.parse_args()

FIELDS = ["hash", "nonce", "transaction_index", "from_address", "to_address", "value",
          "gas", "gas_price", "input", "receipt_cumulative_gas_used", "receipt_gas_used",
          "receipt_contract_address", "receipt_status", "block_timestamp", "block_number",
          "block_hash", "max_fee_per_gas", "max_priority_fee_per_gas", "transaction_type",
          "receipt_effective_gas_price", "event_time", "ingestion_time"]

# every column except the heavy 'input'
src_cols = [c for c in FIELDS if c not in ("input", "ingestion_time")]
src = pd.read_parquet(args.file, columns=src_cols).set_index("hash")

c = Consumer({"bootstrap.servers": "localhost:9092", "group.id": str(uuid.uuid4()),
              "auto.offset.reset": "earliest"})
c.subscribe([args.topic])

msgs, idle = [], 0
while len(msgs) < args.n and idle < 10:
    m = c.poll(1.0)
    if m is None:
        idle += 1
        continue
    if m.error():
        continue
    idle = 0
    msgs.append(json.loads(m.value()))
c.close()

def short(d):
    """Copy of the message with the long 'input' field truncated for display."""
    d = dict(d)
    if d.get("input") and len(d["input"]) > 80:
        d["input"] = d["input"][:80] + f"...({len(d['input'])} chars)"
    return d

bad = {"missing_field": 0, "ts_mismatch": 0, "event_time_mismatch": 0, "block_mismatch": 0,
       "value_mismatch": 0, "gas_mismatch": 0, "gas_price_mismatch": 0, "to_mismatch": 0,
       "ingestion_not_after_event": 0}
null_to, null_examples = 0, []

for d in msgs:
    if any(f not in d for f in FIELDS):
        bad["missing_field"] += 1
        continue
    r = src.loc[d["hash"]]
    if d["block_timestamp"] != pd.Timestamp(r["block_timestamp"]).isoformat(): bad["ts_mismatch"] += 1
    if d["event_time"] != pd.Timestamp(r["event_time"]).isoformat(): bad["event_time_mismatch"] += 1
    if d["block_number"] != int(r["block_number"]): bad["block_mismatch"] += 1
    if d["value"] != str(int(r["value"])): bad["value_mismatch"] += 1
    if d["gas"] != int(r["gas"]): bad["gas_mismatch"] += 1
    if d["gas_price"] != str(int(r["gas_price"])): bad["gas_price_mismatch"] += 1
    expected_to = r["to_address"] if str(r["to_address"]).startswith("0x") else None
    if d["to_address"] != expected_to: bad["to_mismatch"] += 1
    if d["to_address"] is None:
        null_to += 1
        if len(null_examples) < 2:
            null_examples.append((d, r))
    if pd.Timestamp(d["ingestion_time"]).tz_localize(None) <= pd.Timestamp(d["block_timestamp"]):
        bad["ingestion_not_after_event"] += 1

# ---- sample records: Kafka message vs source row -------------------------
print("=" * 70)
print(f"SAMPLE RECORDS (first {args.show}): Kafka message vs parquet source")
print("=" * 70)
for d in msgs[:args.show]:
    r = src.loc[d["hash"]]
    print("\n--- Kafka message ---")
    print(json.dumps(short(d), indent=2))
    print("--- Source row (parquet) ---")
    print(f"  block_timestamp : {r['block_timestamp']}")
    print(f"  event_time      : {r['event_time']}")
    print(f"  value (double)  : {r['value']!r}")
    print(f"  gas_price       : {r['gas_price']}")
    print(f"  to_address      : {r['to_address']!r}")
    print(f"  => event time {d['block_timestamp']}  vs  ingestion {d['ingestion_time']}")

if null_examples:
    print("\n" + "=" * 70)
    print("CONTRACT-CREATION EXAMPLES (to_address null in message)")
    print("=" * 70)
    for d, r in null_examples:
        print("\n--- Kafka message ---")
        print(json.dumps(short(d), indent=2))
        print(f"--- Source to_address was: {r['to_address']!r}")

# ---- summary -------------------------------------------------------------
print("\n" + "=" * 70)
print("SUMMARY")
print("=" * 70)
print(f"Messages read                : {len(msgs)}")
print(f"Messages with null to_address: {null_to}")
for k, v in bad.items():
    print(f"{k:28s}: {v}")
print("RESULT:", "PASS" if not any(bad.values()) else "FAIL")