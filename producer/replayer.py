import argparse, json, time
from datetime import datetime, timezone
import numpy as np
import pandas as pd
from confluent_kafka import Producer

HASH = r"^0x[0-9a-fA-F]{64}$"
ADDR = r"^0x[0-9a-fA-F]{40}$"

# Column groups for type handling
TS_COLS     = ["block_timestamp", "event_time"]
STR_NUM     = ["value", "gas_price"]             # Wei amounts -> exact integer strings
INT_COLS    = ["nonce", "transaction_index", "gas", "receipt_cumulative_gas_used",
               "receipt_gas_used", "receipt_status", "block_number", "max_fee_per_gas",
               "max_priority_fee_per_gas", "transaction_type", "receipt_effective_gas_price"]
TEXT_COLS   = ["hash", "from_address", "input", "block_hash"]
NULLABLE_TEXT = ["to_address", "receipt_contract_address"]   # placeholder/'' -> null

def clean(df):
    """Returns (clean_df, stats). Policy documented in the report."""
    df = df.copy()
    stats = {"input": len(df)}

    # Contract creation: to_address holds the text "None" -> real null
    valid_to = df["to_address"].fillna("").str.match(ADDR)
    stats["to_address_set_null"] = int((~valid_to).sum())
    df["to_address"] = df["to_address"].where(valid_to, None)

    # receipt_contract_address: '' for normal transactions -> null
    valid_rc = df["receipt_contract_address"].fillna("").str.match(ADDR)
    df["receipt_contract_address"] = df["receipt_contract_address"].where(valid_rc, None)

    bad = (
        ~df["hash"].fillna("").str.match(HASH)
        | ~df["from_address"].fillna("").str.match(ADDR)
        | df["block_timestamp"].isna()
        | (df["block_number"] <= 0)
        | ~np.isfinite(df["value"]) | (df["value"] < 0)
        | (df["gas"] <= 0) | (df["gas_price"] < 0)      # gas_price == 0 is valid
    )
    stats["dropped_invalid"] = int(bad.sum())
    df = df[~bad]

    dup = df.duplicated("hash", keep="first")
    stats["dropped_duplicates"] = int(dup.sum())
    return df[~dup], stats

def nn(x):
    """None for null/NaN/NaT, otherwise the value."""
    return None if pd.isna(x) else x

def build_message(r):
    msg = {}
    for c in TEXT_COLS + NULLABLE_TEXT:
        msg[c] = nn(r[c])
    for c in INT_COLS:
        v = nn(r[c]);  msg[c] = None if v is None else int(v)
    for c in STR_NUM:
        v = nn(r[c]);  msg[c] = None if v is None else str(int(v))   # exact integer, as string
    for c in TS_COLS:
        v = nn(r[c]);  msg[c] = None if v is None else pd.Timestamp(v).isoformat()
    msg["ingestion_time"] = datetime.now(timezone.utc).isoformat()
    return msg

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", default="data/ethereum_1.2M.parquet")
    ap.add_argument("--topic", default="raw-tx-stream")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--rate", type=float, required=True, help="target msgs/sec")
    ap.add_argument("--limit", type=int, required=True, help="number of records")
    args = ap.parse_args()

    df = pd.read_parquet(args.file)                      # all columns
    df, stats = clean(df)
    df = df.sort_values(["block_number", "transaction_index"]).head(args.limit)
    records = df.to_dict("records")
    del df
    print(f"Cleaning: {stats}; replaying {len(records)} records")

    ok = {"n": 0, "err": 0}
    first_err = []
    def on_delivery(err, msg):
        if err:
            ok["err"] += 1
            if not first_err:
                first_err.append(str(err))
        else:
            ok["n"] += 1

    p = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 5})
    start = time.perf_counter()
    for i, r in enumerate(records):
        delay = start + i / args.rate - time.perf_counter()
        if delay > 0:
            time.sleep(delay)
        p.produce(args.topic, key=r["hash"],
                  value=json.dumps(build_message(r)), on_delivery=on_delivery)
        p.poll(0)
    p.flush()
    duration = time.perf_counter() - start

    print(f"Target rate : {args.rate}")
    print(f"Sent        : {ok['n']} (errors: {ok['err']})")
    if first_err:
        print(f"First error : {first_err[0]}")
    print(f"Duration(s) : {duration:.2f}")
    print(f"Actual rate : {ok['n'] / duration:.2f} msg/s")

if __name__ == "__main__":
    main()