"""Counts incomplete/invalid records. Run before writing the replayer policy."""
import sys
import numpy as np
import pandas as pd

path = sys.argv[1] if len(sys.argv) > 1 else "data/ethereum_1.2M.parquet"
cols = ["hash", "from_address", "to_address", "value", "gas", "gas_price",
        "block_timestamp", "block_number", "transaction_index",
        "receipt_contract_address", "receipt_status"]
df = pd.read_parquet(path, columns=cols)   # skip the heavy 'input' column

HASH = r"^0x[0-9a-fA-F]{64}$"
ADDR = r"^0x[0-9a-fA-F]{40}$"

to = df["to_address"]
to_is_null   = to.isna()                                    # real null
to_is_empty  = to.fillna("x").str.strip() == ""             # empty string
to_is_none   = to.fillna("x").str.strip().str.lower().isin(["none", "null", "nan"])  # placeholder text
to_valid     = to.fillna("").str.match(ADDR)
to_other_bad = ~to_valid & ~to_is_null & ~to_is_empty & ~to_is_none
contract_created = df["receipt_contract_address"].fillna("") != ""

checks = {
    "value is NaN/inf":               ~np.isfinite(df["value"]),
    "value < 0":                      df["value"] < 0,
    "hash empty/malformed":           ~df["hash"].fillna("").str.match(HASH),
    "from_address empty/malformed":   ~df["from_address"].fillna("").str.match(ADDR),
    "to_address real null":           to_is_null,
    "to_address empty string":        to_is_empty,
    "to_address string 'None'/'null'": to_is_none,
    "to_address other malformed":     to_other_bad,
    "gas <= 0":                       df["gas"] <= 0,
    "gas_price < 0":                  df["gas_price"] < 0,
    "gas_price == 0 (valid, kept)":   df["gas_price"] == 0,
    "block_timestamp NaT":            df["block_timestamp"].isna(),
    "block_number <= 0":              df["block_number"] <= 0,
    "duplicate hash":                 df.duplicated("hash", keep="first"),
}
print(f"Total rows: {len(df)}")
for name, mask in checks.items():
    print(f"  {name:34s}: {int(mask.sum())}")

print("\nInvalid/placeholder to_address vs contract creation:")
print(pd.crosstab(~to_valid, contract_created,
                  rownames=["to_address not a valid address"],
                  colnames=["contract created"]))

print("\nDistinct non-address to_address values:")
print(to[~to_valid].value_counts(dropna=False).head())

print("\nSorted by (block_number, transaction_index)?",
      df[["block_number", "transaction_index"]].apply(tuple, axis=1).is_monotonic_increasing)
print("block_timestamp range:", df["block_timestamp"].min(), "->", df["block_timestamp"].max())
print("value > 2**53 (float64 precision limit):", int((df["value"] > 2**53).sum()))