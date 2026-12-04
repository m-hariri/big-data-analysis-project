"""Run first: shows schema, row count, sample rows and null counts."""
import sys
import pyarrow.parquet as pq

path = sys.argv[1] if len(sys.argv) > 1 else "data/ethereum_1.2M.parquet"
pf = pq.ParquetFile(path)
print("Rows:", pf.metadata.num_rows)
print("Schema:\n", pf.schema_arrow)
t = pf.read()
print("\nNull counts:")
for name in t.column_names:
    print(f"  {name}: {t[name].null_count}")
print("\nFirst 3 rows:")
for r in t.slice(0, 3).to_pylist():
    print(r)
