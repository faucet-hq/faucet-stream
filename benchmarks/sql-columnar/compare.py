"""Compare two Parquet files value for value (schema, nullability, order, values)."""
import sys

import pyarrow.parquet as pq


def compare(a_path, b_path):
    a, b = pq.read_table(a_path), pq.read_table(b_path)
    if a.schema.names != b.schema.names:
        return False, f"column names/order differ: {a.schema.names} vs {b.schema.names}"
    if [str(t) for t in a.schema.types] != [str(t) for t in b.schema.types]:
        return False, f"column types differ: {a.schema.types} vs {b.schema.types}"
    if [f.nullable for f in a.schema] != [f.nullable for f in b.schema]:
        return False, "nullability differs"
    if a.num_rows != b.num_rows:
        return False, f"row counts differ: {a.num_rows} vs {b.num_rows}"
    for name in a.schema.names:
        if not a.column(name).equals(b.column(name)):
            return False, f"values differ in column {name}"
    return True, f"{a.num_rows} identical rows, {len(a.schema.names)} columns, same types and nullability"


if __name__ == "__main__":
    ok, message = compare(sys.argv[1], sys.argv[2])
    print(message)
    sys.exit(0 if ok else 1)
