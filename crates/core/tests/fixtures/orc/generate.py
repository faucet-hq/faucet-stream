# Regenerates people.orc with the reference (Apache ORC C++) writer bundled in pyarrow.
import datetime, decimal
import pyarrow as pa
import pyarrow.orc as orc

table = pa.table({
    "id": pa.array([1, 2, 3], pa.int64()),
    "name": pa.array(["ada", "linus", "grace"]),
    "score": pa.array([1.5, None, 3.25], pa.float64()),
    "day": pa.array([datetime.date(2024, 2, 29), datetime.date(1970, 1, 1), None], pa.date32()),
    "amount": pa.array([decimal.Decimal("12.30"), decimal.Decimal("-0.05"), None], pa.decimal128(10, 2)),
    "tags": pa.array([["a", "b"], [], None], pa.list_(pa.string())),
})
orc.write_table(table, "people.orc", compression="zstd")

# zones.orc: two stripes, uncompressed, so a test can patch the writer time zone
# ("GMT", once per stripe footer) in place.
n = 2048
zones = pa.table({
    "id": pa.array(range(n), pa.int64()),
    "at": pa.array([datetime.datetime(2024, 2, 29, 12, 0, 0)] * n, pa.timestamp("ns")),
})
orc.write_table(zones, "zones.orc", compression="uncompressed", stripe_size=1, batch_size=1024)

# extremes.orc: two stripes, uncompressed (the tests patch the writer zone as
# for zones.orc). Row 1500 holds a wall time just past the nanosecond range
# (`hi`, `nested`, `listed`, `mapped`) or just before it (`lo`); every seventh
# row is null.
row = 1500
ok = datetime.datetime(2024, 2, 29, 12, 0, 0)
past_max = datetime.datetime(2262, 4, 12, 3, 0, 0)
before_min = datetime.datetime(1677, 9, 20, 22, 0, 0)


def col(limit, typ):
    return pa.array([None if i % 7 == 3 else (limit if i == row else ok) for i in range(n)], typ)


us = pa.timestamp("us")
plain = col(ok, pa.timestamp("ns"))
hi = col(past_max, us)
lo = col(before_min, us)
nested = pa.StructArray.from_arrays([hi], names=["at"])
listed = pa.array([None if i % 7 == 3 else [past_max if i == row else ok, None] for i in range(n)], pa.list_(us))
mapped = pa.array([None if i % 7 == 3 else [("k", past_max if i == row else ok)] for i in range(n)], pa.map_(pa.string(), us))
table = pa.table({
    "id": pa.array(range(n), pa.int64()),
    "plain": plain,
    "hi": hi,
    "lo": lo,
    "nested": nested,
    "listed": listed,
    "mapped": mapped,
})
orc.write_table(table, "extremes.orc", compression="uncompressed", stripe_size=1, batch_size=1024)
