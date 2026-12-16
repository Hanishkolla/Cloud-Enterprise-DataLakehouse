# Benchmarks (Milestone 4)

Measured with `scripts/measure.py` (wall time + peak RSS of the child process). Nothing here is estimated.

**Hardware:** 1 vCPU Intel Xeon @ 2.1 GHz, ~4 GB RAM, virtual disk, Linux 6.18, Python 3.12.3,
deltalake 1.7.0, DuckDB 2.0.1 (memory_limit 1 GB, 2 threads configured on 1 core), pyarrow 26.0.1.
Single run each (no repetitions), so treat as indicative, not statistically robust.

**Dataset:** synthetic, generated with seed 42: 1,000,000 orders, 1,000,000 payments, 1,000,000 shipments,
200,000 customers, 349,693 reviews, 79,861 returns, 10,000 products and 10,000 inventory rows
(3,649,554 clean records, 376 MB of CSV). Defects injected at 0.4% per defect type (seed 7); the injected
duplicate rows bring ingestion to 3,662,272 records read.

| Step | Records | Wall time | Peak RSS | Notes |
|---|---:|---:|---:|---|
| Generate 1M-order dataset | 3.65M | 44.2 s | - | M2 generator |
| Inject defects | 3.65M | 17.1 s | - | |
| Ingestion (M3) after state-store fix | 3,662,272 read, 3,653,544 written | 88.0 s | - | ~41.6k rec/s; before the fix ~2,400 rec/s measured on a 1,000-row file (extrapolates to ~25 min) |
| Bronze load | 3,653,544 rows | 51.3 s | 978 MB | 1.5 GB JSONL -> 267 MB Delta |
| Silver (all 8 entities) | 3,653,544 in | 41.7 s | 964 MB | 155 MB Delta |
| Gold build from empty | 4 facts + 4 dims | 8.8 s | 1,075 MB | 155 MB Delta |
| Gold full refresh (MERGE all rows) | 2.99M fact rows | 10.5 s | 1,260 MB | 0 inserts, all updates, reconcile still green |
| Silver re-run, no new data | 0 | 0.8 s | 224 MB | watermark skips everything |
| Gold re-run, no new data | 0 | 3.7 s | 369 MB | |
| `reconcile` (55 checks) | - | 1.9 s | 214 MB | 55/55 passed |

Not measured yet: Spark, Pandas comparison, partition-pruning speedups, cloud storage (Milestones 5 and 17).
