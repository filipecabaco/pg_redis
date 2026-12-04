# pg_redis over RESP, SQL and HTTP

2026-12-04T16:25:45.172839Z, commit a8abbc9 (dirty), PostgreSQL 17.12, Apple M5 Pro. Server on CPUs 0-1, PostgREST on 2, load on 3-4. 50 clients, 10s runs, median of 3. redis.workers=4, redis.maxmemory=1024MB, shared_buffers=1GB, appendfsync always, PostgREST pool 20.

| group | measurement | calls/s | p50 ms | p99 ms | beside it |
|---|---|---:|---:|---:|---|
| resp | GET memory | 201613 | 0.21 | 0.57 |  |
| resp | SET memory | 204778 | 0.20 | 0.59 |  |
| resp | GET logged | 86856 | 0.46 | 2.03 |  |
| resp | SET logged | 21403 | 2.05 | 5.74 |  |
| sql | SELECT 1 (baseline) | 290938 | 0.16 | 0.37 |  |
| sql | table GET (baseline) | 125990 | 0.38 | 0.82 |  |
| sql | table SET (baseline) | 21127 | 1.51 | 7.58 |  |
| sql | GET memory | 171061 | 0.11 | 3.45 |  |
| sql | SET memory | 170437 | 0.09 | 3.40 |  |
| sql | pipeline of 10 memory | 32745 | 0.27 | 17.32 |  |
| sql | GET logged | 78985 | 0.61 | 1.25 |  |
| sql | SET logged | 19372 | 2.43 | 5.47 |  |
| sql | pipeline of 10 logged | 7615 | 6.24 | 14.24 |  |
| sql | GET memory, 8 clients | 192382 | 0.04 | 0.09 |  |
| sql | GET memory, 200 clients | 159097 | 0.09 | 18.83 |  |
| sql | RESP GET memory, 200 clients (reference) | 210822 | 0.82 | 2.31 |  |
| http | noop (baseline) | 16591 | 2.92 | 5.41 |  |
| http | noop, 1 client | 4594 | 0.21 | 0.31 |  |
| http | GET memory, 1 client | 3846 | 0.25 | 0.38 |  |
| http | table GET (baseline) | 15470 | 3.12 | 6.39 |  |
| http | table SET (baseline) | 6041 | 5.97 | 28.15 |  |
| http | GET memory | 14778 | 3.25 | 8.07 |  |
| http | SET memory | 14818 | 3.25 | 8.07 |  |
| http | pipeline of 10 memory | 12435 | 3.76 | 8.52 |  |
| http | GET logged | 13975 | 3.45 | 7.95 |  |
| http | SET logged | 4887 | 8.64 | 30.89 |  |
| http | pipeline of 10 logged | 3670 | 11.95 | 31.21 |  |
| http | rate_limit (2 commands) | 12937 | 3.67 | 7.94 |  |
| contend | TPC-B alone | 3350 | 2.95 | 21.64 |  |
| contend | TPC-B beside RESP SET memory | 4483 | 2.38 | 15.76 | 141176 calls/s |
| contend | TPC-B beside SQL SET memory | 2786 | 3.79 | 25.80 | 118152 calls/s |
| contend | TPC-B beside SQL SET logged | 1938 | 5.64 | 46.74 | 11148 calls/s |
