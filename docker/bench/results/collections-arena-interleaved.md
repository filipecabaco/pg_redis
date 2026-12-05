# Interleaved speed: before and after the page byte buffers

2026-12-05T01:10:10Z. redis-benchmark, 50 clients, 300,000 requests; five rounds alternating the two builds on the pinned rig (server CPUs 0-1, load 2-4), the median kept. Single runs on this rig differ by 13-30% on the same command, so read a change under about 10% as noise.

| command | pg_redis:introspection | pg_redis:arena | change |
|---|---:|---:|---:|
| SET, strings | 210822 | 202977 | -3.7% |
| GET, strings | 191693 | 197368 | 3.0% |
| SET, uuid keys | 188917 | 202429 | 7.2% |
| GET, uuid keys | 185759 | 197759 | 6.5% |
| DEL, uuid keys | 200938 | 207756 | 3.4% |
| SADD, one large set, uuid members | 196207 | 200267 | 2.1% |
| SISMEMBER, one large set, uuid members | 182482 | 186451 | 2.2% |
| HSET, one large hash, 40-byte values | 189036 | 195440 | 3.4% |
| HGET, one large hash, 40-byte values | 189753 | 194679 | 2.6% |
| SADD, one large set | 185759 | 208044 | 12.0% |
| ZADD, one large sorted set, uuid members | 146270 | 181708 | 24.2% |
| SISMEMBER, 5-member sets | 182704 | 198413 | 8.6% |
