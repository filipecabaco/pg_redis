# Collections: memory and speed

2026-12-04T21:29:14.028690Z, commit 8d36971. Server on CPUs 0-1, load on 2-4. Speed: redis-benchmark, 50 clients, 300000 requests, median of 3.

## Bytes per key (encoding)

| shape | pg_redis:compact | pg_redis:latest | Redis 7.2 |
|---|---:|---:|---:|
| string | 212 (raw) | 157 (raw) | 194 (raw) |
| hash, 5 fields | 226 (listpack) | 171 (listpack) | 161 (listpack) |
| hash, 50 fields | 1014 (listpack) | 928 (listpack) | 1085 (listpack) |
| set, 5 integers | 181 (intset) | 126 (intset) | 89 (intset) |
| set, 5 strings | 181 (listpack) | 126 (listpack) | 113 (listpack) |
| set, 200 strings | 11564 (hashtable) | 7700 (hashtable) | 6352 (hashtable) |
| sorted set, 5 members | 225 (listpack) | 170 (listpack) | 97 (listpack) |
| list, 5 items | 181 (listpack) | 126 (listpack) | 113 (listpack) |
| counter | 155 (int) | 94 (int) | 65 (int) |
| string, 20 bytes | 170 (embstr) | 94 (embstr) | 97 (embstr) |
| hash, 200 fields | 1902 (listpack) | 1880 (listpack) | 2616 (listpack) |
| sorted set, 200 members | 21446 (skiplist) | 18092 (skiplist) | 18415 (skiplist) |
| list, 2000 items | 69296 (quicklist) | 26136 (quicklist) | 24794 (quicklist) |

## Requests per second (p99 ms)

| command | pg_redis:compact | pg_redis:latest | Redis 7.2 |
|---|---:|---:|---:|
| HSET, 5-field hashes | 161464 (0.807) | 171233 (0.735) | 244499 (0.463) |
| HGET, 5-field hashes | 202293 (0.599) | 185644 (0.671) | 201342 (0.847) |
| HINCRBY, 5-field hashes | 206897 (0.551) | 193673 (0.639) | 200000 (0.479) |
| HGETALL, 5-field hashes | 179104 (0.639) | 168445 (0.751) | 224383 (0.431) |
| SADD, 5-member sets | 195822 (0.599) | 151745 (1.167) | 225734 (0.447) |
| SISMEMBER, 5-member sets | 204499 (0.575) | 154004 (1.591) | 281955 (0.159) |
| HSET, one large hash | 201342 (0.599) | 131176 (1.679) | 286533 (0.135) |
| HGET, one large hash | 203943 (0.551) | 143747 (1.359) | 286807 (0.135) |
| SADD, one large set | 212465 (0.535) | 141978 (1.431) | 292113 (0.127) |
| ZADD, 5-member sorted sets | 173310 (0.751) | 117786 (1.631) | 242915 (0.439) |
| ZSCORE, 5-member sorted sets | 198939 (0.551) | 131291 (1.399) | 284900 (0.143) |
| SET, strings | 207612 (0.583) | 145843 (1.703) | 288739 (0.135) |
| GET, strings | 201207 (0.607) | 162514 (1.351) | 293542 (0.135) |
