# Collections: memory and speed

2026-12-04T18:43:44.255615Z, commit 6506a96. Server on CPUs 0-1, load on 2-4. Speed: redis-benchmark, 50 clients, 300000 requests, median of 3.

## Bytes per key (encoding)

| shape | pg_redis:main | pg_redis:latest | Redis 7.2 |
|---|---:|---:|---:|
| string | 275 (raw) | 212 (raw) | 194 (raw) |
| hash, 5 fields | 775 (listpack) | 226 (listpack) | 161 (listpack) |
| hash, 50 fields | 4905 (listpack) | 1014 (listpack) | 1085 (listpack) |
| set, 5 integers | 521 (intset) | 181 (intset) | 89 (intset) |
| set, 5 strings | 541 (listpack) | 181 (listpack) | 113 (listpack) |
| set, 200 strings | 11541 (hashtable) | 11564 (hashtable) | 6320 (hashtable) |
| sorted set, 5 members | 974 (listpack) | 225 (listpack) | 97 (listpack) |
| list, 5 items | 429 (listpack) | 181 (listpack) | 113 (listpack) |

## Requests per second (p99 ms)

| command | pg_redis:main | pg_redis:latest | Redis 7.2 |
|---|---:|---:|---:|
| HSET, 5-field hashes | 158061 (0.783) | 151976 (0.991) | 272975 (0.271) |
| HGET, 5-field hashes | 196207 (0.567) | 197759 (0.631) | 281162 (0.231) |
| HINCRBY, 5-field hashes | 192185 (0.607) | 190961 (0.767) | 289017 (0.151) |
| HGETALL, 5-field hashes | 174317 (0.671) | 171723 (0.767) | 267142 (0.135) |
| SADD, 5-member sets | 188206 (0.639) | 188679 (0.719) | 277778 (0.215) |
| SISMEMBER, 5-member sets | 195822 (0.623) | 169683 (0.895) | 281690 (0.175) |
| HSET, one large hash | 204360 (0.567) | 185300 (0.719) | 290416 (0.143) |
| HGET, one large hash | 201207 (0.575) | 177830 (0.775) | 288184 (0.143) |
| SADD, one large set | 207612 (0.607) | 202703 (0.583) | 291262 (0.127) |
| ZADD, 5-member sorted sets | 174115 (0.671) | 175439 (0.695) | 273473 (0.271) |
| ZSCORE, 5-member sorted sets | 169205 (0.855) | 191693 (0.647) | 288739 (0.151) |
| SET, strings | 205761 (0.583) | 205198 (0.575) | 287356 (0.151) |
| GET, strings | 196980 (0.639) | 198939 (0.575) | 292969 (0.175) |
