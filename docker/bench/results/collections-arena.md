# Collections: memory and speed

2026-12-05T01:12:29.110326Z, commit c95750a. Server on CPUs 0-1, load on 2-4. Speed: redis-benchmark, 50 clients, 50000 requests, median of 1.

## Bytes per key, as the allocator holds them (encoding)

INFO's allocator_allocated: the bytes asked for plus the allocator's rounding and tags. Redis's used_memory is this figure; "n/a" is a build that does not report it.

| shape | pg_redis:introspection | pg_redis:arena | Redis 7.2 |
|---|---:|---:|---:|
| string | 190 (raw) | 190 (raw) | 176 (raw) |
| hash, 5 fields | 190 (listpack) | 190 (listpack) | 161 (listpack) |
| hash, 50 fields | 962 (listpack) | 962 (listpack) | 1084 (listpack) |
| set, 5 integers | 158 (intset) | 158 (intset) | 88 (intset) |
| set, 5 strings | 158 (listpack) | 158 (listpack) | 113 (listpack) |
| set, 200 strings | 7812 (hashtable) | 7748 (hashtable) | 6230 (hashtable) |
| sorted set, 5 members | 190 (listpack) | 190 (listpack) | 96 (listpack) |
| list, 5 items | 158 (listpack) | 158 (listpack) | 113 (listpack) |
| counter | 94 (int) | 94 (int) | 58 (int) |
| string, 20 bytes | 94 (embstr) | 94 (embstr) | 97 (embstr) |
| hash, 200 fields | 1892 (listpack) | 1892 (listpack) | 2622 (listpack) |
| sorted set, 200 members | 18276 (skiplist) | 18212 (skiplist) | 18248 (skiplist) |
| list, 2000 items | 26232 (quicklist) | 26231 (quicklist) | 24023 (quicklist) |
| string, uuid key | 158 (embstr) | 147 (embstr) | 120 (embstr) |
| set, 200 uuid members | 20612 (hashtable) | 15044 (hashtable) | 11109 (hashtable) |
| hash, 1000 fields, 40-byte values | 123780 (hashtable) | 103044 (hashtable) | 95986 (hashtable) |
| sorted set, 200 uuid members | 43876 (skiplist) | 38308 (skiplist) | 24739 (skiplist) |

## Bytes per key, used_memory

| shape | pg_redis:introspection | pg_redis:arena | Redis 7.2 |
|---|---:|---:|---:|
| string | 157 | 157 | 194 |
| hash, 5 fields | 171 | 171 | 161 |
| hash, 50 fields | 928 | 928 | 1085 |
| set, 5 integers | 126 | 126 | 89 |
| set, 5 strings | 126 | 126 | 113 |
| set, 200 strings | 7700 | 7660 | 6224 |
| sorted set, 5 members | 170 | 170 | 97 |
| list, 5 items | 126 | 126 | 113 |
| counter | 94 | 94 | 65 |
| string, 20 bytes | 94 | 94 | 97 |
| hash, 200 fields | 1880 | 1880 | 2616 |
| sorted set, 200 members | 18092 | 18052 | 18415 |
| list, 2000 items | 26136 | 26136 | 24794 |
| string, uuid key | 146 | 147 | 122 |
| set, 200 uuid members | 14900 | 14926 | 11104 |
| hash, 1000 fields, 40-byte values | 99668 | 102929 | 96304 |
| sorted set, 200 uuid members | 32492 | 32518 | 24814 |

## Requests per second (p99 ms)

| command | pg_redis:introspection | pg_redis:arena | Redis 7.2 |
|---|---:|---:|---:|
| HSET, 5-field hashes | 167785 (0.887) | 116009 (1.367) | 273224 (0.215) |
| HGET, 5-field hashes | 187266 (0.647) | 120773 (1.735) | 279330 (0.151) |
| HINCRBY, 5-field hashes | 187970 (0.783) | 162338 (0.959) | 271739 (0.303) |
| HGETALL, 5-field hashes | 179211 (0.687) | 169492 (0.815) | 257732 (0.239) |
| SADD, 5-member sets | 154321 (1.103) | 163399 (0.695) | 270270 (0.199) |
| SISMEMBER, 5-member sets | 170648 (0.847) | 158228 (0.975) | 273224 (0.167) |
| HSET, one large hash | 177936 (0.823) | 160256 (1.111) | 280899 (0.255) |
| HGET, one large hash | 177305 (0.751) | 175439 (0.607) | 282486 (0.239) |
| SADD, one large set | 185874 (0.879) | 164474 (0.703) | 285714 (0.175) |
| ZADD, 5-member sorted sets | 171233 (0.759) | 171233 (0.959) | 273224 (0.231) |
| ZSCORE, 5-member sorted sets | 171821 (0.975) | 194553 (0.719) | 290698 (0.151) |
| SET, strings | 191571 (0.735) | 185185 (1.663) | 280899 (0.207) |
| GET, strings | 206612 (0.567) | 181159 (1.391) | 292398 (0.175) |
| SET, uuid keys | 198413 (0.599) | 174216 (1.135) | 285714 (0.151) |
| GET, uuid keys | 193798 (0.583) | 187266 (0.543) | 282486 (0.183) |
| DEL, uuid keys | 193050 (0.607) | 187970 (0.743) | 284091 (0.183) |
| HSET, one large hash, 40-byte values | 163934 (0.895) | 160256 (1.079) | 289017 (0.167) |
