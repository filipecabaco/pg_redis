\set n random(1, 100000)
SELECT v FROM bench_kv WHERE k = 'key:' || lpad(:n::text, 12, '0');
