\set n random(1, 100000)
INSERT INTO bench_kv VALUES ('key:' || lpad(:n::text, 12, '0'), 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx') ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v;
