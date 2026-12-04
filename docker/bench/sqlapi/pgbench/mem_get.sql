\set n random(1, 100000)
SELECT redis.exec(ARRAY['GET', 'key:' || lpad(:n::text, 12, '0')], 0);
