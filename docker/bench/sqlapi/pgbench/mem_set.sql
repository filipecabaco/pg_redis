\set n random(1, 100000)
SELECT redis.exec(ARRAY['SET', 'key:' || lpad(:n::text, 12, '0'), 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'], 0);
