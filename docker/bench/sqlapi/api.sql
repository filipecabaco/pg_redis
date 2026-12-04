-- What a Data API (PostgREST) deployment exposes over redis.exec and
-- redis.pipeline, for docker/bench/sqlapi. Run once against the pg_redis
-- database.

DO $$ BEGIN
  CREATE ROLE anon NOLOGIN;
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DO $$ BEGIN
  CREATE ROLE authenticator LOGIN PASSWORD 'postgres' NOINHERIT;
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
GRANT anon TO authenticator;

-- redis.exec is not for anyone who can reach SQL: the API decides.
REVOKE EXECUTE ON FUNCTION redis.exec(text[], integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION redis.exec(bytea[], integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION redis.pipeline(jsonb, integer) FROM PUBLIC;

CREATE SCHEMA IF NOT EXISTS api;
GRANT USAGE ON SCHEMA api TO anon;

-- The raw command endpoint: POST /rpc/redis {"cmd": ["GET","k"], "db": 0}.
-- Service-role only in a real deployment; granted to anon here for the bench.
CREATE OR REPLACE FUNCTION api.redis(cmd text[], db int DEFAULT 0)
RETURNS jsonb LANGUAGE sql SECURITY DEFINER SET search_path = ''
AS $$ SELECT redis.exec(cmd, db) $$;

-- POST /rpc/redis_pipeline {"cmds": [["SET","k","v"],["GET","k"]]}
CREATE OR REPLACE FUNCTION api.redis_pipeline(cmds jsonb, db int DEFAULT 0)
RETURNS jsonb LANGUAGE sql SECURITY DEFINER SET search_path = ''
AS $$ SELECT redis.pipeline(cmds, db) $$;

-- The shape a product would expose instead of raw commands: a fixed-window
-- rate limiter, its key scoped by the caller (auth.uid() in Supabase; the
-- request's role claim stands in for it here). One round trip, atomic.
CREATE OR REPLACE FUNCTION api.rate_limit(bucket text, max_hits int, window_s int)
RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER SET search_path = ''
AS $$
DECLARE
  who text := coalesce(current_setting('request.jwt.claims', true)::jsonb ->> 'sub', 'anon');
  r jsonb;
BEGIN
  r := redis.pipeline(jsonb_build_array(
         jsonb_build_array('SET', 'rl:' || who || ':' || bucket, '0', 'EX', window_s, 'NX'),
         jsonb_build_array('INCR', 'rl:' || who || ':' || bucket)), 0);
  RETURN jsonb_build_object(
    'count', (r -> 1 ->> 'result')::int,
    'allowed', (r -> 1 ->> 'result')::int <= max_hits);
END $$;

-- Baselines. What the Data API costs with nothing behind it, and the same
-- key/value work on a plain table: the alternative to pg_redis a user
-- already has.
CREATE OR REPLACE FUNCTION api.noop()
RETURNS jsonb LANGUAGE sql AS $$ SELECT '"OK"'::jsonb $$;

CREATE TABLE IF NOT EXISTS public.bench_kv (k text PRIMARY KEY, v text NOT NULL);
INSERT INTO public.bench_kv
SELECT 'key:' || lpad(n::text, 12, '0'), repeat('x', 64) FROM generate_series(1, 100000) n
ON CONFLICT DO NOTHING;

CREATE OR REPLACE FUNCTION api.kv_get(k text)
RETURNS jsonb LANGUAGE sql SECURITY DEFINER SET search_path = ''
AS $$ SELECT to_jsonb(b.v) FROM public.bench_kv b WHERE b.k = kv_get.k $$;

CREATE OR REPLACE FUNCTION api.kv_set(k text, v text)
RETURNS jsonb LANGUAGE sql SECURITY DEFINER SET search_path = ''
AS $$
  INSERT INTO public.bench_kv VALUES (k, v) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v;
  SELECT '"OK"'::jsonb
$$;

GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA api TO anon;
NOTIFY pgrst, 'reload schema';
