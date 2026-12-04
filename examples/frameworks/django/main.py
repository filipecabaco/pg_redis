# Runs Django's Redis cache, cache-backed sessions, and Channels on
# channels_redis against pg_redis: two daphne servers and a Channels worker
# as separate processes, websocket clients on each, messages sent from one
# server reaching clients of the other. Exits non-zero if any check fails.
import asyncio
import datetime
import http.cookiejar
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.request

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "settings")

import django  # noqa: E402

django.setup()

import redis  # noqa: E402
from channels.exceptions import ChannelFull  # noqa: E402
from channels.layers import get_channel_layer  # noqa: E402
from django.contrib.sessions.backends.cache import SessionStore  # noqa: E402
from django.core.cache import caches  # noqa: E402
from websockets.asyncio.client import connect  # noqa: E402

r = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
PORTS = {"a": 8001, "b": 8002}

failures = []


def check(name, ok, detail=""):
    print(f"  {'ok  ' if ok else 'FAIL'} {name}" + (f"  ({detail})" if detail and not ok else ""), flush=True)
    if not ok:
        failures.append(name)


def section(title):
    print(f"\n{title}", flush=True)


def wait_for(fn, timeout, interval=0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(interval)
    return fn()


def check_cache():
    section("cache (RedisCache)")
    c, other = caches["default"], caches["other"]
    c.set("greeting", "hello")
    check("set/get", c.get("greeting") == "hello")
    check("keys carry the prefix and version", r.exists("fw:1:greeting") == 1, r.keys("*"))
    check("the default TIMEOUT is the key's TTL", 295 <= r.ttl("fw:1:greeting") <= 300, r.ttl("fw:1:greeting"))
    check("get of a missing key returns the default", c.get("missing", "dflt") == "dflt")
    check("add refuses an existing key", c.add("greeting", "other") is False and c.get("greeting") == "hello")
    check("add sets a new one", c.add("fresh", 1) is True and c.get("fresh") == 1)
    calls = []
    compute = lambda: calls.append(1) or "computed"  # noqa: E731
    first, second = c.get_or_set("lazy", compute), c.get_or_set("lazy", compute)
    check("get_or_set computes once", (first, second, len(calls)) == ("computed", "computed", 1))
    c.set("n", 10)
    check("incr and decr", (c.incr("n"), c.incr("n", 5), c.decr("n"), c.decr("n", 4)) == (11, 16, 15, 11))
    check("a counter is stored as a plain integer", r.get("fw:1:n") == "11", r.get("fw:1:n"))
    try:
        c.incr("absent")
        raised = False
    except ValueError:
        raised = True
    check("incr of a missing key raises ValueError", raised)
    c.set_many({"m1": 1, "m2": [2, 2], "m3": {"three": 3}})
    check("set_many/get_many", c.get_many(["m1", "m2", "m3", "mx"]) == {"m1": 1, "m2": [2, 2], "m3": {"three": 3}})
    c.delete_many(["m1", "m2"])
    check("delete_many", c.get_many(["m1", "m2", "m3"]) == {"m3": {"three": 3}})
    check("has_key", c.has_key("m3") and not c.has_key("m1"))
    check("delete reports whether a key went", c.delete("m3") is True and c.delete("m3") is False)
    value = {"when": datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.UTC), "items": (1, "two", 3.0)}
    c.set("pickled", value)
    check("Python objects round-trip", c.get("pickled") == value)

    section("cache timeouts")
    c.set("forever", 1, timeout=None)
    check("timeout=None stores without a TTL", r.ttl("fw:1:forever") == -1)
    c.set("never", 1, timeout=0)
    check("timeout=0 does not store", not c.has_key("never"))
    c.set("brief", 1, timeout=1)
    c.set("touched", 1, timeout=1)
    check("touch extends a key", c.touch("touched", 30) and 25 < r.ttl("fw:1:touched") <= 30)
    check("touch(None) makes it persistent", c.touch("touched", None) and r.ttl("fw:1:touched") == -1)
    check("touch of a missing key is False", c.touch("missing", 10) is False)
    check("a key with timeout=1 expires", wait_for(lambda: c.get("brief") is None, 3))
    check("the touched one is still there", c.get("touched") == 1)

    section("cache versions and prefixes")
    c.set("doc", "v2 text", version=2)
    check("another version is another key", c.get("doc") is None and c.get("doc", version=2) == "v2 text")
    check("incr_version moves the value up", c.incr_version("doc", version=2) == 3 and
          c.get("doc", version=3) == "v2 text" and c.get("doc", version=2) is None)
    check("decr_version moves it back", c.decr_version("doc", version=3) == 2 and c.get("doc", version=2) == "v2 text")
    other.set("greeting", "from other")
    check("a cache with its own prefix and VERSION uses its own keys",
          r.exists("other:3:greeting") == 1 and c.get("greeting") == "hello" and other.get("greeting") == "from other")

    async def async_api():
        await c.aset("async", 1)
        await c.aincr("async", 2)
        return await c.aget("async"), await c.aget_or_set("async2", "x"), await c.ahas_key("async2")

    check("the async API (aset, aincr, aget, aget_or_set)", asyncio.run(async_api()) == (3, "x", True))
    check("clear() empties the database", c.clear() and r.dbsize() == 0, r.dbsize())


def check_sessions():
    section("sessions (cache backend)")
    s = SessionStore()
    s["user"] = "ada"
    s.save()
    key = s.session_key
    raw = f"fw:1:django.contrib.sessions.cache{key}"
    check("a saved session is a cache key", r.exists(raw) == 1, r.keys("*session*"))
    check("its TTL is SESSION_COOKIE_AGE", 1209500 <= r.ttl(raw) <= 1209600, r.ttl(raw))
    check("a new SessionStore loads it by key", SessionStore(session_key=key)["user"] == "ada")
    check("exists()", s.exists(key) and not s.exists("nope" * 8))
    s.cycle_key()
    check("cycle_key moves the data to a new key", s.session_key != key and r.exists(raw) == 0 and
          SessionStore(session_key=s.session_key)["user"] == "ada")
    s.set_expiry(1)
    s.save()
    check("set_expiry sets the TTL", 0 < r.ttl(f"fw:1:django.contrib.sessions.cache{s.session_key}") <= 1)
    check("past its expiry the session loads empty", wait_for(
        lambda: "user" not in SessionStore(session_key=s.session_key).load(), 4))
    s = SessionStore()
    s["k"] = 1
    s.save()
    s.flush()
    check("flush() deletes it", not SessionStore().exists(s.session_key or "x"))

    jar = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
    set_reply = json.load(opener.open(f"http://127.0.0.1:{PORTS['a']}/session/set?name=ada&lang=en"))
    check("server a sets a session cookie", set_reply["server"] == "a" and any(ck.name == "sessionid" for ck in jar))
    got = json.load(opener.open(f"http://127.0.0.1:{PORTS['b']}/session/get?name&lang"))
    check("server b reads that session from Redis", got == {"server": "b", "values": {"name": "ada", "lang": "en"}},
          got)


async def recv(ws, timeout=5):
    try:
        return json.loads(await asyncio.wait_for(ws.recv(), timeout))
    except TimeoutError:
        return None


async def subscribed(word, n, timeout=5):
    """Wait until `n` subscriptions are on channels named with `word`: a client
    has its hello before its server's layer has subscribed to the group, and
    a group_send in between is lost, on Redis as here."""
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        chans = [c for c in r.pubsub_channels() if word in c]
        if chans and sum(count for _, count in r.pubsub_numsub(*chans)) >= n:
            return True
        await asyncio.sleep(0.02)
    return False


async def http_get(path):
    return await asyncio.to_thread(lambda: json.load(urllib.request.urlopen(f"http://127.0.0.1:{path}")))


async def check_channels():
    section("channels (RedisChannelLayer)")
    a = await connect(f"ws://127.0.0.1:{PORTS['a']}/ws/room/lobby/")
    b = await connect(f"ws://127.0.0.1:{PORTS['b']}/ws/room/lobby/")
    hello_a, hello_b = await recv(a), await recv(b)
    check("a websocket on each server joins `lobby`", hello_a["server"] == "a" and hello_b["server"] == "b")
    check("the group is a sorted set of their channels", r.zcard("asgi:group:lobby") == 2,
          r.zrange("asgi:group:lobby", 0, -1))
    await http_get(f"{PORTS['b']}/send?group=lobby&text=hi")
    got_a, got_b = await recv(a), await recv(b)
    check("group_send on server b reaches the client on server a",
          got_a == {"text": "hi", "via": "b", "server": "a"}, got_a)
    check("and the client on server b", got_b == {"text": "hi", "via": "b", "server": "b"}, got_b)
    layer = get_channel_layer()
    await layer.send(hello_a["hello"], {"type": "chat.message", "text": "just you"})
    check("send() to one channel reaches only its client", (await recv(a))["text"] == "just you"
          and await recv(b, 1) is None)
    await b.send(json.dumps({"leave": True}))
    check("group_discard leaves the group", await recv(b) == {"left": "lobby"} and r.zcard("asgi:group:lobby") == 1)
    await http_get(f"{PORTS['a']}/send?group=lobby&text=again")
    check("a client that left gets no more group messages",
          (await recv(a))["text"] == "again" and await recv(b, 1) is None)
    await a.close()
    await b.close()
    check("disconnecting removes the channel from the group",
          wait_for(lambda: r.zcard("asgi:group:lobby") == 0, 5), r.zcard("asgi:group:lobby"))

    section("channels worker (runworker)")
    w = await connect(f"ws://127.0.0.1:{PORTS['a']}/ws/room/jobs/")
    await recv(w)
    await layer.send("tasks", {"type": "task.run", "key": "doubled", "value": 21, "reply_to": "jobs"})
    reply = await recv(w)
    check("the worker process consumes the `tasks` channel", caches["default"].get("doubled") == 42)
    check("and its group_send reaches a websocket", reply and reply["text"] == "done doubled", reply)
    await w.close()

    section("channel capacity and expiry")
    small = get_channel_layer("small")
    channel = await small.new_channel()
    for i in range(3):
        await small.send(channel, {"type": "m", "n": i})
    try:
        await small.send(channel, {"type": "m", "n": 3})
        full = False
    except ChannelFull:
        full = True
    check("a fourth message over capacity 3 raises ChannelFull", full)
    received = [(await small.receive(channel))["n"] for _ in range(3)]
    check("receive() returns them in order", received == [0, 1, 2], received)
    await small.send(channel, {"type": "m", "n": "old"})
    await asyncio.sleep(2.5)
    await small.send(channel, {"type": "m", "n": "new"})
    got = await asyncio.wait_for(small.receive(channel), 5)
    check("a message older than expiry=1 is dropped", got["n"] == "new", got)
    await small.flush()
    check("flush() removes the layer's keys", not r.keys("small:*"), r.keys("small:*"))

    section("channels (RedisPubSubChannelLayer)")
    a = await connect(f"ws://127.0.0.1:{PORTS['a']}/ws/pubsub/news/")
    b = await connect(f"ws://127.0.0.1:{PORTS['b']}/ws/pubsub/news/")
    hello_a, _ = await recv(a), await recv(b)
    await subscribed("news", 2)
    await http_get(f"{PORTS['b']}/send?alias=pubsub&group=news&text=extra")
    got_a, got_b = await recv(a), await recv(b)
    check("group_send on server b reaches the client on server a",
          got_a == {"text": "extra", "via": "b", "server": "a"}, got_a)
    check("and the client on server b", got_b == {"text": "extra", "via": "b", "server": "b"}, got_b)
    pubsub = get_channel_layer("pubsub")
    await pubsub.send(hello_a["hello"], {"type": "chat.message", "text": "direct"})
    check("send() to one channel reaches only its client",
          (await recv(a))["text"] == "direct" and await recv(b, 1) is None)
    await a.close()
    await http_get(f"{PORTS['a']}/send?alias=pubsub&group=news&text=after")
    check("after one client leaves the other still gets the group", (await recv(b))["text"] == "after")
    await b.close()
    await pubsub.flush()


procs = {}


def start(name, args, env=None):
    procs[name] = subprocess.Popen(args, env={**os.environ, **(env or {})}, start_new_session=True)


def listening(port):
    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) == 0


def main():
    print(f"django against {os.environ['REDIS_HOST']}:{os.environ['REDIS_PORT']} db {os.environ['REDIS_DB']}")
    check_cache()
    for name, port in PORTS.items():
        start(name, ["daphne", "-b", "127.0.0.1", "-p", str(port), "-v", "0", "app:application"],
              {"SERVER_NAME": name})
    start("worker", ["django-admin", "runworker", "tasks", "-v", "0"], {"SERVER_NAME": "worker"})
    section("servers")
    check("two daphne servers listen", wait_for(lambda: all(listening(p) for p in PORTS.values()), 30))
    check_sessions()
    asyncio.run(check_channels())


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # a crash is a failed check, with its traceback
        import traceback
        traceback.print_exc()
        failures.append(repr(exc))
    finally:
        for p in procs.values():
            if p.poll() is None:
                os.killpg(p.pid, signal.SIGTERM)
        for p in procs.values():
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)
    print(f"\n{'FAILED: ' + ', '.join(failures) if failures else 'all checks passed'}")
    sys.exit(1 if failures else 0)
