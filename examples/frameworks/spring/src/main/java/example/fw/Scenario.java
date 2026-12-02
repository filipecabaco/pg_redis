package example.fw;

import java.net.CookieManager;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.BooleanSupplier;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.cache.Cache;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.cache.RedisCache;
import org.springframework.data.redis.cache.RedisCacheManager;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.PendingMessagesSummary;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.SessionCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations.TypedTuple;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.data.redis.stream.StreamMessageListenerContainer;
import org.springframework.data.redis.stream.StreamMessageListenerContainer.StreamMessageListenerContainerOptions;
import org.springframework.data.redis.stream.Subscription;
import org.springframework.session.FindByIndexNameSessionRepository;
import org.springframework.session.Session;
import org.springframework.stereotype.Component;

@Component
public class Scenario {
    private final Environment env;
    private final StringRedisTemplate redis;
    private final FindByIndexNameSessionRepository<? extends Session> sessions;
    private final App.Events events;
    private final App.Catalog catalog;
    private final RedisCacheManager cacheManager;
    private final App.People people;
    private final RedisMessageListenerContainer pubsub;
    private int failures;

    Scenario(Environment env, StringRedisTemplate redis, FindByIndexNameSessionRepository<? extends Session> sessions,
            App.Events events, App.Catalog catalog, RedisCacheManager cacheManager, App.People people,
            @Qualifier("redisMessageListenerContainer") RedisMessageListenerContainer pubsub) {
        this.env = env;
        this.redis = redis;
        this.sessions = sessions;
        this.events = events;
        this.catalog = catalog;
        this.cacheManager = cacheManager;
        this.people = people;
        this.pubsub = pubsub;
    }

    void check(String name, boolean ok, String detail, Object... args) {
        if (!ok) {
            failures++;
        }
        System.out.printf("  %s %s: %s%n", ok ? "ok  " : "FAIL", name, String.format(detail, args));
    }

    static boolean await(Duration timeout, BooleanSupplier cond) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (cond.getAsBoolean()) {
                return true;
            }
            sleep(100);
        }
        return cond.getAsBoolean();
    }

    static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public int run() throws Exception {
        long start = System.currentTimeMillis();
        System.out.printf("spring scenario on db %s%n", env.getProperty("spring.data.redis.database"));
        connection();
        sessions();
        cache();
        repositories();
        templates();
        streams();
        pubsub();
        transactions();
        scripts();
        System.out.printf("done in %.0fs: %d failed%n", (System.currentTimeMillis() - start) / 1000.0, failures);
        return failures;
    }

    // --- Lettuce: RESP3 by default, and what Spring Session configured.
    void connection() {
        System.out.println("connection: Lettuce on RESP3, keyspace events configured");
        String info = redis.execute((RedisCallback<String>) c -> {
            Object reply = c.execute("CLIENT", "INFO".getBytes(StandardCharsets.UTF_8));
            return reply instanceof byte[] b ? new String(b, StandardCharsets.UTF_8) : String.valueOf(reply);
        });
        check("Lettuce negotiated RESP3 with HELLO", info != null && info.contains("resp=3"), "%s",
                info == null ? "null" : info.replaceAll(".*(resp=\\d+).*", "$1").trim());
        Properties cfg = redis.execute((RedisCallback<Properties>) c -> c.serverCommands().getConfig("notify-keyspace-events"));
        String flags = cfg.getProperty("notify-keyspace-events", "");
        // Spring Session asks for E, g and x; the repositories for E and x;
        // Redis may report them in any order, and A for g$lshzxet.
        boolean ok = flags.contains("E") && (flags.contains("g") || flags.contains("A")) && (flags.contains("x") || flags.contains("A"));
        check("CONFIG SET notify-keyspace-events applied", ok, "notify-keyspace-events=%s", flags);
    }

    // --- Spring Session: the indexed repository, driven over HTTP.
    class Browser {
        final HttpClient http = HttpClient.newBuilder().cookieHandler(new CookieManager()).build();
        final String base = "http://127.0.0.1:" + env.getProperty("local.server.port");

        String call(String method, String path) throws Exception {
            HttpRequest req = HttpRequest.newBuilder(URI.create(base + path))
                    .method(method, HttpRequest.BodyPublishers.noBody()).build();
            return http.send(req, HttpResponse.BodyHandlers.ofString()).body();
        }
    }

    void sessions() throws Exception {
        System.out.println("session: RedisIndexedSessionRepository over HTTP");
        Browser laptop = new Browser(), phone = new Browser(), other = new Browser(), brief = new Browser();
        String s1 = laptop.call("POST", "/login?user=alice");
        String s2 = phone.call("POST", "/login?user=alice");
        String s3 = other.call("POST", "/login?user=bob");
        check("session created and SessionCreatedEvent received over pub/sub",
                await(Duration.ofSeconds(5), () -> events.has("created:" + s1) && events.has("created:" + s2) && events.has("created:" + s3)),
                "%d events", events.seen.size());
        laptop.call("POST", "/cart?item=book");
        String cart = laptop.call("POST", "/cart?item=pen");
        check("attributes updated across requests", cart.equals("book,pen") && laptop.call("GET", "/cart").equals("alice:book,pen"),
                "cart %s", cart);
        Map<Object, Object> hash = redis.opsForHash().entries("spring:session:sessions:" + s1);
        check("session stored as a hash", hash.containsKey("sessionAttr:cart") && hash.containsKey("lastAccessedTime")
                && hash.containsKey("maxInactiveInterval"), "fields %s", new TreeSet<>(hash.keySet().stream().map(String::valueOf).toList()));
        Long ttl = redis.getExpire("spring:session:sessions:expires:" + s1);
        check("expiry key carries the inactive interval", ttl != null && ttl > 50 && ttl <= 60, "ttl %ds", ttl);

        Set<String> alice = sessions.findByPrincipalName("alice").keySet();
        Set<String> bob = sessions.findByPrincipalName("bob").keySet();
        check("findByPrincipalName uses the index", alice.equals(Set.of(s1, s2)) && bob.equals(Set.of(s3)),
                "alice %d, bob %d", alice.size(), bob.size());

        String bye = phone.call("POST", "/logout");
        check("invalidate fires SessionDeletedEvent", bye.equals("bye") && await(Duration.ofSeconds(5), () -> events.has("deleted:" + s2)),
                "events %s", filter("deleted:"));
        check("logged-out session gone", phone.call("GET", "/cart").equals("no-session")
                && sessions.findByPrincipalName("alice").keySet().equals(Set.of(s1)), "alice %s", sessions.findByPrincipalName("alice").size());
        String rotated = laptop.call("POST", "/rotate");
        check("changeSessionId renames the session and its index entry", !rotated.equals(s1) && laptop.call("GET", "/cart").equals("alice:book,pen")
                && !redis.hasKey("spring:session:sessions:" + s1) && redis.hasKey("spring:session:sessions:" + rotated)
                && sessions.findByPrincipalName("alice").keySet().equals(Set.of(rotated)), "%s -> %s", s1, rotated);

        // A session whose inactive interval is 2s: Redis expires its expiry
        // key, the keyspace event reaches the repository, which fires
        // SessionExpiredEvent.
        String s4 = brief.call("POST", "/login?user=carol&ttl=2");
        boolean expired = await(Duration.ofSeconds(20), () -> events.has("expired:" + s4));
        check("SessionExpiredEvent from the keyspace notification", expired, "events %s", filter("expired:"));
        check("expired session no longer served", brief.call("GET", "/cart").equals("no-session")
                && sessions.findById(s4) == null && sessions.findByPrincipalName("carol").isEmpty(), "carol %d",
                sessions.findByPrincipalName("carol").size());
    }

    List<String> filter(String prefix) {
        return events.seen.stream().filter(e -> e.startsWith(prefix)).toList();
    }

    // --- Spring Cache on RedisCacheManager.
    void cache() {
        System.out.println("cache: @Cacheable, @CachePut, @CacheEvict, TTL, clear");
        // With Lettuce, RedisCache writes asynchronously: a load is cached
        // once its SET lands, so wait for that before reading again.
        String p1 = catalog.price("sku1");
        catalog.price("sku2");
        await(Duration.ofSeconds(2), () -> redis.hasKey("prices::sku1") && redis.hasKey("prices::sku2"));
        String p1again = catalog.price("sku1");
        check("@Cacheable loads once per key", p1.equals(p1again) && catalog.loads("price") == 2, "%s, %d loads", p1, catalog.loads("price"));
        Long ttl = redis.getExpire("prices::sku1");
        check("entry stored with the default TTL", redis.hasKey("prices::sku1") && ttl != null && ttl > 590 && ttl <= 600, "ttl %ds", ttl);
        catalog.reprice("sku1", "sku1@999");
        check("@CachePut replaces the entry", await(Duration.ofSeconds(2), () -> catalog.price("sku1").equals("sku1@999")) && catalog.loads("price") == 2, "%s", catalog.price("sku1"));
        catalog.drop("sku1");
        check("@CacheEvict removes one key", await(Duration.ofSeconds(2), () -> !redis.hasKey("prices::sku1")) && redis.hasKey("prices::sku2"), "keys %s", redis.keys("prices::*"));
        catalog.price("sku1");
        check("evicted key loaded again", catalog.loads("price") == 3, "%d loads", catalog.loads("price"));

        String q1 = catalog.quote("ACME");
        await(Duration.ofSeconds(2), () -> redis.hasKey("quotes::ACME"));
        check("short-TTL entry cached", catalog.quote("ACME").equals(q1), "%s", q1);
        sleep(2500);
        String q2 = catalog.quote("ACME");
        check("short-TTL entry expired and reloaded", !q2.equals(q1) && catalog.loads("quote") == 2, "%s then %s", q1, q2);

        for (int i = 0; i < 25; i++) {
            catalog.price("bulk" + i);
        }
        await(Duration.ofSeconds(3), () -> redis.keys("prices::bulk*").size() == 25);
        catalog.dropAll();
        check("allEntries eviction clears the cache by SCAN", await(Duration.ofSeconds(3), () -> redis.keys("prices::*").isEmpty()) && redis.hasKey("quotes::ACME"),
                "%d left in prices", redis.keys("prices::*").size());

        var stats = ((RedisCache) cacheManager.getCache("prices")).getStatistics();
        check("cache statistics counted", stats.getHits() >= 2 && stats.getMisses() >= 28 && stats.getPuts() >= 29,
                "hits %d, misses %d, puts %d, deletes %d", stats.getHits(), stats.getMisses(), stats.getPuts(), stats.getDeletes());

        List<CompletableFuture<Integer>> loads = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            loads.add(CompletableFuture.supplyAsync(() -> catalog.stock("sku1")));
        }
        loads.forEach(CompletableFuture::join);
        check("sync @Cacheable on a locking writer loads once", catalog.loads("stock") == 1 && !redis.hasKey("stock::lock"),
                "%d loads", catalog.loads("stock"));
        catalog.clearStock();
        check("locking writer clears by KEYS", await(Duration.ofSeconds(3), () -> !redis.hasKey("stock::sku1")), "%s", redis.keys("stock::*"));
        Cache direct = cacheManager.getCache("prices");
        direct.put("manual", "v");
        check("Cache API put/get", await(Duration.ofSeconds(2), () -> "v".equals(direct.get("manual", String.class))), "%s", direct.get("manual", String.class));

        catalog.profile("ada");
        await(Duration.ofSeconds(2), () -> redis.hasKey("profiles::ada"));
        sleep(2100);
        Long before = redis.getExpire("profiles::ada");
        catalog.profile("ada");
        boolean touched = await(Duration.ofSeconds(2), () -> redis.getExpire("profiles::ada") >= 29);
        check("time-to-idle read pushes the expiry back", before <= 28 && touched,
                "ttl %ds before the read, %ds after", before, redis.getExpire("profiles::ada"));
    }

    // --- Spring Data Redis repositories: hashes, secondary index, TTL.
    void repositories() {
        System.out.println("repository: @RedisHash with @Indexed and @TimeToLive");
        people.save(new App.Person("p1", "Ada", "London", null));
        people.save(new App.Person("p2", "Alan", "London", null));
        people.save(new App.Person("p3", "Grace", "Arlington", 2L));
        check("saved and counted", people.count() == 3 && people.findById("p1").map(p -> p.name).orElse("").equals("Ada"),
                "count %d", people.count());
        check("finder uses the index", App.ids(people.findByCity("London")).equals(Set.of("p1", "p2")),
                "%s", App.ids(people.findByCity("London")));
        boolean gone = await(Duration.ofSeconds(20), () -> events.has("key-expired:people:p3"));
        check("expired entity raises RedisKeyExpiredEvent", gone, "%s", filter("key-expired"));
        check("index cleaned after expiry", people.findByCity("Arlington").isEmpty() && people.count() == 2,
                "Arlington %d, count %d", people.findByCity("Arlington").size(), people.count());
        people.deleteById("p2");
        check("delete updates the index", App.ids(people.findByCity("London")).equals(Set.of("p1")), "%s",
                App.ids(people.findByCity("London")));
    }

    // --- Templates across the data types.
    void templates() {
        System.out.println("template: strings, hashes, lists, sets, sorted sets, pipelining");
        var v = redis.opsForValue();
        v.set("str:a", "1", Duration.ofSeconds(30));
        Boolean nx1 = v.setIfAbsent("str:lock", "me", Duration.ofSeconds(5)), nx2 = v.setIfAbsent("str:lock", "you");
        Long incr = v.increment("str:a", 41);
        v.multiSet(Map.of("str:b", "x", "str:c", "y"));
        v.append("str:b", "yz");
        check("strings", incr == 42 && nx1 && !nx2 && v.multiGet(List.of("str:b", "str:c", "str:none")).equals(java.util.Arrays.asList("xyz", "y", null))
                && "42".equals(v.getAndSet("str:a", "0")) && redis.getExpire("str:a") <= 0, "incr %d", incr);

        var h = redis.opsForHash();
        h.putAll("hash:u1", Map.of("name", "Ada", "visits", "1"));
        h.increment("hash:u1", "visits", 2);
        h.putIfAbsent("hash:u1", "name", "Bob");
        h.delete("hash:u1", "nope");
        check("hashes", h.entries("hash:u1").equals(Map.of("name", "Ada", "visits", "3")) && h.size("hash:u1") == 2, "%s", h.entries("hash:u1"));

        var l = redis.opsForList();
        l.rightPushAll("list:q", "a", "b", "c", "d");
        l.leftPush("list:q", "z");
        l.trim("list:q", 0, 3);
        String popped = l.leftPop("list:q");
        String moved = l.move("list:q", org.springframework.data.redis.connection.RedisListCommands.Direction.LEFT,
                "list:done", org.springframework.data.redis.connection.RedisListCommands.Direction.RIGHT);
        CompletableFuture<String> blocked = CompletableFuture.supplyAsync(() -> l.leftPop("list:empty", Duration.ofSeconds(5)));
        sleep(300);
        l.rightPush("list:empty", "woke");
        check("lists, with a blocking pop woken by a push", "z".equals(popped) && "a".equals(moved)
                && l.range("list:q", 0, -1).equals(List.of("b", "c")) && "woke".equals(blocked.join()), "range %s", l.range("list:q", 0, -1));

        var s = redis.opsForSet();
        s.add("set:a", "1", "2", "3");
        s.add("set:b", "2", "3", "4");
        check("sets", s.intersect("set:a", "set:b").equals(Set.of("2", "3")) && s.isMember("set:a", "1")
                && s.difference("set:a", "set:b").equals(Set.of("1")) && s.size("set:a") == 3, "%s", s.intersect("set:a", "set:b"));

        var z = redis.opsForZSet();
        z.add("z:board", "ada", 10);
        z.add("z:board", "bob", 20);
        z.add("z:board", "cy", 15);
        z.incrementScore("z:board", "ada", 15);
        Set<TypedTuple<String>> top = z.reverseRangeWithScores("z:board", 0, 1);
        List<String> names = top.stream().map(TypedTuple::getValue).toList();
        z.removeRangeByScore("z:board", 0, 15);
        check("sorted sets", names.equals(List.of("ada", "bob")) && z.reverseRank("z:board", "ada") == 0
                && z.rangeByScore("z:board", 0, 100).equals(Set.of("bob", "ada")) && z.size("z:board") == 2, "top %s", names);

        List<Object> piped = redis.executePipelined((RedisCallback<Object>) c -> {
            for (int i = 0; i < 5; i++) {
                c.stringCommands().set(("pipe:" + i).getBytes(), String.valueOf(i).getBytes());
            }
            c.keyCommands().exists("pipe:0".getBytes(), "pipe:4".getBytes());
            return null;
        });
        check("pipelined commands", piped.size() == 6 && Long.valueOf(2).equals(piped.get(5)), "%s", piped);
    }

    // --- Streams: a consumer group read by StreamMessageListenerContainer.
    void streams() {
        System.out.println("stream: consumer group via StreamMessageListenerContainer");
        var ops = redis.<String, String>opsForStream();
        String key = "orders";
        RecordId first = ops.add(MapRecord.create(key, Map.of("order", "0")));
        ops.createGroup(key, ReadOffset.from(first), "billing");
        StreamMessageListenerContainerOptions<String, MapRecord<String, String, String>> options =
                StreamMessageListenerContainerOptions.builder().pollTimeout(Duration.ofMillis(200)).batchSize(2).build();
        var container = StreamMessageListenerContainer.create(redis.getConnectionFactory(), options);
        ConcurrentLinkedQueue<String> got = new ConcurrentLinkedQueue<>();
        List<Subscription> subs = new ArrayList<>();
        for (String name : List.of("c1", "c2")) {
            subs.add(container.receive(Consumer.from("billing", name), StreamOffset.create(key, ReadOffset.lastConsumed()), record -> {
                got.add(name + ":" + record.getValue().get("order"));
                ops.acknowledge("billing", record);
            }));
        }
        container.start();
        await(Duration.ofSeconds(5), () -> subs.stream().allMatch(Subscription::isActive));
        for (int i = 1; i <= 6; i++) {
            ops.add(MapRecord.create(key, Map.of("order", String.valueOf(i))));
        }
        boolean all = await(Duration.ofSeconds(10), () -> got.size() >= 6);
        Set<String> orders = new TreeSet<>();
        got.forEach(g -> orders.add(g.split(":")[1]));
        check("each entry delivered once to the group", all && got.size() == 6 && orders.equals(Set.of("1", "2", "3", "4", "5", "6")),
                "%s", new ArrayList<>(got));
        PendingMessagesSummary pending = ops.pending(key, "billing");
        check("acknowledged: nothing pending", pending.getTotalPendingMessages() == 0, "%d pending", pending.getTotalPendingMessages());
        check("stream length and group info", ops.size(key) == 7 && ops.groups(key).size() == 1
                && ops.consumers(key, "billing").size() == 2, "len %d", ops.size(key));
        container.stop();
        // A separate group, so the stopped container cannot race for the entry.
        ops.createGroup(key, ReadOffset.latest(), "audit");
        // A message read but never acknowledged stays pending, and another
        // consumer claims it.
        ops.add(MapRecord.create(key, Map.of("order", "7")));
        var read = ops.read(Consumer.from("audit", "c3"), StreamOffset.create(key, ReadOffset.lastConsumed()));
        var claimed = ops.claim(key, "audit", "c4", Duration.ZERO, read.get(0).getId());
        check("unacknowledged entry pending and claimed", read.size() == 1 && claimed.size() == 1
                && ops.pending(key, "audit", Range.unbounded(), 10).get(0).getConsumerName().equals("c4"), "%d read, %d claimed",
                read.size(), claimed.size());
        ops.trim(key, 3);
        check("XTRIM", ops.size(key) == 3, "len %d", ops.size(key));
    }

    // --- Pub/sub: channel and pattern listeners on RedisMessageListenerContainer.
    void pubsub() {
        System.out.println("pubsub: RedisMessageListenerContainer, channel and pattern");
        ConcurrentLinkedQueue<String> got = new ConcurrentLinkedQueue<>();
        pubsub.addMessageListener((m, p) -> got.add("news:" + new String(m.getBody())), new ChannelTopic("news"));
        pubsub.addMessageListener((m, p) -> got.add(new String(p) + "|" + new String(m.getChannel()) + ":" + new String(m.getBody())),
                new PatternTopic("events.*"));
        sleep(500);
        redis.convertAndSend("news", "hello");
        redis.convertAndSend("events.signup", "ada");
        redis.convertAndSend("other", "ignored");
        boolean ok = await(Duration.ofSeconds(5), () -> got.size() >= 2);
        sleep(200);
        check("channel and pattern messages delivered", ok && got.size() == 2 && got.contains("news:hello")
                && got.contains("events.*|events.signup:ada"), "%s", new ArrayList<>(got));
    }

    // --- MULTI/EXEC with WATCH, through SessionCallback.
    @SuppressWarnings({"unchecked", "rawtypes"})
    void transactions() {
        System.out.println("transaction: SessionCallback with WATCH, MULTI, EXEC");
        redis.opsForValue().set("acct:a", "100");
        redis.opsForValue().set("acct:b", "0");
        List<Object> done = redis.execute(new SessionCallback<List<Object>>() {
            @Override
            public List<Object> execute(RedisOperations ops) throws DataAccessException {
                ops.watch("acct:a");
                int balance = Integer.parseInt((String) ops.opsForValue().get("acct:a"));
                ops.multi();
                ops.opsForValue().set("acct:a", String.valueOf(balance - 30));
                ops.opsForValue().increment("acct:b", 30);
                return ops.exec();
            }
        });
        check("transfer committed", done != null && done.size() == 2 && "70".equals(redis.opsForValue().get("acct:a"))
                && "30".equals(redis.opsForValue().get("acct:b")), "exec %s", done);

        List<Object> aborted = redis.execute(new SessionCallback<List<Object>>() {
            @Override
            public List<Object> execute(RedisOperations ops) throws DataAccessException {
                ops.watch("acct:a");
                // Another connection changes the watched key.
                CompletableFuture.runAsync(() -> redis.opsForValue().set("acct:a", "1000")).join();
                ops.multi();
                ops.opsForValue().set("acct:a", "0");
                return ops.exec();
            }
        });
        check("WATCH conflict aborts EXEC", (aborted == null || aborted.isEmpty()) && "1000".equals(redis.opsForValue().get("acct:a")),
                "exec %s, acct:a %s", aborted, redis.opsForValue().get("acct:a"));
    }

    // --- Lua through RedisScript (EVALSHA, falling back to EVAL).
    void scripts() {
        System.out.println("script: RedisScript compare-and-set");
        RedisScript<Long> cas = RedisScript.of("""
                if redis.call('GET', KEYS[1]) == ARGV[1] then
                  redis.call('SET', KEYS[1], ARGV[2])
                  return 1
                end
                return 0
                """, Long.class);
        redis.opsForValue().set("cas:k", "old");
        Long first = redis.execute(cas, List.of("cas:k"), "old", "new");
        Long second = redis.execute(cas, List.of("cas:k"), "old", "newer");
        check("script runs and is atomic compare-and-set", first == 1 && second == 0 && "new".equals(redis.opsForValue().get("cas:k")),
                "%d then %d", first, second);
        redis.execute((RedisCallback<Object>) c -> {
            c.scriptingCommands().scriptFlush();
            return null;
        });
        Long third = redis.execute(cas, List.of("cas:k"), "new", "last");
        check("script reloaded after SCRIPT FLUSH (NOSCRIPT fallback)", third == 1 && "last".equals(redis.opsForValue().get("cas:k")),
                "%d", third);
        List<Object> multi = redis.execute(RedisScript.of("return {KEYS[1], ARGV[1], 3}", List.class), List.of("k"), "a");
        check("script returning a table", multi != null && multi.size() == 3, "%s", multi);
    }
}
