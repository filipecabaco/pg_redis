package example.fw;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpSession;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.context.event.EventListener;
import org.springframework.data.annotation.Id;
import org.springframework.data.redis.cache.BatchStrategies;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.cache.RedisCacheManager;
import org.springframework.data.redis.cache.RedisCacheWriter;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisHash;
import org.springframework.data.redis.core.RedisKeyValueAdapter;
import org.springframework.data.redis.core.RedisKeyExpiredEvent;
import org.springframework.data.redis.core.TimeToLive;
import org.springframework.data.redis.core.index.Indexed;
import org.springframework.data.redis.repository.configuration.EnableRedisRepositories;
import org.springframework.data.repository.CrudRepository;
import org.springframework.session.FindByIndexNameSessionRepository;
import org.springframework.session.data.redis.config.annotation.web.http.EnableRedisIndexedHttpSession;
import org.springframework.session.events.AbstractSessionEvent;
import org.springframework.session.events.SessionCreatedEvent;
import org.springframework.session.events.SessionDeletedEvent;
import org.springframework.session.events.SessionExpiredEvent;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Spring Boot with Spring Data Redis (Lettuce) and Spring Session on pg_redis.
 * The web app runs on a random port; {@link Scenario} drives it over HTTP and
 * through the Redis APIs once the context is up, then exits with its result.
 */
@SpringBootApplication
@EnableCaching
// The indexed repository: keyspace notifications for expiry, a principal
// index, and session events over pub/sub. It configures
// notify-keyspace-events itself with CONFIG SET (ConfigureRedisAction left at
// its default).
@EnableRedisIndexedHttpSession(maxInactiveIntervalInSeconds = 60)
// Repositories clean their secondary indexes on expiry: they listen for
// keyspace events too, from startup.
@EnableRedisRepositories(enableKeyspaceEvents = RedisKeyValueAdapter.EnableKeyspaceEvents.ON_STARTUP, considerNestedRepositories = true)
public class App {

    public static void main(String[] args) {
        ConfigurableApplicationContext ctx = SpringApplication.run(App.class, args);
        int failures;
        try {
            failures = ctx.getBean(Scenario.class).run();
        } catch (Throwable t) {
            t.printStackTrace();
            failures = 1;
        }
        int code = failures == 0 ? 0 : 1;
        System.exit(SpringApplication.exit(ctx, () -> code));
    }

    /** Clears with SCAN, counts hits and misses; "quotes" entries live 2s. */
    @Bean
    @Primary
    RedisCacheManager cacheManager(RedisConnectionFactory cf) {
        return RedisCacheManager.builder(RedisCacheWriter.nonLockingRedisCacheWriter(cf, BatchStrategies.scan(10)))
                .cacheDefaults(RedisCacheConfiguration.defaultCacheConfig().entryTtl(Duration.ofMinutes(10)))
                .withCacheConfiguration("quotes", RedisCacheConfiguration.defaultCacheConfig().entryTtl(Duration.ofSeconds(2)))
                // Time to idle: every read pushes the expiry back (GETEX).
                .withCacheConfiguration("profiles", RedisCacheConfiguration.defaultCacheConfig().entryTtl(Duration.ofSeconds(30)).enableTimeToIdle())
                .enableStatistics()
                .build();
    }

    /** Locks the cache while writing, and clears with KEYS. */
    @Bean
    RedisCacheManager lockingCacheManager(RedisConnectionFactory cf) {
        return RedisCacheManager.builder(RedisCacheWriter.lockingRedisCacheWriter(cf, BatchStrategies.keys()))
                .cacheDefaults(RedisCacheConfiguration.defaultCacheConfig().entryTtl(Duration.ofMinutes(10)))
                .build();
    }

    // --- Sessions over HTTP.

    @RestController
    static class SessionController {
        @PostMapping("/login")
        String login(@RequestParam String user, @RequestParam(required = false) Integer ttl, HttpSession session) {
            session.setAttribute(FindByIndexNameSessionRepository.PRINCIPAL_NAME_INDEX_NAME, user);
            session.setAttribute("cart", new ArrayList<String>());
            if (ttl != null) {
                session.setMaxInactiveInterval(ttl);
            }
            return session.getId();
        }

        @SuppressWarnings("unchecked")
        @PostMapping("/cart")
        String add(@RequestParam String item, HttpServletRequest req) {
            HttpSession session = req.getSession(false);
            if (session == null) {
                return "no-session";
            }
            List<String> cart = (List<String>) session.getAttribute("cart");
            cart.add(item);
            session.setAttribute("cart", cart);
            return String.join(",", cart);
        }

        @SuppressWarnings("unchecked")
        @GetMapping("/cart")
        String cart(HttpServletRequest req) {
            HttpSession session = req.getSession(false);
            if (session == null) {
                return "no-session";
            }
            return session.getAttribute(FindByIndexNameSessionRepository.PRINCIPAL_NAME_INDEX_NAME) + ":"
                    + String.join(",", (List<String>) session.getAttribute("cart"));
        }

        // Session fixation protection: a new id for the same session.
        @PostMapping("/rotate")
        String rotate(HttpServletRequest req) {
            return req.getSession(false) == null ? "no-session" : req.changeSessionId();
        }

        @PostMapping("/logout")
        String logout(HttpServletRequest req) {
            HttpSession session = req.getSession(false);
            if (session == null) {
                return "no-session";
            }
            session.invalidate();
            return "bye";
        }
    }

    /** Every session and repository event Spring publishes, in order. */
    @Component
    static class Events {
        final ConcurrentLinkedQueue<String> seen = new ConcurrentLinkedQueue<>();

        @EventListener
        void session(AbstractSessionEvent e) {
            String kind = switch (e) {
                case SessionCreatedEvent c -> "created";
                case SessionExpiredEvent x -> "expired";
                case SessionDeletedEvent d -> "deleted";
                default -> e.getClass().getSimpleName();
            };
            seen.add(kind + ":" + e.getSessionId());
        }

        @EventListener
        void keyExpired(RedisKeyExpiredEvent<?> e) {
            seen.add("key-expired:" + e.getKeyspace() + ":" + new String(e.getId()));
        }

        boolean has(String event) {
            return seen.contains(event);
        }
    }

    // --- Spring Cache.

    @Service
    static class Catalog {
        final AtomicInteger priceLoads = new AtomicInteger();
        final AtomicInteger quoteLoads = new AtomicInteger();
        final AtomicInteger stockLoads = new AtomicInteger();

        // Read through methods: the bean is a caching proxy, whose own fields
        // are not the target's.
        public int loads(String which) {
            return switch (which) {
                case "price" -> priceLoads.get();
                case "quote" -> quoteLoads.get();
                default -> stockLoads.get();
            };
        }

        @Cacheable("prices")
        public String price(String sku) {
            return sku + "@" + (100 + priceLoads.incrementAndGet());
        }

        @CachePut(cacheNames = "prices", key = "#sku")
        public String reprice(String sku, String price) {
            return price;
        }

        @CacheEvict("prices")
        public void drop(String sku) {
        }

        @CacheEvict(cacheNames = "prices", allEntries = true)
        public void dropAll() {
        }

        @Cacheable("quotes")
        public String quote(String symbol) {
            return symbol + "#" + quoteLoads.incrementAndGet();
        }

        @Cacheable("profiles")
        public String profile(String user) {
            return "profile:" + user;
        }

        @Cacheable(cacheNames = "stock", cacheManager = "lockingCacheManager", sync = true)
        public Integer stock(String sku) {
            stockLoads.incrementAndGet();
            return 7;
        }

        @CacheEvict(cacheNames = "stock", cacheManager = "lockingCacheManager", allEntries = true)
        public void clearStock() {
        }
    }

    // --- Spring Data Redis repositories.

    @RedisHash("people")
    public static class Person {
        @Id
        public String id;
        public String name;
        @Indexed
        public String city;
        @TimeToLive
        public Long ttl;

        public Person() {
        }

        Person(String id, String name, String city, Long ttl) {
            this.id = id;
            this.name = name;
            this.city = city;
            this.ttl = ttl;
        }
    }

    public interface People extends CrudRepository<Person, String> {
        List<Person> findByCity(String city);
    }

    static Set<String> ids(List<Person> people) {
        Set<String> out = new java.util.TreeSet<>();
        people.forEach(p -> out.add(p.id));
        return out;
    }
}
