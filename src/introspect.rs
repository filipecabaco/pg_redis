//! Where the memory goes, from SQL: `redis.memory_top_keys`,
//! `redis.memory_by_prefix`, and INFO as JSON with `redis.info`.
//!
//! A memory database is read as `redis.memory_entries` reads it: a page of
//! keys at a time under the database's lock, so the result is not one atomic
//! snapshot, as SCAN's is not, and a key past its deadline is skipped. Unlike
//! `memory_entries` nothing but key names leaves the lock: each key is sized
//! in place (`memdb::Db::measure_page`), with the estimate `MEMORY USAGE`
//! answers (`commands::memory_usage`), so the two always agree.
//!
//! The memory functions read every key of a database, and INFO describes the
//! whole server, so none is granted to `PUBLIC`: grant them to the roles that
//! monitor the server.

use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashMap};

use pgrx::JsonB;
use pgrx::prelude::*;
use serde_json::{Map, Value as Json};

use crate::commands::{Command, Response};
use crate::memdb::Measured;

/// Keys sized per hold of a database's lock: what `redis.memory_entries`
/// reads per page.
const PAGE: usize = 256;

/// The `n` largest live keys of memory database `db`, largest first, ties by
/// key. `bytes` is what `MEMORY USAGE` answers for the key; `elements` a
/// string's length, a collection's members or fields, a stream's entries;
/// `expires_at_us` its deadline in microseconds since the epoch. Only `n`
/// keys are kept while the database is read. Empty for a database that is
/// not in memory.
// The columns' names are part of the type, for pgrx to read: an alias
// would lose them.
#[allow(clippy::type_complexity)]
#[pg_extern(schema = "redis")]
fn memory_top_keys(
    db: i32,
    n: default!(i32, 20),
) -> TableIterator<
    'static,
    (
        name!(key, Vec<u8>),
        name!(kind, String),
        name!(bytes, i64),
        name!(elements, i64),
        name!(expires_at_us, Option<i64>),
    ),
> {
    let Ok(n) = usize::try_from(n) else {
        error!("n must not be negative");
    };
    let mut top = Top::new(n);
    measure_each(db, |m| top.offer(m));
    TableIterator::new(top.into_sorted().into_iter().map(|m| {
        (
            m.key,
            m.kind.name().to_string(),
            m.bytes,
            m.elements as i64,
            (m.deadline != 0).then_some(m.deadline),
        )
    }))
}

/// The live keys of memory database `db` grouped by prefix, the groups that
/// take the most first: how many keys each has and the `MEMORY USAGE` of all
/// of them. See [`prefix_of`] for what a key's prefix is. Empty for a
/// database that is not in memory.
#[pg_extern(schema = "redis")]
fn memory_by_prefix(
    db: i32,
    separator: default!(&str, "':'"),
    depth: default!(i32, 1),
) -> TableIterator<'static, (name!(prefix, Vec<u8>), name!(keys, i64), name!(bytes, i64))> {
    if separator.is_empty() {
        error!("separator must not be empty");
    }
    let Some(depth) = usize::try_from(depth).ok().filter(|d| *d > 0) else {
        error!("depth must be at least 1");
    };
    let sep = separator.as_bytes();
    let mut groups: HashMap<Vec<u8>, (i64, i64)> = HashMap::new();
    measure_each(db, |m| {
        let prefix = prefix_of(&m.key, sep, depth);
        // Looked up by slice first: most keys join a group already there,
        // and need not copy their prefix to find it.
        if let Some(g) = groups.get_mut(prefix) {
            g.0 += 1;
            g.1 += m.bytes;
        } else {
            groups.insert(prefix.to_vec(), (1, m.bytes));
        }
    });
    let mut rows: Vec<_> = groups.into_iter().collect();
    rows.sort_by(|(pa, (_, ba)), (pb, (_, bb))| bb.cmp(ba).then_with(|| pa.cmp(pb)));
    TableIterator::new(rows.into_iter().map(|(p, (keys, bytes))| (p, keys, bytes)))
}

/// INFO, as `INFO [section]` answers it over RESP, parsed into
/// `{"memory": {"used_memory": 1024, ...}, ...}` (see [`parse_info`]).
/// `section` takes what INFO takes — a section, `all`, `everything`, or
/// several separated by spaces — and NULL is INFO's default sections.
#[pg_extern(schema = "redis")]
fn info(section: default!(Option<&str>, "NULL")) -> JsonB {
    let mut argv = vec![b"INFO".to_vec()];
    argv.extend(
        section
            .unwrap_or_default()
            .split_whitespace()
            .map(|s| s.as_bytes().to_vec()),
    );
    let cmd = Command::parse(argv).unwrap_or_else(|e| error!("{e}"));
    // INFO's own generator, as a connection's dispatcher runs it; the
    // keyspace section counts every database's keys the way it does there.
    match Spi::connect_mut(|c| cmd.execute(c, 0)) {
        Response::BulkString(text) => JsonB(parse_info(&String::from_utf8_lossy(&text))),
        Response::Error(e) => error!("{e}"),
        _ => JsonB(Json::Object(Map::new())),
    }
}

pgrx::extension_sql!(
    r#"
REVOKE EXECUTE ON FUNCTION redis.memory_top_keys(integer, integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION redis.memory_by_prefix(integer, text, integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION redis.info(text) FROM PUBLIC;
"#,
    name = "introspect_privileges",
    requires = [memory_top_keys, memory_by_prefix, info]
);

/// Every live key of memory database `db`, sized, a page at a time under its
/// lock; none when `db` is not in memory.
fn measure_each(db: i32, mut visit: impl FnMut(Measured)) {
    let Some(slot) = crate::memory_slot(db) else {
        return;
    };
    let mut at = 0;
    loop {
        let (next, page) =
            crate::shm::with_db(slot, |m| m.measure_page(at, PAGE)).unwrap_or_else(|f| {
                error!("pg_redis: could not read database {db} from shared memory: {f:?}")
            });
        page.into_iter().for_each(&mut visit);
        if next == 0 {
            return;
        }
        at = next;
        // Between pages, with no lock held: a large database can be
        // cancelled.
        pgrx::check_for_interrupts!();
    }
}

/// A key as `memory_top_keys` ranks it: more bytes first, then the smaller
/// key, so equal sizes come out in a stable order.
struct Ranked(Measured);

impl Ranked {
    fn rank(&self) -> (i64, Reverse<&[u8]>) {
        (self.0.bytes, Reverse(self.0.key.as_slice()))
    }
}

impl PartialEq for Ranked {
    fn eq(&self, other: &Self) -> bool {
        self.rank() == other.rank()
    }
}

impl Eq for Ranked {}

impl PartialOrd for Ranked {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Ranked {
    fn cmp(&self, other: &Self) -> Ordering {
        self.rank().cmp(&other.rank())
    }
}

/// The `n` highest-ranked keys offered: a heap of at most `n`, its lowest on
/// top, so a key that does not make the cut costs one comparison and the
/// database is never held in full.
struct Top {
    n: usize,
    heap: BinaryHeap<Reverse<Ranked>>,
}

impl Top {
    fn new(n: usize) -> Self {
        Top {
            n,
            heap: BinaryHeap::with_capacity(n.min(4096) + 1),
        }
    }

    fn offer(&mut self, m: Measured) {
        let r = Ranked(m);
        if self.heap.len() < self.n {
            self.heap.push(Reverse(r));
        } else if self.heap.peek().is_some_and(|Reverse(low)| r > *low) {
            self.heap.pop();
            self.heap.push(Reverse(r));
        }
    }

    /// The keys kept, highest first.
    fn into_sorted(self) -> Vec<Measured> {
        // Ascending `Reverse`s are descending ranks.
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|Reverse(Ranked(m))| m)
            .collect()
    }
}

/// The group `memory_by_prefix` puts `key` in: the key up to and including
/// its `depth`-th `sep`, so `user:42:name` is in `user:` at depth 1 and in
/// `user:42:` at depth 2. A key with fewer separators is grouped up to its
/// last one (`user:42` is in `user:` at depth 2 as well), and a key with
/// none is a group of its own, as a key without a namespace stands alone in
/// RedisInsight's tree. The separator is kept so `user:` and a key named
/// `user` stay apart.
pub(crate) fn prefix_of<'k>(key: &'k [u8], sep: &[u8], depth: usize) -> &'k [u8] {
    let mut end = 0;
    for _ in 0..depth {
        match key[end..].windows(sep.len()).position(|w| w == sep) {
            Some(i) => end += i + sep.len(),
            None => break,
        }
    }
    if end == 0 { key } else { &key[..end] }
}

/// INFO's text as JSON, as client libraries parse it (redis-py's
/// `parse_info`): each `# Section` an object under its name in lower case —
/// the name INFO takes for it — each `field:value` line a member of it. A
/// value that is a number becomes a JSON number; one made of `name=value`
/// pairs (`db0:keys=1,expires=0`, a commandstat) an object of them; any
/// other a string.
pub(crate) fn parse_info(text: &str) -> Json {
    let mut out = Map::new();
    let mut section = String::new();
    for line in text.lines() {
        if let Some(title) = line.strip_prefix("# ") {
            section = title.trim().to_lowercase();
            out.entry(section.clone())
                .or_insert_with(|| Json::Object(Map::new()));
            continue;
        }
        let Some((field, value)) = line.split_once(':') else {
            continue;
        };
        if let Json::Object(fields) = out
            .entry(section.clone())
            .or_insert_with(|| Json::Object(Map::new()))
        {
            fields.insert(field.to_string(), info_value(value));
        }
    }
    Json::Object(out)
}

fn info_value(value: &str) -> Json {
    let pairs: Option<Map<String, Json>> = value
        .contains('=')
        .then(|| {
            value
                .split(',')
                .map(|p| {
                    p.split_once('=')
                        .map(|(k, v)| (k.to_string(), info_scalar(v)))
                })
                .collect()
        })
        .flatten();
    pairs.map_or_else(|| info_scalar(value), Json::Object)
}

/// A number when INFO printed one: an integer, or a decimal like a ratio's
/// `1.25`. Spellings INFO does not use for numbers stay text, so a run ID or
/// a replication ID of digits is not turned into one: a leading zero, an
/// exponent, an integer past 64 bits.
fn info_scalar(v: &str) -> Json {
    match serde_json::from_str::<serde_json::Number>(v) {
        Ok(n) if !v.contains(['e', 'E', ' ']) && (n.is_i64() || n.is_u64() || v.contains('.')) => {
            Json::Number(n)
        }
        _ => Json::String(v.to_string()),
    }
}

#[cfg(test)]
mod unit {
    use super::*;
    use crate::memdb::KeyKind;
    use serde_json::json;

    #[test]
    fn a_prefix_is_the_key_up_to_its_depth_th_separator() {
        let p = |k: &str, sep: &str, depth| {
            String::from_utf8(prefix_of(k.as_bytes(), sep.as_bytes(), depth).to_vec()).unwrap()
        };
        assert_eq!(p("user:42:name", ":", 1), "user:");
        assert_eq!(p("user:42:name", ":", 2), "user:42:");
        assert_eq!(p("user:42:name", ":", 3), "user:42:");
        assert_eq!(p("user:42", ":", 2), "user:");
        assert_eq!(p("plain", ":", 1), "plain");
        assert_eq!(p(":lead", ":", 1), ":");
        assert_eq!(p("a::b::c", "::", 2), "a::b::");
        assert_eq!(p("a/b:c", "/", 1), "a/");
    }

    fn key(name: &str, bytes: i64) -> Measured {
        Measured {
            key: name.as_bytes().to_vec(),
            kind: KeyKind::String,
            deadline: 0,
            bytes,
            elements: 1,
        }
    }

    #[test]
    fn top_keeps_the_largest_n_largest_first_ties_by_key() {
        let mut top = Top::new(3);
        for (k, b) in [("a", 5), ("b", 50), ("c", 7), ("d", 50), ("e", 1), ("f", 9)] {
            top.offer(key(k, b));
        }
        let got: Vec<(String, i64)> = top
            .into_sorted()
            .into_iter()
            .map(|m| (String::from_utf8(m.key).unwrap(), m.bytes))
            .collect();
        assert_eq!(got, [("b".into(), 50), ("d".into(), 50), ("f".into(), 9)]);
        let mut none = Top::new(0);
        none.offer(key("a", 1));
        assert!(none.into_sorted().is_empty());
    }

    #[test]
    fn info_parses_into_sections_of_typed_fields() {
        let text = "# Server\r\nredis_version:7.2.5\r\nrun_id:0123456789\r\nexecutable:\r\n\r\n\
                    # Memory\r\nused_memory:1024\r\nmem_fragmentation_ratio:1.25\r\n\
                    allocator_frag_bytes:-3\r\n\r\n\
                    # Keyspace\r\ndb0:keys=2,expires=0,avg_ttl=0\r\n";
        assert_eq!(
            parse_info(text),
            json!({
                "server": {"redis_version": "7.2.5", "run_id": "0123456789", "executable": ""},
                "memory": {
                    "used_memory": 1024,
                    "mem_fragmentation_ratio": 1.25,
                    "allocator_frag_bytes": -3
                },
                "keyspace": {"db0": {"keys": 2, "expires": 0, "avg_ttl": 0}}
            })
        );
        assert_eq!(info_scalar("1e5"), json!("1e5"));
        assert_eq!(
            info_scalar("123456789012345678901234567890"),
            json!("123456789012345678901234567890")
        );
        assert_eq!(info_scalar("1.00M"), json!("1.00M"));
        // A value with `=` that is not all pairs stays text.
        assert_eq!(info_value("a=1,b"), json!("a=1,b"));
    }
}

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    use crate::commands::{Command, Response};
    use pgrx::prelude::*;

    /// A command on a memory database, as a connection's dispatcher runs it.
    fn run(db: u8, args: &[&str]) -> Response {
        let parts: Vec<Vec<u8>> = args.iter().map(|a| a.as_bytes().to_vec()).collect();
        let cmd = Command::parse(parts).unwrap();
        if cmd.needs_sql() {
            Spi::connect_mut(|c| cmd.execute(c, db))
        } else {
            cmd.execute_mem(db)
        }
    }

    /// The largest keys come out largest first, each sized as `MEMORY USAGE`
    /// sizes it, with its type, element count and deadline. Database 7: no
    /// other test writes it.
    #[pg_test]
    fn memory_top_keys_ranks_keys_as_memory_usage_sizes_them() {
        run(7, &["DEL", "top:big", "top:list", "top:small"]);
        let big = "x".repeat(5000);
        run(7, &["SET", "top:big", &big]);
        let items: Vec<String> = (0..200).map(|i| format!("item-{i}")).collect();
        let mut rpush = vec!["RPUSH", "top:list"];
        rpush.extend(items.iter().map(String::as_str));
        run(7, &rpush);
        run(7, &["SET", "top:small", "v", "EX", "100"]);

        let rows: Vec<(Vec<u8>, String, i64, i64)> = Spi::connect(|c| {
            c.select(
                "SELECT key, kind, bytes, elements FROM redis.memory_top_keys(7, 2)",
                None,
                &[],
            )
            .unwrap()
            .map(|r| {
                (
                    r.get::<Vec<u8>>(1).unwrap().unwrap(),
                    r.get::<String>(2).unwrap().unwrap(),
                    r.get::<i64>(3).unwrap().unwrap(),
                    r.get::<i64>(4).unwrap().unwrap(),
                )
            })
            .collect()
        });
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, b"top:big");
        assert_eq!((rows[0].1.as_str(), rows[0].3), ("string", 5000));
        assert_eq!(rows[1].0, b"top:list");
        assert_eq!((rows[1].1.as_str(), rows[1].3), ("list", 200));
        for (key, _, bytes, _) in &rows {
            let key = String::from_utf8(key.clone()).unwrap();
            match run(7, &["MEMORY", "USAGE", &key]) {
                Response::Integer(n) => assert_eq!(*bytes, n, "{key}"),
                other => panic!("MEMORY USAGE {key}: {other:?}"),
            }
        }
        assert_eq!(
            Spi::get_one::<bool>(
                "SELECT expires_at_us > (extract(epoch FROM now()) * 1e6)::bigint \
                 FROM redis.memory_top_keys(7, 1000) WHERE key = 'top:small'"
            )
            .unwrap(),
            Some(true)
        );
        run(7, &["DEL", "top:big", "top:list", "top:small"]);
    }

    #[pg_test]
    fn memory_by_prefix_groups_keys_by_their_namespace() {
        run(7, &["DEL", "pfx:a:1", "pfx:a:2", "pfx:b:1", "pfxsolo"]);
        for k in ["pfx:a:1", "pfx:a:2", "pfx:b:1", "pfxsolo"] {
            run(7, &["SET", k, "v"]);
        }
        let groups = |depth: i32| -> Vec<(String, i64, i64)> {
            Spi::connect(|c| {
                c.select(
                    &format!(
                        "SELECT convert_from(prefix, 'UTF8'), keys, bytes \
                         FROM redis.memory_by_prefix(7, ':', {depth}) \
                         WHERE prefix LIKE 'pfx%' ORDER BY prefix"
                    ),
                    None,
                    &[],
                )
                .unwrap()
                .map(|r| {
                    (
                        r.get::<String>(1).unwrap().unwrap(),
                        r.get::<i64>(2).unwrap().unwrap(),
                        r.get::<i64>(3).unwrap().unwrap(),
                    )
                })
                .collect()
            })
        };
        let usage = |k: &str| match run(7, &["MEMORY", "USAGE", k]) {
            Response::Integer(n) => n,
            other => panic!("MEMORY USAGE {k}: {other:?}"),
        };
        let a = usage("pfx:a:1") + usage("pfx:a:2");
        let b = usage("pfx:b:1");
        assert_eq!(
            groups(1),
            [
                ("pfx:".into(), 3, a + b),
                ("pfxsolo".into(), 1, usage("pfxsolo"))
            ]
        );
        assert_eq!(
            groups(2),
            [
                ("pfx:a:".into(), 2, a),
                ("pfx:b:".into(), 1, b),
                ("pfxsolo".into(), 1, usage("pfxsolo"))
            ]
        );
        run(7, &["DEL", "pfx:a:1", "pfx:a:2", "pfx:b:1", "pfxsolo"]);
    }

    /// A logged database, or one out of range, has no memory to read.
    #[pg_test]
    fn a_database_not_in_memory_reads_as_empty() {
        for db in [8, 99, -1] {
            assert_eq!(
                Spi::get_one::<i64>(&format!(
                    "SELECT (SELECT count(*) FROM redis.memory_top_keys({db})) \
                          + (SELECT count(*) FROM redis.memory_by_prefix({db}))"
                ))
                .unwrap(),
                Some(0),
                "db {db}"
            );
        }
    }

    #[pg_test(error = "depth must be at least 1")]
    fn a_depth_below_one_is_refused() {
        Spi::run("SELECT * FROM redis.memory_by_prefix(7, ':', 0)").unwrap();
    }

    /// INFO as JSON: numbers as numbers, and the allocator holding at least
    /// what was asked of it.
    #[pg_test]
    fn info_is_json_with_the_allocator_fields() {
        run(7, &["SET", "info:k", &"z".repeat(100)]);
        let one = |q: &str| Spi::get_one::<String>(q).unwrap().unwrap_or_default();
        assert_eq!(
            one("SELECT jsonb_typeof(redis.info('memory')->'memory'->'used_memory')"),
            "number"
        );
        assert_eq!(
            Spi::get_one::<bool>(
                "SELECT (m->>'allocator_allocated')::bigint >= (m->>'used_memory')::bigint \
                    AND (m->>'allocator_allocated')::bigint > 0 \
                    AND (m->>'allocator_frag_ratio')::numeric >= 1 \
                    AND m->>'mem_fragmentation_ratio' = m->>'allocator_frag_ratio' \
                 FROM (SELECT redis.info('memory')->'memory' AS m) i"
            )
            .unwrap(),
            Some(true)
        );
        // The default sections, and nothing but them.
        assert_eq!(
            one("SELECT string_agg(k, ',' ORDER BY k) FROM jsonb_object_keys(redis.info()) k"),
            "clients,cluster,cpu,errorstats,keyspace,memory,modules,persistence,replication,server,stats"
        );
        assert_eq!(
            one("SELECT jsonb_typeof(redis.info('keyspace')->'keyspace'->'db7')"),
            "object"
        );
        run(7, &["DEL", "info:k"]);
    }

    #[pg_test]
    fn the_functions_are_not_granted_to_public() {
        for f in [
            "redis.memory_top_keys(int, int)",
            "redis.memory_by_prefix(int, text, int)",
            "redis.info(text)",
            "redis.memory_entries(int)",
            "redis.memory_deadlines(int)",
            "redis.memory_keys(int)",
        ] {
            assert_eq!(
                Spi::get_one::<bool>(&format!(
                    "SELECT has_function_privilege('public', '{f}', 'EXECUTE')"
                ))
                .unwrap(),
                Some(false),
                "{f}"
            );
        }
    }
}
