//! Redis commands from SQL: `redis.exec` and `redis.pipeline`.
//!
//! Anything that can call a SQL function can send Redis commands: PostgREST
//! (`POST /rpc/...`, so a Supabase-style Data API is a Redis REST API), a
//! trigger, a migration, `psql`. The commands run in the calling backend,
//! with no hop to a worker:
//!
//! - a database in memory is served from shared memory exactly as a worker's
//!   dispatcher serves it: the same database locks (`dblock`), the same
//!   engine, the same eviction and expiry;
//! - a logged database runs on the SQL path inside the caller's transaction,
//!   each command in a subtransaction of its own. Its writes commit, or roll
//!   back, with everything else the caller does.
//!
//! # What differs from a connection
//!
//! - **Memory writes are not transactional.** Shared memory has no rollback:
//!   a `SET` on a memory database stays if the caller's transaction aborts,
//!   as it would on a connection.
//! - **Logged writes are published at commit.** The WATCHes a write breaks and
//!   the tracking invalidations it sends go out when the caller's transaction
//!   commits (`Writes`), not when the command runs: sent earlier, a client that
//!   WATCHed in between would read the old value, never see it change, and
//!   EXEC on it. An abort sends nothing. A transaction that wrote a logged
//!   database cannot be `PREPARE`d: its commit would run in another session.
//! - **Connection-only commands are refused**: blocking commands, pub/sub,
//!   `MULTI`/`WATCH`, scripts, admin and connection commands, `SELECT` (the
//!   database is an argument).
//! - **Who may call is PostgreSQL's `GRANT`**, not Redis's ACL. The functions
//!   are revoked from `PUBLIC` when the extension is created; grant them, or
//!   better a narrower `SECURITY DEFINER` function over them, to the roles
//!   that need them.
//!
//! # Lock order
//!
//! A worker never waits for a database lock while it holds a row lock
//! (`dblock`'s module comment). A backend can be asked to: its transaction may
//! already hold rows when it calls `redis.exec`. So a backend never blocks on
//! a database lock. It tries, backs off and tries again, and after
//! `LOCK_WAIT` raises `BUSY`. A cycle with a worker's `EXEC` or script becomes
//! an error PostgreSQL can report, not a hang it cannot see.

use std::cell::{Cell, RefCell};
use std::time::{Duration, Instant};

use pgrx::JsonB;
use pgrx::prelude::*;
use serde_json::{Map, Value as Json};

use crate::commands::{Command, NUM_DBS, Response, Value};
use crate::worker::Writes;

/// How long a call waits for a database a script or `EXEC` holds exclusive.
const LOCK_WAIT: Duration = Duration::from_secs(2);

/// What a write in a read-only transaction answers: Redis's reply on a
/// replica, which clients already know.
const READONLY: &str = "READONLY You can't write against a read only replica.";

/// What a call that cannot get its database answers.
pub(crate) const BUSY: &str = "BUSY a script or transaction holds the database; try again";

// ─────────────────────────────── functions ──────────────────────────────────

/// One Redis command, its arguments as text: `redis.exec(ARRAY['SET','k','v'])`
/// on database 0, or `redis.exec(ARRAY['GET','k'], 8)` on another. The reply
/// as JSON: a string, a number, an array, an object for a map, `null` for nil.
/// Bytes that are not UTF-8 come back as `{"base64": "..."}`. A Redis error is
/// raised as an ERROR, which rolls back what the transaction wrote to logged
/// databases.
#[pg_extern(schema = "redis", name = "exec", parallel_unsafe)]
fn exec(command: Vec<Option<String>>, db: default!(i32, 0)) -> JsonB {
    let parts = command
        .into_iter()
        .map(|a| a.unwrap_or_default().into_bytes())
        .collect();
    exec_parts(parts, db)
}

/// The same, binary-safe: the arguments as `bytea`.
#[pg_extern(schema = "redis", name = "exec", parallel_unsafe)]
fn exec_bytes(command: pgrx::Array<'_, &[u8]>, db: default!(i32, 0)) -> JsonB {
    let parts = command
        .iter()
        .map(|a| a.map(<[u8]>::to_vec).unwrap_or_default())
        .collect();
    exec_parts(parts, db)
}

fn exec_parts(parts: Vec<Vec<u8>>, db: i32) -> JsonB {
    let db = db_arg(db);
    let line = parse(parts).unwrap_or_else(|e| pgrx::error!("{e}"));
    match run(vec![line], db).pop() {
        Some(Response::Error(e)) => pgrx::error!("{e}"),
        Some(r) => JsonB(to_json(r.into_value())),
        None => JsonB(Json::Null),
    }
}

/// Several commands in one call: `[["SET","k","v"],["GET","k"]]`, each an
/// array of strings or numbers. One database lock and one round trip for all
/// of them. Each reply is `{"result": ...}` or `{"error": "..."}`, in order, as
/// Upstash's REST pipeline answers. A pipeline is not a transaction: one
/// command's error does not undo another's write, and another client's
/// command may run between two of them.
#[pg_extern(schema = "redis", name = "pipeline", parallel_unsafe)]
fn pipeline(commands: JsonB, db: default!(i32, 0)) -> JsonB {
    let db = db_arg(db);
    let Json::Array(lines) = commands.0 else {
        pgrx::error!("redis.pipeline takes a JSON array of commands");
    };
    // A line that does not parse answers its error in place; the rest run.
    let mut errors: Vec<Option<String>> = Vec::with_capacity(lines.len());
    let mut good = Vec::with_capacity(lines.len());
    for line in &lines {
        match json_parts(line).and_then(parse) {
            Ok(l) => {
                good.push(l);
                errors.push(None);
            }
            Err(e) => errors.push(Some(e)),
        }
    }
    let mut replies = run(good, db).into_iter();
    let out = errors
        .into_iter()
        .map(|e| {
            let r = match e {
                Some(e) => Response::Error(e),
                None => replies.next().unwrap_or(Response::Null),
            };
            let mut m = Map::with_capacity(1);
            match r {
                Response::Error(e) => m.insert("error".into(), Json::String(e)),
                r => m.insert("result".into(), to_json(r.into_value())),
            };
            Json::Object(m)
        })
        .collect();
    JsonB(Json::Array(out))
}

pgrx::extension_sql!(
    r#"
REVOKE EXECUTE ON FUNCTION redis.exec(text[], integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION redis.exec(bytea[], integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION redis.pipeline(jsonb, integer) FROM PUBLIC;
"#,
    name = "sqlapi_privileges",
    requires = [exec, exec_bytes, pipeline]
);

// ─────────────────────────────── parsing ────────────────────────────────────

/// A command as parsed, with the line it came from (stats, access times).
struct Line {
    cmd: Command,
    parts: Vec<Vec<u8>>,
}

fn db_arg(db: i32) -> u8 {
    u8::try_from(db)
        .ok()
        .filter(|d| (*d as usize) < NUM_DBS)
        .unwrap_or_else(|| pgrx::error!("ERR DB index is out of range"))
}

fn json_parts(line: &Json) -> Result<Vec<Vec<u8>>, String> {
    let Json::Array(args) = line else {
        return Err("ERR each command is an array of arguments".into());
    };
    args.iter()
        .map(|a| match a {
            Json::String(s) => Ok(s.as_bytes().to_vec()),
            Json::Number(n) => Ok(n.to_string().into_bytes()),
            _ => Err("ERR each argument is a string or a number".into()),
        })
        .collect()
}

/// Parse, refusing what needs a connection.
fn parse(parts: Vec<Vec<u8>>) -> Result<Line, String> {
    let cmd = Command::parse(&parts).map_err(|e| {
        if e.split(' ').next().is_some_and(is_error_code) {
            e
        } else {
            format!("ERR {e}")
        }
    })?;
    if connection_only(&cmd) {
        let name = String::from_utf8_lossy(&parts[0]).to_uppercase();
        return Err(format!(
            "ERR {name} needs a Redis connection and cannot be run from SQL"
        ));
    }
    Ok(Line { cmd, parts })
}

/// Whether `word` is a Redis error code: `ERR`, `WRONGTYPE`, `NOSCRIPT`...
fn is_error_code(word: &str) -> bool {
    !word.is_empty() && word.bytes().all(|b| b.is_ascii_uppercase())
}

fn connection_only(cmd: &Command) -> bool {
    matches!(
        cmd,
        Command::Select { .. }
            | Command::Auth { .. }
            | Command::Hello { .. }
            | Command::Quit
            | Command::Reset
            | Command::Monitor
            | Command::Multi
            | Command::Exec
            | Command::Discard
            | Command::Watch { .. }
            | Command::Unwatch
            | Command::Subscribe { .. }
            | Command::PSubscribe { .. }
            | Command::SSubscribe { .. }
            | Command::Unsubscribe { .. }
            | Command::Block(_)
            | Command::BlockTry { .. }
            | Command::Script(_)
            | Command::Admin(_)
            | Command::Publish { .. }
            | Command::TablePublish { .. }
            | Command::PubSubChannels { .. }
            | Command::PubSubNumSub { .. }
            | Command::PubSubNumPat
    )
}

// ─────────────────────────────── running ────────────────────────────────────

/// Whether `db` is served from shared memory for `cmd`.
fn on_mem(cmd: &Command, db: u8) -> bool {
    crate::storage::slot(db).is_some() && !cmd.needs_sql()
}

/// Run a call's commands, in order, on database `db`, holding the databases
/// they need for the whole call.
fn run(lines: Vec<Line>, db: u8) -> Vec<Response> {
    if lines.is_empty() {
        return Vec::new();
    }
    if crate::db_locks().is_none() {
        pgrx::error!("pg_redis: redis.exec needs pg_redis in shared_preload_libraries");
    }
    // From inside a pg_redis command (a trigger on a table a worker writes,
    // a routed PUBLISH): the databases are already held, by this process, and
    // shared memory may be too.
    if crate::dblock::holding() {
        pgrx::error!("pg_redis: redis.exec cannot be called from inside a Redis command");
    }
    if lines.iter().any(|l| !on_mem(&l.cmd, db)) && !in_served_database() {
        pgrx::error!(
            "pg_redis: database {db} is logged, and its tables are in the database \
             redis.database names; call redis.exec there"
        );
    }
    // A FATAL exit (pg_terminate_backend) mid-command must not leave a
    // database lock held: released on the way out, as a worker's are.
    crate::pg::before_exit(crate::dblock::release_held);

    let mut cmds: Vec<(Command, u8)> = Vec::with_capacity(lines.len());
    let mut parts: Vec<Vec<Vec<u8>>> = Vec::with_capacity(lines.len());
    for l in lines {
        cmds.push((l.cmd, db));
        parts.push(l.parts);
    }

    let held = hold(crate::dblock::plan_batch(&cmds));
    crate::tracking::set_origin(0);
    let exists = |d: u8, k: &[u8]| -> bool {
        let probe = Command::Exists {
            keys: vec![k.to_vec()],
        };
        let r = if on_mem(&probe, d) {
            probe.execute_mem(d)
        } else {
            Spi::connect_mut(|c| probe.execute(c, d))
        };
        matches!(r, Response::Integer(n) if n > 0)
    };
    let mut responses = Vec::with_capacity(cmds.len());
    let mut untouched = Vec::with_capacity(cmds.len());
    let mut tallies = Vec::new();
    let read_only = crate::pg::read_only_transaction();
    for ((cmd, db), line) in cmds.iter().zip(&parts) {
        // A read-only transaction writes nothing, in memory either: a
        // standby's memory databases are its own, and a caller that asked
        // for read-only meant it. Answered as Redis answers on a replica.
        if read_only && crate::scripting::flagged(line, "write") {
            responses.push(Response::Error(READONLY.to_string()));
            untouched.push(Vec::new());
            continue;
        }
        let started = Instant::now();
        let _now = crate::server::freeze_time();
        let lazy = crate::lazyfree::before(cmd, *db, &mut |d, c| {
            if on_mem(&c, d) {
                c.execute_mem(d)
            } else {
                Spi::connect_mut(|client| c.execute(client, d))
            }
        });
        let before = crate::notify::before(cmd, *db, &mut |d, k| exists(d, k));
        let r = if on_mem(cmd, *db) {
            cmd.execute_mem(*db)
        } else {
            Spi::connect_mut(|c| crate::worker::in_subtransaction(|| cmd.execute(c, *db)))
        };
        crate::notify::after(before, cmd, *db, &r, &mut |d, k| exists(d, k));
        crate::lazyfree::after(lazy, &r);
        if let Some(l) = crate::keystats::lookups(line) {
            tallies.push(crate::keystats::tally(*db, &l, &r, &mut |d, keys| {
                keys.iter().map(|k| exists(d, k)).collect()
            }));
        }
        untouched.push(crate::notify::take_untouched());
        count(line, *db, &r, started);
        responses.push(r);
    }
    drop(held);
    crate::keystats::apply_all(tallies);

    // Memory writes are there for everyone now; logged ones once this
    // transaction commits.
    let origins = vec![0; cmds.len()];
    let (mem, sql): (Vec<usize>, Vec<usize>) =
        (0..cmds.len()).partition(|&i| on_mem(&cmds[i].0, cmds[i].1));
    let pick = |at: &[usize]| {
        let mut w = Writes::default();
        for &i in at {
            w.append(crate::worker::writes_of(
                &cmds[i..=i],
                &responses[i..=i],
                &untouched[i..=i],
                &origins[i..=i],
            ));
        }
        w
    };
    pick(&mem).publish();
    let at_commit = pick(&sql);
    if !at_commit.is_empty() {
        publish_at_commit(at_commit);
    }
    responses
}

/// The command's line in `INFO commandstats`, and its keys' access times on
/// a logged database, as a connection's command counts.
fn count(line: &[Vec<u8>], db: u8, r: &Response, started: Instant) {
    let usec = started.elapsed().as_micros() as u64;
    if let Some(i) = crate::worker::stat_index(&crate::worker::stat_name(line)) {
        crate::server::count_command(i, usec, matches!(r, Response::Error(_)), false);
    }
    crate::access::after_command(db, line, false);
}

/// Take `plan`'s database locks without ever blocking on them; see the module
/// comment.
fn hold(plan: crate::dblock::Plan) -> crate::dblock::Held {
    let deadline = Instant::now() + LOCK_WAIT;
    let mut nap = Duration::from_micros(10);
    loop {
        if let Some(h) = crate::dblock::try_hold(plan) {
            return h;
        }
        if Instant::now() >= deadline {
            pgrx::error!("{BUSY}");
        }
        pgrx::check_for_interrupts!();
        std::thread::sleep(nap);
        nap = (nap * 2).min(Duration::from_millis(2));
    }
}

thread_local! {
    /// What this transaction wrote to logged databases, published when it
    /// commits.
    static AT_COMMIT: RefCell<Option<Writes>> = const { RefCell::new(None) };
    /// Whether this backend is connected to the database the workers serve:
    /// worked out once, it cannot change.
    static SERVED: Cell<Option<bool>> = const { Cell::new(None) };
}

fn publish_at_commit(w: Writes) {
    let first = AT_COMMIT.with_borrow_mut(|p| match p {
        Some(held) => {
            held.append(w);
            false
        }
        None => {
            *p = Some(w);
            true
        }
    });
    if !first {
        return;
    }
    use pgrx::{PgXactCallbackEvent, register_xact_callback};
    register_xact_callback(PgXactCallbackEvent::Commit, || {
        // After the commit: nothing here may raise. Publishing is atomics in
        // shared memory and messages into its queues.
        if let Some(w) = AT_COMMIT.with_borrow_mut(Option::take) {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| w.publish()));
        }
    });
    register_xact_callback(PgXactCallbackEvent::Abort, || {
        AT_COMMIT.with_borrow_mut(|p| *p = None);
    });
    register_xact_callback(PgXactCallbackEvent::PrePrepare, || {
        if AT_COMMIT.with_borrow_mut(Option::take).is_some() {
            pgrx::error!(
                "pg_redis: cannot PREPARE a transaction that wrote a logged Redis database"
            );
        }
    });
}

/// Whether this backend is in the database whose tables hold the logged
/// databases (`redis.database`).
fn in_served_database() -> bool {
    if let Some(v) = SERVED.get() {
        return v;
    }
    let want = crate::DATABASE
        .get()
        .as_deref()
        .and_then(|s| s.to_str().ok())
        .unwrap_or("postgres")
        .to_string();
    let v =
        Spi::get_one_with_args::<bool>("SELECT current_database() = $1", &[want.as_str().into()])
            .ok()
            .flatten()
            .unwrap_or(false);
    SERVED.set(Some(v));
    v
}

// ─────────────────────────────── replies ────────────────────────────────────

/// A reply as JSON. Bytes that are not UTF-8 are `{"base64": "..."}`, as
/// `redis.keys` gives them.
fn to_json(v: Value) -> Json {
    match v {
        Value::Nil | Value::NilArray => Json::Null,
        Value::Int(n) => Json::from(n),
        Value::Bulk(b) => bytes(b),
        Value::Simple(s) | Value::Verbatim(s) | Value::BigNum(s) => Json::String(s),
        Value::Error(e) | Value::CountedError(e) => {
            let mut m = Map::with_capacity(1);
            m.insert("error".into(), Json::String(e));
            Json::Object(m)
        }
        Value::Array(items) | Value::Set(items) => {
            Json::Array(items.into_iter().map(to_json).collect())
        }
        Value::Map(pairs) => {
            let named = pairs.iter().all(|(k, _)| match k {
                Value::Bulk(b) => std::str::from_utf8(b).is_ok(),
                Value::Simple(_) => true,
                _ => false,
            });
            if named {
                let mut m = Map::with_capacity(pairs.len());
                for (k, v) in pairs {
                    let k = match k {
                        Value::Bulk(b) => String::from_utf8(b).unwrap_or_default(),
                        Value::Simple(s) => s,
                        _ => String::new(),
                    };
                    m.insert(k, to_json(v));
                }
                Json::Object(m)
            } else {
                Json::Array(
                    pairs
                        .into_iter()
                        .map(|(k, v)| Json::Array(vec![to_json(k), to_json(v)]))
                        .collect(),
                )
            }
        }
        Value::Double(d) => serde_json::Number::from_f64(d)
            .map(Json::Number)
            .unwrap_or_else(|| Json::String(d.to_string())),
        Value::Bool(b) => Json::Bool(b),
        Value::Attributed(_, v) | Value::Pushed(_, v) => to_json(*v),
    }
}

fn bytes(b: Vec<u8>) -> Json {
    match String::from_utf8(b) {
        Ok(s) => Json::String(s),
        Err(e) => {
            let mut m = Map::with_capacity(1);
            m.insert("base64".into(), Json::String(base64(e.as_bytes())));
            Json::Object(m)
        }
    }
}

fn base64(input: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (b[0] as u32) << 16 | (b[1] as u32) << 8 | b[2] as u32;
        out.push(T[(n >> 18) as usize & 63] as char);
        out.push(T[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            T[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            T[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

#[cfg(test)]
mod unit {
    use super::*;

    #[test]
    fn base64_matches_the_rfc_4648_vectors() {
        for (i, o) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64(i.as_bytes()), o);
        }
    }

    #[test]
    fn replies_map_to_json() {
        assert_eq!(to_json(Value::Nil), Json::Null);
        assert_eq!(to_json(Value::Int(-3)), serde_json::json!(-3));
        assert_eq!(
            to_json(Value::Bulk(b"hi".to_vec())),
            serde_json::json!("hi")
        );
        assert_eq!(
            to_json(Value::Bulk(vec![0xff, 0x00])),
            serde_json::json!({"base64": "/wA="})
        );
        assert_eq!(
            to_json(Value::Array(vec![Value::Int(1), Value::Nil])),
            serde_json::json!([1, null])
        );
        assert_eq!(
            to_json(Value::Map(vec![(
                Value::Bulk(b"a".to_vec()),
                Value::Int(1)
            )])),
            serde_json::json!({"a": 1})
        );
        // A map whose keys are not all text stays a list of pairs.
        assert_eq!(
            to_json(Value::Map(vec![(Value::Int(1), Value::Int(2))])),
            serde_json::json!([[1, 2]])
        );
        assert_eq!(to_json(Value::Double(f64::NAN)), serde_json::json!("NaN"));
    }

    #[test]
    fn pipeline_lines_take_strings_and_numbers_only() {
        assert_eq!(
            json_parts(&serde_json::json!(["SET", "k", 1.5])).unwrap(),
            vec![b"SET".to_vec(), b"k".to_vec(), b"1.5".to_vec()]
        );
        assert!(json_parts(&serde_json::json!(["SET", "k", null])).is_err());
        assert!(json_parts(&serde_json::json!("GET k")).is_err());
    }

    #[test]
    fn connection_commands_are_refused() {
        let refuse = |line: &[&str]| {
            parse(line.iter().map(|a| a.as_bytes().to_vec()).collect())
                .err()
                .unwrap_or_default()
        };
        for line in [
            &["SELECT", "1"][..],
            &["MULTI"],
            &["WATCH", "k"],
            &["SUBSCRIBE", "c"],
            &["BLPOP", "l", "0"],
            &["EVAL", "return 1", "0"],
            &["PUBLISH", "c", "m"],
            &["CONFIG", "GET", "maxmemory"],
        ] {
            assert!(
                refuse(line).contains("needs a Redis connection"),
                "{line:?} was let through: {:?}",
                refuse(line)
            );
        }
        assert!(parse(vec![b"GET".to_vec(), b"k".to_vec()]).is_ok());
        assert!(refuse(&["NOPE"]).starts_with("ERR "));
    }
}

/// Treat this backend as connected to `redis.database`: the pgrx tests run in
/// their own database, which the workers do not serve.
#[cfg(any(test, feature = "pg_test"))]
pub(crate) fn serve_here() {
    SERVED.set(Some(true));
}

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    use pgrx::prelude::*;

    fn exec(args: &str, db: i32) -> String {
        super::serve_here();
        Spi::get_one::<String>(&format!("SELECT redis.exec(ARRAY[{args}], {db})::text"))
            .unwrap()
            .unwrap_or_default()
    }

    #[pg_test]
    fn exec_answers_every_reply_shape_on_both_halves() {
        for db in [5, 13] {
            exec("'DEL','t:s','t:l','t:h','t:n'", db);
            assert_eq!(exec("'SET','t:s','v'", db), r#""OK""#);
            assert_eq!(exec("'GET','t:s'", db), r#""v""#);
            assert_eq!(exec("'GET','t:none'", db), "null");
            assert_eq!(exec("'INCRBY','t:n','5'", db), "5");
            assert_eq!(exec("'RPUSH','t:l','a','b'", db), "2");
            assert_eq!(exec("'LRANGE','t:l','0','-1'", db), r#"["a", "b"]"#);
            assert_eq!(exec("'HSET','t:h','f','1'", db), "1");
            assert_eq!(exec("'HMGET','t:h','f','g'", db), r#"["1", null]"#);
            assert_eq!(exec("'EXISTS','t:s','t:l','t:none'", db), "2");
            exec("'DEL','t:s','t:l','t:h','t:n'", db);
        }
    }

    #[pg_test]
    fn bytes_are_kept_exactly() {
        super::serve_here();
        Spi::run(r"SELECT redis.exec(ARRAY['SET'::bytea, 't:b', '\xff00'], 5)").unwrap();
        assert_eq!(exec("'GET','t:b'", 5), r#"{"base64": "/wA="}"#);
        assert_eq!(exec("'STRLEN','t:b'", 5), "2");
        exec("'DEL','t:b'", 5);
    }

    #[pg_test(error = "WRONGTYPE Operation against a key holding the wrong kind of value")]
    fn a_redis_error_raises() {
        exec("'SET','t:w','x'", 5);
        exec("'LPUSH','t:w','a'", 5);
    }

    #[pg_test(error = "ERR SELECT needs a Redis connection and cannot be run from SQL")]
    fn select_is_refused() {
        exec("'SELECT','1'", 5);
    }

    #[pg_test(error = "ERR DB index is out of range")]
    fn a_database_out_of_range_is_refused() {
        exec("'GET','k'", 16);
    }

    #[pg_test]
    fn a_pipeline_keeps_going_past_an_error() {
        super::serve_here();
        let r = Spi::get_one::<String>(
            r#"SELECT redis.pipeline('[["SET","t:p","1"],["LPUSH","t:p","x"],["INCR","t:p"],[]]', 13)::text"#,
        )
        .unwrap()
        .unwrap();
        let v: serde_json::Value = serde_json::from_str(&r).unwrap();
        assert_eq!(v[0], serde_json::json!({"result": "OK"}));
        assert!(v[1]["error"].as_str().unwrap().starts_with("WRONGTYPE"));
        assert_eq!(v[2], serde_json::json!({"result": 2}));
        assert!(v[3]["error"].as_str().unwrap().starts_with("ERR"));
        exec("'DEL','t:p'", 13);
    }

    /// A logged write is part of the caller's transaction; a memory write is
    /// not, as on a connection.
    #[pg_test]
    fn a_rollback_undoes_a_logged_write_and_not_a_memory_write() {
        super::serve_here();
        exec("'DEL','t:rb'", 5);
        exec("'DEL','t:rb'", 13);
        Spi::run(
            "DO $$ BEGIN \
               PERFORM redis.exec(ARRAY['SET','t:rb','x'], 5); \
               PERFORM redis.exec(ARRAY['SET','t:rb','x'], 13); \
               RAISE EXCEPTION 'undo'; \
             EXCEPTION WHEN raise_exception THEN NULL; END $$",
        )
        .unwrap();
        assert_eq!(exec("'GET','t:rb'", 5), r#""x""#);
        assert_eq!(exec("'GET','t:rb'", 13), "null");
        exec("'DEL','t:rb'", 5);
    }

    /// A read-only transaction reads both halves and writes neither, as a
    /// replica answers.
    #[pg_test]
    fn a_read_only_transaction_reads_and_refuses_writes() {
        exec("'SET','t:ro','v'", 5);
        exec("'SET','t:ro','v'", 13);
        Spi::run("SET TRANSACTION READ ONLY").unwrap();
        for db in [5, 13] {
            let r = Spi::get_one::<String>(&format!(
                r#"SELECT redis.pipeline('[["GET","t:ro"],["SET","t:ro","w"],["DEL","t:ro"]]', {db})::text"#
            ))
            .unwrap()
            .unwrap();
            let v: serde_json::Value = serde_json::from_str(&r).unwrap();
            assert_eq!(v[0], serde_json::json!({"result": "v"}), "db {db}");
            assert_eq!(
                v[1],
                serde_json::json!({"error": super::READONLY}),
                "db {db}"
            );
            assert_eq!(
                v[2],
                serde_json::json!({"error": super::READONLY}),
                "db {db}"
            );
        }
    }

    /// The rows a logged write leaves are the ones SQL reads.
    #[pg_test]
    fn a_logged_write_is_in_the_tables() {
        exec("'SET','t:row','seen'", 13);
        assert_eq!(
            Spi::get_one::<String>(
                "SELECT value FROM redis.strings WHERE db = 13 AND key = 't:row'"
            )
            .unwrap()
            .as_deref(),
            Some("seen")
        );
        exec("'DEL','t:row'", 13);
    }

    /// From inside a held run, as a trigger on a table a worker writes would
    /// be, the call is refused rather than taking the locks a second time.
    #[pg_test(error = "pg_redis: redis.exec cannot be called from inside a Redis command")]
    fn a_call_from_inside_a_run_is_refused() {
        let _held = crate::dblock::hold(crate::dblock::Plan::shared(crate::dblock::bit(5)));
        exec("'GET','k'", 5);
    }

    /// A database another client holds exclusive is waited for, never
    /// blocked on, and BUSY once the wait runs out.
    #[pg_test(error = "BUSY a script or transaction holds the database; try again")]
    fn a_database_held_exclusive_answers_busy() {
        // Database 4, which no other test here uses; still retried, since the
        // tests run in parallel and a worker's sweep holds each database
        // shared for a moment now and then.
        let locks = crate::db_locks().unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !locks.lock(4).try_exclusive() {
            assert!(
                std::time::Instant::now() < deadline,
                "database 4 stayed held"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        struct Unlock;
        impl Drop for Unlock {
            fn drop(&mut self) {
                crate::db_locks().unwrap().lock(4).unlock_exclusive();
            }
        }
        let _unlock = Unlock;
        exec("'GET','k'", 4);
    }
}
