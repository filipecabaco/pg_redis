//! Hash-field expiration, Redis 7.4's `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`,
//! `HPEXPIREAT`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME` and
//! `HPERSIST`: what the commands read from their line, what they reply, and
//! how a field that passes its deadline goes.
//!
//! A field past its deadline is gone. Nothing reads one: every lookup of a
//! hash removes its due fields first, and the key with them if that empties
//! it (`memdb::Db::lookup` in memory, [`reap_keys`] ahead of a command on the
//! tables), as Redis's `hashTypeExpireIfNeeded` does. The worker's
//! once-a-second expiry cycle removes the rest (`Db::sweep_field_ttls`,
//! [`sweep`]), as `hashTypeDbActiveExpire` does. Either way each hash raises
//! `hexpired`, and `del` when it went, and its fields count in INFO's
//! `expired_subkeys`.
//!
//! In memory a hash's deadlines sit in a box beside its fields, absent until
//! it has one. On the tables a field's deadline is `redis.hash_N.expires_at`,
//! and a bit per database in shared memory says whether any table of it may
//! hold one; while it is clear a command pays nothing for the feature.
#![forbid(unsafe_code)]

use std::sync::atomic::Ordering;

use pgrx::spi::SpiClient;

use crate::commands::{ExpireCond, NUM_DBS, Response};
use crate::memdb::ReapedFields;
use crate::plans::Kept;
use crate::store::{FieldTtl, Out, Store};

/// `HEXPIRE`'s per-field replies.
pub const NO_FIELD: i64 = -2;
pub const NOT_MET: i64 = 0;
pub const SET: i64 = 1;
pub const DELETED: i64 = 2;
/// `HTTL`'s and `HPERSIST`'s.
pub const NO_TTL: i64 = -1;
pub const PERSISTED: i64 = 1;

/// `HFE_MAX_ABS_TIME_MSEC`: the latest deadline a command may set, ms since
/// the epoch — `EB_EXPIRE_TIME_MAX` with two bits kept back.
pub const MAX_AT_MS: i64 = ((1 << 48) - 1) >> 2;

/// Which of the nine commands, by what it does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    /// `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`: in milliseconds or
    /// seconds, a Unix time or a time to live.
    Expire {
        ms: bool,
        at: bool,
    },
    /// `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME`.
    Ttl {
        ms: bool,
        at: bool,
    },
    Persist,
}

impl Op {
    /// The command an upper-case name is, if it is one of the nine.
    pub fn from_name(name: &str) -> Option<Op> {
        Some(match name {
            "HEXPIRE" => Op::Expire {
                ms: false,
                at: false,
            },
            "HPEXPIRE" => Op::Expire {
                ms: true,
                at: false,
            },
            "HEXPIREAT" => Op::Expire {
                ms: false,
                at: true,
            },
            "HPEXPIREAT" => Op::Expire { ms: true, at: true },
            "HTTL" => Op::Ttl {
                ms: false,
                at: false,
            },
            "HPTTL" => Op::Ttl {
                ms: true,
                at: false,
            },
            "HEXPIRETIME" => Op::Ttl {
                ms: false,
                at: true,
            },
            "HPEXPIRETIME" => Op::Ttl { ms: true, at: true },
            "HPERSIST" => Op::Persist,
            _ => return None,
        })
    }

    /// The name as Redis's errors spell it (`c->cmd->fullname`).
    pub fn name(self) -> &'static str {
        match self {
            Op::Expire {
                ms: false,
                at: false,
            } => "hexpire",
            Op::Expire {
                ms: true,
                at: false,
            } => "hpexpire",
            Op::Expire {
                ms: false,
                at: true,
            } => "hexpireat",
            Op::Expire { ms: true, at: true } => "hpexpireat",
            Op::Ttl {
                ms: false,
                at: false,
            } => "httl",
            Op::Ttl {
                ms: true,
                at: false,
            } => "hpttl",
            Op::Ttl {
                ms: false,
                at: true,
            } => "hexpiretime",
            Op::Ttl { ms: true, at: true } => "hpexpiretime",
            Op::Persist => "hpersist",
        }
    }

    /// `HTTL` and its kin only read.
    pub fn writes(self) -> bool {
        !matches!(self, Op::Ttl { .. })
    }

    /// Redis's `denyoom`: the `HEXPIRE` family, not `HPERSIST`.
    pub fn may_grow(self) -> bool {
        matches!(self, Op::Expire { .. })
    }
}

/// An integer as Redis's `string2ll` reads one.
fn integer(arg: &[u8]) -> Option<i64> {
    crate::memdb::parse_stored_int(arg)
}

/// `FIELDS numfields field ...`, starting at `args[at]`.
fn fields<'a>(args: &'a [Vec<u8>], at: usize, count_msg: &str) -> Result<&'a [Vec<u8>], String> {
    if !args
        .get(at)
        .is_some_and(|a| a.eq_ignore_ascii_case(b"FIELDS"))
    {
        return Err(
            "ERR Mandatory argument FIELDS is missing or not at the right position".to_string(),
        );
    }
    let n = args
        .get(at + 1)
        .and_then(|a| integer(a))
        .filter(|n| *n >= 1)
        .ok_or_else(|| format!("ERR {count_msg}"))?;
    let named = &args[(at + 2).min(args.len())..];
    if n as u64 != named.len() as u64 {
        return Err("ERR The `numfields` parameter must match the number of arguments".to_string());
    }
    Ok(named)
}

/// The deadline an `HEXPIRE`-family line asks for, ms since the epoch, as
/// `hexpireGenericCommand` reads and bounds it.
fn deadline(arg: &[u8], ms: bool, at: bool, now_ms: i64, name: &str) -> Result<i64, String> {
    let invalid = || format!("ERR invalid expire time in '{name}' command");
    let mut v =
        integer(arg).ok_or_else(|| "ERR value is not an integer or out of range".to_string())?;
    if v < 0 {
        return Err("ERR invalid expire time, must be >= 0".to_string());
    }
    if !ms {
        if v > MAX_AT_MS / 1000 {
            return Err(invalid());
        }
        v *= 1000;
    }
    let base = if at { 0 } else { now_ms };
    if v > MAX_AT_MS - base {
        return Err(invalid());
    }
    Ok(v + base)
}

/// `NX`, `XX`, `GT` or `LT`, where the condition may stand.
fn condition(arg: Option<&Vec<u8>>) -> Option<ExpireCond> {
    let a = arg?;
    [
        (&b"NX"[..], ExpireCond::Nx),
        (b"XX", ExpireCond::Xx),
        (b"GT", ExpireCond::Gt),
        (b"LT", ExpireCond::Lt),
    ]
    .into_iter()
    .find(|(t, _)| a.eq_ignore_ascii_case(t))
    .map(|(_, c)| c)
}

/// Run one of the nine against `store`. `args` is the line after the key.
/// Redis reads them after the key's type check, which has already passed.
pub fn run(store: &mut dyn Store, op: Op, key: &[u8], args: &[Vec<u8>]) -> Out<Response> {
    let now_ms = crate::server::now_ms();
    let refuse = |e: String| Ok(Response::Error(e));
    match op {
        Op::Expire { ms, at } => {
            // The arity check has made sure there is one.
            let time = args.first().map_or(&[][..], Vec::as_slice);
            let at_ms = match deadline(time, ms, at, now_ms, op.name()) {
                Ok(t) => t,
                Err(e) => return refuse(e),
            };
            let cond = condition(args.get(1));
            let named = match fields(
                args,
                1 + usize::from(cond.is_some()),
                "Parameter `numFields` should be greater than 0",
            ) {
                Ok(f) => f,
                Err(e) => return refuse(e),
            };
            let codes = store.hexpire(key, named, at_ms, cond.unwrap_or(ExpireCond::Always))?;
            Ok(Response::IntegerArray(
                codes.unwrap_or_else(|| vec![NO_FIELD; named.len()]),
            ))
        }
        Op::Ttl { ms, at } => {
            let named = match fields(args, 0, "Number of fields must be a positive integer") {
                Ok(f) => f,
                Err(e) => return refuse(e),
            };
            let Some(ttls) = store.httl(key, named)? else {
                return Ok(Response::IntegerArray(vec![NO_FIELD; named.len()]));
            };
            Ok(Response::IntegerArray(
                ttls.into_iter()
                    .map(|t| match t {
                        FieldTtl::Missing => NO_FIELD,
                        FieldTtl::Persistent => NO_TTL,
                        // Past it, though not removed yet: gone.
                        FieldTtl::At(t) if t <= now_ms => NO_FIELD,
                        FieldTtl::At(t) => match (ms, at) {
                            (false, false) => (t + 999 - now_ms) / 1000,
                            (true, false) => t - now_ms,
                            (false, true) => (t + 999) / 1000,
                            (true, true) => t,
                        },
                    })
                    .collect(),
            ))
        }
        Op::Persist => {
            let named = match fields(args, 0, "Number of fields must be a positive integer") {
                Ok(f) => f,
                Err(e) => return refuse(e),
            };
            let codes = store.hpersist(key, named)?;
            Ok(Response::IntegerArray(
                codes.unwrap_or_else(|| vec![NO_FIELD; named.len()]),
            ))
        }
    }
}

/// The event an `HEXPIRE`-family or `HPERSIST` reply raises, as
/// `hashTypeSetExDone` and `hpersistCommand` name it: `hdel` when a field
/// was deleted for a deadline already passed, else `hexpire` when one was
/// set; `hpersist` when one lost its deadline.
pub fn event(op: Op, resp: &Response) -> Option<&'static str> {
    let Response::IntegerArray(codes) = resp else {
        return None;
    };
    match op {
        Op::Expire { .. } if codes.contains(&DELETED) => Some("hdel"),
        Op::Expire { .. } if codes.contains(&SET) => Some("hexpire"),
        Op::Persist if codes.contains(&PERSISTED) => Some("hpersist"),
        _ => None,
    }
}

/// The changes Redis counts: each field set or deleted; one for an
/// `HPERSIST` that removed any deadline.
pub fn dirty(op: Op, resp: &Response) -> u64 {
    let Response::IntegerArray(codes) = resp else {
        return 0;
    };
    match op {
        Op::Expire { .. } => codes
            .iter()
            .filter(|c| **c == SET || **c == DELETED)
            .count() as u64,
        Op::Persist => u64::from(codes.contains(&PERSISTED)),
        Op::Ttl { .. } => 0,
    }
}

/// What Redis does for each hash whose fields expired: counts them in
/// `expired_subkeys`, breaks a `WATCH` and invalidates the key for whoever
/// tracks it (`signalModifiedKey`), and raises `hexpired` — and `del` when
/// the hash went with them.
pub fn report(db: u8, reaped: &[ReapedFields]) {
    if reaped.is_empty() {
        return;
    }
    let fields: usize = reaped.iter().map(|(_, n, _)| n).sum();
    crate::server::count_expired_subkeys(fields as u64);
    let keys: Vec<Vec<u8>> = reaped.iter().map(|(k, _, _)| k.clone()).collect();
    if let Some(ctl) = crate::watch_state() {
        for k in &keys {
            crate::watch::bump(ctl, db, k);
        }
    }
    crate::tracking::invalidate(&keys, 0);
    let flags = crate::notify::flags();
    for (key, _, emptied) in reaped {
        crate::notify::emit(flags, crate::notify::HASH, "hexpired", key, db);
        if *emptied {
            crate::notify::emit(flags, crate::notify::GENERIC, "del", key, db);
        }
    }
}

// ───────────────────────────────── tables ─────────────────────────────────

/// Whether `db`'s tables may hold a field with a deadline. Clear, nothing
/// needs looking for.
pub fn sql_live(db: u8) -> bool {
    crate::server::ctl().is_some_and(|c| c.field_ttl_dbs.load(Ordering::Acquire) & (1 << db) != 0)
}

/// `db`'s tables are about to hold a field with a deadline.
pub fn mark(db: u8) {
    if let Some(c) = crate::server::ctl() {
        c.field_ttl_dbs.fetch_or(1 << db, Ordering::AcqRel);
    }
}

/// `SWAPDB` of two databases in tables: what either may hold, both may.
pub fn swapped(a: u8, b: u8) {
    if sql_live(a) || sql_live(b) {
        mark(a);
        mark(b);
    }
}

/// Set each database's bit from what its tables hold, before the worker
/// serves anyone (`storage::load`). Setting a bit is always safe; only a
/// table with no deadline in it leaves one clear.
pub fn load(client: &mut SpiClient<'_>) {
    // Tables created before field deadlines existed have no column for
    // one, and every hash command on them fails until it is added.
    let has_column = client
        .select(
            "SELECT count(*) = 16 FROM pg_catalog.pg_attribute \
             WHERE attrelid IN (SELECT c.oid FROM pg_catalog.pg_class c \
                                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                                WHERE n.nspname = 'redis' AND c.relname ~ '^hash_[0-9]+$') \
               AND attname = 'expires_at' AND NOT attisdropped",
            None,
            &[],
        )
        .ok()
        .and_then(|t| t.first().get::<bool>(1).ok().flatten())
        .unwrap_or(false);
    if !has_column {
        pgrx::warning!(
            "pg_redis: the redis.hash_N tables have no expires_at column, so hash commands \
             on logged databases will fail. They were created by an older pg_redis: add it \
             as docs/installation.md (Upgrading) describes."
        );
        return;
    }
    let probes = (0..NUM_DBS)
        .map(|db| format!("EXISTS (SELECT 1 FROM redis.hash_{db} WHERE expires_at IS NOT NULL)"))
        .collect::<Vec<_>>()
        .join(", ");
    let Ok(tbl) = client.select(&format!("SELECT {probes}"), None, &[]) else {
        return;
    };
    let row = tbl.first();
    for db in 0..NUM_DBS {
        if row.get::<bool>(db + 1).ok().flatten().unwrap_or(false) {
            mark(db as u8);
        }
    }
}

/// A deadline in ms as `timestamptz`, from parameter `$n`.
pub fn ts(n: usize) -> String {
    format!("(timestamptz 'epoch' + ${n}::bigint * interval '1 millisecond')")
}

/// `expires_at` as ms since the epoch, `NULL` for none.
pub const MS: &str = "(extract(epoch FROM expires_at) * 1000)::bigint";

/// The order of a hash's rows: a listpackex's, the fields with a deadline
/// first by deadline, then the others in the order they came. A field takes
/// a new `seq` whenever its deadline is set or cleared, so among equal
/// deadlines the last set comes first, as `listpackExAddInternal` places it.
/// Without deadlines this is `seq` order, the listpack's.
pub const ORDER: &str =
    "(expires_at IS NULL), expires_at, CASE WHEN expires_at IS NULL THEN seq ELSE -seq END";

/// Remove the due fields of the named hashes in `db`, and the hashes they
/// leave empty; report them as Redis's lazy expiry does. Run ahead of a
/// command on the tables, while any may hold a deadline.
pub fn reap_keys(client: &mut SpiClient<'_>, db: u8, keys: &[&[u8]]) {
    if keys.is_empty() || !sql_live(db) || crate::server::paused() {
        return;
    }
    let arg: Vec<Option<Vec<u8>>> = keys.iter().map(|k| Some(k.to_vec())).collect();
    let now = crate::server::now_ms();
    let sql = &REAP[db as usize];
    let reaped = client
        .update_kept(sql, &[arg.into(), now.into()])
        .map(rows)
        .unwrap_or_default();
    report(db, &reaped);
}

/// The active cycle's round over `db`'s tables: every due field, and the
/// hashes left empty. Nothing to do while its bit is clear.
pub fn sweep(client: &mut SpiClient<'_>, db: u8) -> Vec<ReapedFields> {
    if !sql_live(db) {
        return Vec::new();
    }
    let now = crate::server::now_ms();
    client
        .update(&SWEEP[db as usize], None, &[now.into()])
        .map(rows)
        .unwrap_or_default()
}

fn rows(t: pgrx::spi::SpiTupleTable<'_>) -> Vec<ReapedFields> {
    t.filter_map(|r| {
        Some((
            r.get::<Vec<u8>>(1).ok()??,
            r.get::<i64>(2).ok()??.max(0) as usize,
            r.get::<bool>(3).ok()??,
        ))
    })
    .collect()
}

/// The due fields of the hashes `keys_where` picks, removed; for each hash,
/// how many went and whether none is left — counted against the rows the
/// statement started from, since its own deletes are not visible to it —
/// and then the expiry and encoding rows of the hashes that emptied.
fn reap_sql(db: usize, keys_where: &str) -> String {
    let now = ts(2);
    let due = format!("expires_at <= {now}");
    format!(
        "WITH d AS (DELETE FROM redis.hash_{db} WHERE {keys_where} {due} RETURNING key), \
              c AS (SELECT key, count(*)::bigint AS n FROM d GROUP BY key), \
              gone AS (SELECT c.key FROM c WHERE NOT EXISTS \
                         (SELECT 1 FROM redis.hash_{db} h WHERE h.key = c.key \
                            AND (h.expires_at IS NULL OR h.expires_at > {now}))), \
              de AS (DELETE FROM redis.expiry_{db} WHERE key IN (SELECT key FROM gone)), \
              dn AS (DELETE FROM redis.encoding_{db} WHERE key IN (SELECT key FROM gone)) \
         SELECT c.key, c.n, EXISTS (SELECT 1 FROM gone g WHERE g.key = c.key) FROM c"
    )
}

/// [`reap_keys`]'s statement per database: `$1` the keys, `$2` now in ms.
static REAP: std::sync::LazyLock<[String; NUM_DBS]> = std::sync::LazyLock::new(|| {
    std::array::from_fn(|db| reap_sql(db, "key = ANY($1::bytea[]) AND"))
});

/// [`sweep`]'s statement per database: `$1` now in ms. The partial index on
/// `expires_at` finds the due fields.
static SWEEP: std::sync::LazyLock<[String; NUM_DBS]> =
    std::sync::LazyLock::new(|| std::array::from_fn(|db| reap_sql(db, "").replace("$2", "$1")));

#[cfg(test)]
mod tests {
    use super::*;

    fn line(s: &str) -> Vec<Vec<u8>> {
        s.split(' ').map(|p| p.as_bytes().to_vec()).collect()
    }

    #[test]
    fn the_fields_block_is_read_as_redis_reads_it() {
        let msg = "Number of fields must be a positive integer";
        assert_eq!(fields(&line("FIELDS 2 a b"), 0, msg).unwrap().len(), 2);
        assert_eq!(
            fields(&line("fields 1 a"), 0, msg).unwrap(),
            [b"a".to_vec()]
        );
        let err = |s: &str| fields(&line(s), 0, msg).unwrap_err();
        assert_eq!(
            err("FIELD 1 a"),
            "ERR Mandatory argument FIELDS is missing or not at the right position"
        );
        assert_eq!(err("FIELDS 0 a"), format!("ERR {msg}"));
        assert_eq!(err("FIELDS -1 a"), format!("ERR {msg}"));
        assert_eq!(err("FIELDS x a"), format!("ERR {msg}"));
        assert_eq!(err("FIELDS 01 a"), format!("ERR {msg}"));
        assert_eq!(
            err("FIELDS 2 a"),
            "ERR The `numfields` parameter must match the number of arguments"
        );
        assert_eq!(
            err("FIELDS 1 a b"),
            "ERR The `numfields` parameter must match the number of arguments"
        );
    }

    #[test]
    fn deadlines_are_bounded_as_redis_bounds_them() {
        let now = 1_700_000_000_000;
        assert_eq!(
            deadline(b"10", false, false, now, "hexpire"),
            Ok(now + 10_000)
        );
        assert_eq!(deadline(b"10", true, false, now, "hpexpire"), Ok(now + 10));
        assert_eq!(deadline(b"10", false, true, now, "hexpireat"), Ok(10_000));
        assert_eq!(deadline(b"0", true, true, now, "hpexpireat"), Ok(0));
        assert_eq!(
            deadline(b"-1", false, false, now, "hexpire").unwrap_err(),
            "ERR invalid expire time, must be >= 0"
        );
        assert_eq!(
            deadline(b"1.5", false, false, now, "hexpire").unwrap_err(),
            "ERR value is not an integer or out of range"
        );
        assert_eq!(
            deadline(b"9223372036854775807", false, false, now, "hexpire").unwrap_err(),
            "ERR invalid expire time in 'hexpire' command"
        );
        let max = MAX_AT_MS.to_string();
        assert_eq!(
            deadline(max.as_bytes(), true, true, now, "hpexpireat"),
            Ok(MAX_AT_MS)
        );
        let past = (MAX_AT_MS + 1).to_string();
        assert_eq!(
            deadline(past.as_bytes(), true, true, now, "hpexpireat").unwrap_err(),
            "ERR invalid expire time in 'hpexpireat' command"
        );
        assert!(deadline(max.as_bytes(), true, false, now, "hpexpire").is_err());
    }

    #[test]
    fn every_name_maps_back_to_itself() {
        for name in [
            "HEXPIRE",
            "HPEXPIRE",
            "HEXPIREAT",
            "HPEXPIREAT",
            "HTTL",
            "HPTTL",
            "HEXPIRETIME",
            "HPEXPIRETIME",
            "HPERSIST",
        ] {
            let op = Op::from_name(name).unwrap();
            assert_eq!(op.name(), name.to_ascii_lowercase());
        }
        assert!(Op::from_name("HGET").is_none());
    }

    #[test]
    fn replies_name_their_event() {
        let ex = Op::Expire {
            ms: false,
            at: false,
        };
        let r = |v: &[i64]| Response::IntegerArray(v.to_vec());
        assert_eq!(event(ex, &r(&[1, 2, -2])), Some("hdel"));
        assert_eq!(event(ex, &r(&[1, 0])), Some("hexpire"));
        assert_eq!(event(ex, &r(&[0, -2])), None);
        assert_eq!(event(Op::Persist, &r(&[1, -1])), Some("hpersist"));
        assert_eq!(event(Op::Persist, &r(&[-1, -2])), None);
        assert_eq!(dirty(ex, &r(&[1, 2, 0, -2])), 2);
        assert_eq!(dirty(Op::Persist, &r(&[1, 1])), 1);
    }

    #[test]
    fn the_sweep_statement_takes_now_as_its_only_parameter() {
        assert!(!SWEEP[3].contains("$2"));
        assert!(SWEEP[3].contains("redis.hash_3"));
        assert!(REAP[3].contains("$2"));
    }
}
