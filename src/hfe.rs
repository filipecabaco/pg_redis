//! Hash-field expiration: `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`,
//! `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME` and `HPERSIST`, newer than
//! Redis 7.2 and matched against Valkey 9.2.1: what the commands read from
//! their line, what they reply, and how a field that passes its deadline goes.
//!
//! A field past its deadline is hidden, not removed. Every read skips it — a
//! field is visible while its deadline has not passed — but it is still
//! there: `HLEN` counts it, the hash exists while it holds it, and `COPY`,
//! `RENAME` and `DUMP` carry it. Two things remove it: the worker's
//! once-a-second expiry cycle (`Db::sweep_field_ttls`, [`sweep`]), which
//! raises `hexpired` (an `expired`-class event) and `del` for a hash it
//! empties, and a write naming it (`HSET`, `HSETNX`, `HINCRBY`,
//! `HINCRBYFLOAT`), which takes it as a new field and raises `hexpired` (a
//! hash-class event) before its own ([`overwrote`]). Both count in INFO's
//! `expired_fields`.
//!
//! In memory a hash's deadlines sit in a box beside its fields, absent until
//! it has one. On the tables a field's deadline is `redis.hash_N.expires_at`,
//! and a bit per database in shared memory says whether any table of it may
//! hold one; while it is clear the expiry cycle has nothing to look for.
#![forbid(unsafe_code)]

use std::cell::RefCell;
use std::sync::atomic::Ordering;

use pgrx::spi::SpiClient;

use crate::commands::{ExpireCond, NUM_DBS, Response};
use crate::memdb::ReapedFields;
use crate::store::{FieldTtl, Out, Store};

/// `HEXPIRE`'s per-field replies.
pub const NO_FIELD: i64 = -2;
pub const NOT_MET: i64 = 0;
pub const SET: i64 = 1;
pub const DELETED: i64 = 2;
/// `HTTL`'s and `HPERSIST`'s.
pub const NO_TTL: i64 = -1;
pub const PERSISTED: i64 = 1;

/// Whether a field whose deadline is `at_ms` (0 for none) can be seen at
/// `now_ms`: until the deadline has passed, as Valkey's
/// `timestampIsExpired` has it.
pub fn visible(at_ms: i64, now_ms: i64) -> bool {
    at_ms == 0 || at_ms >= now_ms
}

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

    /// The name as the errors spell it (`c->cmd->fullname`).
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
}

const NOT_AN_INTEGER: &str = "ERR value is not an integer or out of range";
const NUMFIELDS: &str =
    "ERR numfields should be greater than 0 and match the provided number of fields";
const SYNTAX: &str = "ERR syntax error";

/// An integer as `string2ll` reads one.
fn integer(arg: &[u8]) -> Option<i64> {
    crate::memdb::parse_stored_int(arg)
}

/// What a line of one of the nine asks for, once it has been read.
#[derive(Debug, PartialEq)]
pub enum Line<'a> {
    /// The `HEXPIRE` family: the deadline in ms since the epoch, the
    /// condition, the fields.
    Expire {
        at_ms: i64,
        cond: ExpireCond,
        fields: &'a [Vec<u8>],
    },
    /// `HTTL` and its kin, and `HPERSIST`: the fields.
    Fields(&'a [Vec<u8>]),
}

/// Read a line as Valkey's `hexpireGenericCommand`, `httlGenericCommand` and
/// `hpersistCommand` do, before they look the key up — so a line at fault is
/// refused whatever the key holds. `args` is the line after the key, which
/// the arity check has made at least three long.
///
/// `HEXPIRE` takes `FIELDS` wherever it first stands after the time, short
/// of the last argument; the words between are its conditions. The count is
/// read and checked, then the conditions, then the time.
pub fn parse(op: Op, args: &[Vec<u8>], now_ms: i64) -> Result<Line<'_>, String> {
    let Op::Expire { ms, at } = op else {
        if !args[0].eq_ignore_ascii_case(b"FIELDS") {
            return Err(SYNTAX.to_string());
        }
        let n = integer(&args[1]).ok_or(NOT_AN_INTEGER)?;
        if n < 1 || n as u64 != (args.len() - 2) as u64 {
            return Err(if op == Op::Persist { NUMFIELDS } else { SYNTAX }.to_string());
        }
        return Ok(Line::Fields(&args[2..]));
    };
    let mut cond = ExpireCond::Always;
    let mut fields: &[Vec<u8>] = &[];
    if let Some(i) = (1..args.len() - 1).find(|&i| args[i].eq_ignore_ascii_case(b"FIELDS")) {
        cond = ExpireCond::parse(&args[1..i])?;
        let n = integer(&args[i + 1]).ok_or(NOT_AN_INTEGER)?;
        fields = &args[i + 2..];
        if n < 1 || n as u64 != fields.len() as u64 {
            return Err(NUMFIELDS.to_string());
        }
    }
    if fields.is_empty() {
        return Err(NUMFIELDS.to_string());
    }
    let invalid = || format!("ERR invalid expire time in '{}' command", op.name());
    let mut when = integer(&args[0]).ok_or(NOT_AN_INTEGER)?;
    if when < 0 {
        return Err(invalid());
    }
    if !ms {
        when = when.checked_mul(1000).ok_or_else(invalid)?;
    }
    let base = if at { 0 } else { now_ms };
    let at_ms = when.checked_add(base).ok_or_else(invalid)?;
    Ok(Line::Expire {
        at_ms,
        cond,
        fields,
    })
}

/// Run one of the nine against `store`. `args` is the line after the key;
/// it was read before the key's type was checked ([`parse`]).
pub fn run(store: &mut dyn Store, op: Op, key: &[u8], args: &[Vec<u8>]) -> Out<Response> {
    let resp = run_line(store, op, key, args)?;
    // A line that changed nothing signals nothing: no WATCH is broken.
    if dirty(op, &resp) == 0 {
        crate::notify::untouched(key);
    }
    Ok(resp)
}

fn run_line(store: &mut dyn Store, op: Op, key: &[u8], args: &[Vec<u8>]) -> Out<Response> {
    let now_ms = crate::server::now_ms();
    let line = match parse(op, args, now_ms) {
        Ok(l) => l,
        Err(e) => return Ok(Response::Error(e)),
    };
    match (op, line) {
        (
            Op::Expire { .. },
            Line::Expire {
                at_ms,
                cond,
                fields,
            },
        ) => {
            let codes = store
                .hexpire(key, fields, at_ms, cond, now_ms)?
                .unwrap_or_else(|| vec![NO_FIELD; fields.len()]);
            // A deadline already passed removes the field as the expiry
            // cycle would, and is counted as it counts.
            let gone = codes.iter().filter(|c| **c == DELETED).count();
            crate::server::count_expired_fields(gone as u64);
            Ok(Response::IntegerArray(codes))
        }
        (Op::Ttl { ms, at }, Line::Fields(fields)) => {
            let Some(ttls) = store.httl(key, fields)? else {
                return Ok(Response::IntegerArray(vec![NO_FIELD; fields.len()]));
            };
            let base = if at { 0 } else { now_ms };
            Ok(Response::IntegerArray(
                ttls.into_iter()
                    .map(|t| match t {
                        FieldTtl::Missing => NO_FIELD,
                        FieldTtl::Persistent => NO_TTL,
                        FieldTtl::At(t) if !visible(t, now_ms) => NO_FIELD,
                        // Rounded to the nearest second, and never below 0.
                        FieldTtl::At(t) => {
                            let left = (t - base).max(0);
                            if ms { left } else { (left + 500) / 1000 }
                        }
                    })
                    .collect(),
            ))
        }
        (_, Line::Fields(fields)) => {
            let codes = store.hpersist(key, fields)?;
            Ok(Response::IntegerArray(
                codes.unwrap_or_else(|| vec![NO_FIELD; fields.len()]),
            ))
        }
        (_, Line::Expire { .. }) => unreachable!("parse reads an HEXPIRE line only for HEXPIRE"),
    }
}

/// The event a field-TTL reply raises, as Valkey names it: `hexpired` when a
/// deadline already past deleted a field, else `hexpire` when one was set;
/// `hpersist` when one lost its deadline.
pub fn event(op: Op, resp: &Response) -> Option<&'static str> {
    let Response::IntegerArray(codes) = resp else {
        return None;
    };
    match op {
        Op::Expire { .. } if codes.contains(&DELETED) => Some("hexpired"),
        Op::Expire { .. } if codes.contains(&SET) => Some("hexpire"),
        Op::Persist if codes.contains(&PERSISTED) => Some("hpersist"),
        _ => None,
    }
}

/// The changes counted: each field set or deleted, each deadline removed.
pub fn dirty(op: Op, resp: &Response) -> u64 {
    let Response::IntegerArray(codes) = resp else {
        return 0;
    };
    match op {
        Op::Expire { .. } => codes
            .iter()
            .filter(|c| **c == SET || **c == DELETED)
            .count() as u64,
        Op::Persist => codes.iter().filter(|c| **c == PERSISTED).count() as u64,
        Op::Ttl { .. } => 0,
    }
}

thread_local! {
    /// Hashes a write took fields past their deadline from, since the last
    /// `take_overwritten`.
    static OVERWRITTEN: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

/// A write to the hash at `key` replaced `n` fields that were past their
/// deadline but not yet removed. They count as expired, and the write
/// raises `hexpired` ahead of its own event, as Valkey's `hashTypeSet`
/// reports an `expired_overwritten`.
pub fn overwrote(key: &[u8], n: usize) {
    if n == 0 {
        return;
    }
    crate::server::count_expired_fields(n as u64);
    OVERWRITTEN.with_borrow_mut(|o| o.push(key.to_vec()));
}

/// The hashes [`overwrote`] named since the last call.
pub fn take_overwritten() -> Vec<Vec<u8>> {
    OVERWRITTEN.take()
}

/// What the expiry cycle does for each hash whose fields it removed, as
/// Valkey's `dbReclaimExpiredFields`: counts them in `expired_fields`,
/// breaks a `WATCH` and invalidates the key for whoever tracks it, and
/// raises `hexpired` — an `expired`-class event — and `del` when the hash
/// went with them.
pub fn report(db: u8, reaped: &[ReapedFields]) {
    if reaped.is_empty() {
        return;
    }
    let fields: usize = reaped.iter().map(|(_, n, _)| n).sum();
    crate::server::count_expired_fields(fields as u64);
    let keys: Vec<Vec<u8>> = reaped.iter().map(|(k, _, _)| k.clone()).collect();
    if let Some(ctl) = crate::watch_state() {
        for k in &keys {
            crate::watch::bump(ctl, db, k);
        }
    }
    crate::tracking::invalidate(&keys, 0);
    let flags = crate::notify::flags();
    for (key, _, emptied) in reaped {
        crate::notify::emit(flags, crate::notify::EXPIRED, "hexpired", key, db);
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

/// The latest deadline the tables hold, ms since the epoch: in the year
/// 294247, inside `timestamptz`'s range, which ends in 294276. A later one
/// is kept as this, which no clock reaches either.
pub const MAX_SQL_MS: i64 = i64::MAX / 1000;

/// A deadline in ms as `timestamptz`, from parameter `$n`.
pub fn ts(n: usize) -> String {
    ms_to_ts(&format!("${n}::bigint"))
}

/// The SQL turning `ms`, a `bigint` of ms since the epoch, into the
/// `timestamptz` it names. In days and the milliseconds left over, on a
/// `timestamp` read as UTC: one `interval` of milliseconds is multiplied
/// as a `float8`, and loses its range well before `timestamptz` does.
pub fn ms_to_ts(ms: &str) -> String {
    format!(
        "((timestamp 'epoch' + (least({ms}, {MAX_SQL_MS}) / 86400000) * interval '1 day' \
           + (least({ms}, {MAX_SQL_MS}) % 86400000) * interval '1 millisecond') \
          AT TIME ZONE 'UTC')"
    )
}

/// `expires_at` as ms since the epoch, `NULL` for none.
pub const MS: &str = "(extract(epoch FROM expires_at) * 1000)::bigint";

/// A row whose field can be seen: no deadline, or one not yet passed. The
/// reads of a hash carry it; `HLEN`, the existence of the key, and what a
/// copy or a payload carries do not. Against the clock, not the start of
/// the transaction: a batch of commands shares one, and a field set to go
/// in a millisecond must be gone for the next command that reads it, as
/// `HTTL` and `HEXPIRE` reckon on the clock too.
pub const VISIBLE: &str = "(expires_at IS NULL OR expires_at >= clock_timestamp())";

/// The active cycle's round over `db`'s tables: every due field, and the
/// hashes left empty. Nothing to do while its bit is clear.
pub fn sweep(client: &mut SpiClient<'_>, db: u8) -> Vec<ReapedFields> {
    if !sql_live(db) {
        return Vec::new();
    }
    let now = crate::server::now_ms();
    client
        .update(&SWEEP[db as usize], None, &[now.into()])
        .map(|t| {
            t.filter_map(|r| {
                Some((
                    r.get::<Vec<u8>>(1).ok()??,
                    r.get::<i64>(2).ok()??.max(0) as usize,
                    r.get::<bool>(3).ok()??,
                ))
            })
            .collect()
        })
        .unwrap_or_default()
}

/// [`sweep`]'s statement per database, `$1` now in ms: the due fields
/// removed; for each hash, how many went and whether none is left — counted
/// against the rows the statement started from, since its own deletes are
/// not visible to it — and then the expiry and encoding rows of the hashes
/// that emptied. The partial index on `expires_at` finds the due fields.
static SWEEP: std::sync::LazyLock<[String; NUM_DBS]> = std::sync::LazyLock::new(|| {
    std::array::from_fn(|db| {
        let now = ts(1);
        format!(
            "WITH d AS (DELETE FROM redis.hash_{db} WHERE expires_at < {now} RETURNING key), \
                  c AS (SELECT key, count(*)::bigint AS n FROM d GROUP BY key), \
                  gone AS (SELECT c.key FROM c WHERE NOT EXISTS \
                             (SELECT 1 FROM redis.hash_{db} h WHERE h.key = c.key \
                                AND (h.expires_at IS NULL OR h.expires_at >= {now}))), \
                  de AS (DELETE FROM redis.expiry_{db} WHERE key IN (SELECT key FROM gone)), \
                  dn AS (DELETE FROM redis.encoding_{db} WHERE key IN (SELECT key FROM gone)) \
             SELECT c.key, c.n, EXISTS (SELECT 1 FROM gone g WHERE g.key = c.key) FROM c"
        )
    })
});

#[cfg(test)]
mod tests {
    use super::*;

    fn line(s: &str) -> Vec<Vec<u8>> {
        s.split(' ').map(|p| p.as_bytes().to_vec()).collect()
    }

    const NOW: i64 = 1_700_000_000_000;

    fn expire(s: &str) -> Result<(i64, ExpireCond, usize), String> {
        let args = line(s);
        match parse(
            Op::Expire {
                ms: false,
                at: false,
            },
            &args,
            NOW,
        )? {
            Line::Expire {
                at_ms,
                cond,
                fields,
            } => Ok((at_ms, cond, fields.len())),
            Line::Fields(_) => unreachable!(),
        }
    }

    #[test]
    fn hexpire_lines_are_read_as_valkey_reads_them() {
        assert_eq!(
            expire("10 FIELDS 2 a b"),
            Ok((NOW + 10_000, ExpireCond::Always, 2))
        );
        assert_eq!(
            expire("10 nx fields 1 a"),
            Ok((NOW + 10_000, ExpireCond::Nx, 1))
        );
        assert_eq!(expire("10 XX GT FIELDS 1 a").unwrap().1, ExpireCond::Gt);
        assert_eq!(expire("10 LT XX FIELDS 1 a").unwrap().1, ExpireCond::XxLt);
        assert_eq!(expire("10 GT GT FIELDS 1 a").unwrap().1, ExpireCond::Gt);
        // A field named FIELDS, and conditions after the count are fields.
        assert_eq!(expire("10 FIELDS 1 FIELDS").unwrap().2, 1);
        assert_eq!(expire("10 FIELDS 2 a NX").unwrap().2, 2);
        let err = |s: &str| expire(s).unwrap_err();
        assert_eq!(err("10 FIELDS 0 a"), NUMFIELDS);
        assert_eq!(err("10 FIELDS -1 a"), NUMFIELDS);
        assert_eq!(err("10 FIELDS 2 a"), NUMFIELDS);
        assert_eq!(err("10 FIELD 1 a"), NUMFIELDS);
        assert_eq!(err("10 a b FIELDS"), NUMFIELDS);
        assert_eq!(err("x FIELDS 2 a"), NUMFIELDS);
        assert_eq!(err("10 FIELDS x a"), NOT_AN_INTEGER);
        assert_eq!(err("10 FIELDS 01 a"), NOT_AN_INTEGER);
        assert_eq!(err("10 BOGUS FIELDS 1 a"), "ERR Unsupported option BOGUS");
        assert_eq!(err("-1 bogus FIELDS 1 a"), "ERR Unsupported option bogus");
        assert_eq!(
            err("10 NX XX FIELDS 1 a"),
            "ERR NX and XX, GT or LT options at the same time are not compatible"
        );
        assert_eq!(
            err("10 GT LT FIELDS 1 a"),
            "ERR GT and LT options at the same time are not compatible"
        );
        assert_eq!(err("x FIELDS 1 a"), NOT_AN_INTEGER);
        assert_eq!(err("1.5 FIELDS 1 a"), NOT_AN_INTEGER);
        assert_eq!(
            err("-1 FIELDS 1 a"),
            "ERR invalid expire time in 'hexpire' command"
        );
        assert_eq!(
            err("9223372036854775807 FIELDS 1 a"),
            "ERR invalid expire time in 'hexpire' command"
        );
    }

    #[test]
    fn deadlines_are_bounded_only_by_overflow() {
        let at = |op: Op, s: &str| match parse(op, &line(s), NOW) {
            Ok(Line::Expire { at_ms, .. }) => Ok(at_ms),
            Ok(Line::Fields(_)) => unreachable!(),
            Err(e) => Err(e),
        };
        let pat = Op::Expire { ms: true, at: true };
        let sat = Op::Expire {
            ms: false,
            at: true,
        };
        let px = Op::Expire {
            ms: true,
            at: false,
        };
        assert_eq!(at(pat, "0 FIELDS 1 a"), Ok(0));
        assert_eq!(
            at(sat, "9223372036854775 FIELDS 1 a"),
            Ok(9_223_372_036_854_775_000)
        );
        assert_eq!(at(pat, "9223372036854775807 FIELDS 1 a"), Ok(i64::MAX));
        assert!(at(sat, "9223372036854776 FIELDS 1 a").is_err());
        assert!(at(px, "9223372036854775807 FIELDS 1 a").is_err());
        assert_eq!(at(px, "10 FIELDS 1 a"), Ok(NOW + 10));
    }

    #[test]
    fn httl_and_hpersist_lines_are_read_as_valkey_reads_them() {
        let ttl = Op::Ttl {
            ms: false,
            at: false,
        };
        let ok = |op: Op, s: &str| match parse(op, &line(s), NOW) {
            Ok(Line::Fields(f)) => Ok(f.len()),
            Ok(Line::Expire { .. }) => unreachable!(),
            Err(e) => Err(e),
        };
        assert_eq!(ok(ttl, "FIELDS 2 a b"), Ok(2));
        assert_eq!(ok(Op::Persist, "fields 1 a"), Ok(1));
        assert_eq!(ok(ttl, "FIELD 1 a").unwrap_err(), SYNTAX);
        assert_eq!(ok(Op::Persist, "FIELD 1 a").unwrap_err(), SYNTAX);
        assert_eq!(ok(ttl, "FIELDS x a").unwrap_err(), NOT_AN_INTEGER);
        assert_eq!(ok(ttl, "FIELDS 0 a").unwrap_err(), SYNTAX);
        assert_eq!(ok(ttl, "FIELDS 2 a").unwrap_err(), SYNTAX);
        assert_eq!(ok(Op::Persist, "FIELDS 0 a").unwrap_err(), NUMFIELDS);
        assert_eq!(ok(Op::Persist, "FIELDS 2 a").unwrap_err(), NUMFIELDS);
    }

    #[test]
    fn a_field_is_visible_until_its_deadline_has_passed() {
        assert!(visible(0, NOW));
        assert!(visible(NOW, NOW));
        assert!(!visible(NOW - 1, NOW));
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
        assert_eq!(event(ex, &r(&[1, 2, -2])), Some("hexpired"));
        assert_eq!(event(ex, &r(&[1, 0])), Some("hexpire"));
        assert_eq!(event(ex, &r(&[0, -2])), None);
        assert_eq!(event(Op::Persist, &r(&[1, -1])), Some("hpersist"));
        assert_eq!(event(Op::Persist, &r(&[-1, -2])), None);
        assert_eq!(dirty(ex, &r(&[1, 2, 0, -2])), 2);
        assert_eq!(dirty(Op::Persist, &r(&[1, 1])), 2);
    }

    #[test]
    fn the_sweep_statement_takes_now_as_its_only_parameter() {
        assert!(!SWEEP[3].contains("$2"));
        assert!(SWEEP[3].contains("redis.hash_3"));
    }
}
