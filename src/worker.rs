#![forbid(unsafe_code)]
use crate::commands::{Command, Response};
use crate::keystats::{self, Lookups};
use crate::resp::*;
use pgrx::bgworkers::*;
use pgrx::pg_sys;
use pgrx::prelude::*;
use socket2::{Domain, Socket, Type};
use std::collections::HashMap;
use std::io::{self, BufWriter, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// A batch's reply: `None` when an `EXEC` found a watched key changed.
type BatchReply = mpsc::SyncSender<Option<Vec<Response>>>;
type PendingBatch = Option<(Vec<(Command, u8)>, u64, BatchReply, BatchKind)>;

const PUBSUB_NOT_LOADED: &str = "pub/sub requires shared_preload_libraries = 'pg_redis'";
const WATCH_NOT_LOADED: &str = "WATCH requires shared_preload_libraries = 'pg_redis'";

/// The pub/sub heap (`redis.pubsub_memory`) has no room for another
/// subscription.
const PUBSUB_FULL: &str = "OOM pub/sub memory is full; raise redis.pubsub_memory";

/// Each message names the client it came from (0 for the server itself), so
/// a write's invalidations can skip a NOLOOP client's own.
enum DispatchMsg {
    /// A command, its database, its client, where to reply, and the keys
    /// its line reads (`keystats`).
    Cmd(
        Command,
        u8,
        u64,
        mpsc::SyncSender<Response>,
        Option<Lookups>,
    ),
    /// One connection's commands, run in order in one go.
    Batch(Vec<(Command, u8)>, u64, BatchReply, BatchKind),
    FireAndForget(Command, u8),
    /// Ahead of a command on a migrating database: its keys to move, each
    /// with its database, and the databases to drain (`storage::plan`).
    Move(Vec<(u8, Vec<u8>)>, Vec<u8>, mpsc::SyncSender<()>),
    /// A round of eviction ahead of a command the connection thread serves,
    /// as Redis evicts before every command.
    Evict(mpsc::SyncSender<()>),
}

/// What a `Batch` is.
enum BatchKind {
    /// A transaction (`EXEC`), with the keys its connection WATCHed. It holds
    /// every database it touches, and every watched key's, exclusive until
    /// it has committed, and checks the WATCHes once it holds them, so no
    /// write lands between that check and the commands. The command lines,
    /// one per command, go to the slow log as each runs.
    Exec(Vec<((u8, Vec<u8>), Watched)>, Vec<Vec<Vec<u8>>>),
    /// Probes that need no more than any command does.
    Probe,
}

/// Carry out a `Move`: drains first, then the keys left to move. Each
/// database involved is held shared, so no script or transaction on it sees a
/// key half moved.
fn run_move(keys: &[(u8, Vec<u8>)], drains: &[u8]) {
    let dbs = keys
        .iter()
        .map(|(db, _)| *db)
        .chain(drains.iter().copied())
        .fold(0, |m, db| m | crate::dblock::bit(db));
    let _held = crate::dblock::hold(crate::dblock::Plan::shared(dbs));
    for db in drains {
        crate::storage::drain(*db);
    }
    crate::storage::move_keys(keys);
}

/// Run commands with the database locks they need held around the whole run,
/// commit included (`src/dblock.rs`): what each command needs on its own.
/// Released before the replies go out.
fn run_held(
    cmds: &[(Command, u8)],
    origins: &[u64],
    looks: &[Option<Lookups>],
    retry_conflicts: bool,
) -> Vec<Response> {
    let plan = crate::dblock::plan_batch(cmds);
    let run = || {
        let _held = crate::dblock::hold(plan);
        run_dispatch_batch(cmds, origins, looks, retry_conflicts)
    };
    // What holds a database exclusive runs as one command does in Redis:
    // evicted for once, before it starts.
    if plan.exclusive != 0 {
        crate::evict::before_run(run)
    } else {
        run()
    }
}

thread_local! {
    /// How long each command of the batch now running took, in order.
    static STEP_USEC: std::cell::RefCell<Vec<i64>> = const { std::cell::RefCell::new(Vec::new()) };
    /// What each command of the batch now running found by its read lookups,
    /// by its place in the batch: a command run again (the careful pass after a
    /// flat one failed, a retry) replaces what its earlier run found, so each
    /// counts once.
    static TALLIES: std::cell::RefCell<Vec<Option<keystats::Tally>>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// The slow log's entries for an `EXEC`: each command it ran that took
/// `slowlog-log-slower-than` or more, as Redis logs them, never `EXEC`.
fn slowlog_exec_steps(lines: &[Vec<Vec<u8>>], origin: u64) {
    let threshold = crate::config::get_i64("slowlog-log-slower-than");
    if threshold < 0 {
        return;
    }
    let steps = STEP_USEC.with_borrow(Clone::clone);
    let max_len = crate::config::get_i64("slowlog-max-len").max(0) as usize;
    for (line, usec) in lines.iter().zip(steps) {
        if usec < threshold {
            continue;
        }
        let client = crate::server::clients()
            .into_iter()
            .find(|c| c.id == origin);
        let (addr, name) = client.map_or_else(Default::default, |c| (c.addr, c.name));
        let hide = redacted(line);
        let args: Vec<Vec<u8>> = line
            .iter()
            .zip(hide)
            .map(|(a, h)| if h { b"(redacted)".to_vec() } else { a.clone() })
            .collect();
        crate::server::slowlog_push(&args, usec, &addr, name.as_bytes(), max_len);
    }
}

/// A `Batch` message. `None` when an `EXEC`'s WATCH broke.
fn run_batch_msg(cmds: Vec<(Command, u8)>, origin: u64, kind: BatchKind) -> Option<Vec<Response>> {
    let origins = vec![origin; cmds.len()];
    match kind {
        BatchKind::Probe => Some(run_held(&cmds, &origins, &vec![None; cmds.len()], false)),
        BatchKind::Exec(watched, lines) => {
            let watched_dbs = watched
                .iter()
                .fold(0, |m, ((db, _), _)| m | crate::dblock::bit(*db));
            let plan =
                crate::dblock::plan_exec(&cmds).union(crate::dblock::Plan::exclusive(watched_dbs));
            crate::evict::before_run(|| {
                let _held = crate::dblock::hold(plan);
                let broken = match watch_check(&watched) {
                    WatchCheck::Clean => false,
                    WatchCheck::Broken => true,
                    // Keys a SWAPDB may have brought in: looked at here, on the
                    // dispatcher, holding the databases.
                    WatchCheck::Lookup(missing) => run_dispatch_batch(
                        &missing,
                        &vec![0; missing.len()],
                        &vec![None; missing.len()],
                        false,
                    )
                    .iter()
                    .any(|r| matches!(r, Response::Integer(n) if *n > 0)),
                };
                if broken {
                    return None;
                }
                // The read lookups of each queued command, as it ran on its own.
                let looks: Vec<Option<Lookups>> =
                    lines.iter().map(|l| keystats::lookups(l)).collect();
                let responses = run_dispatch_batch(&cmds, &origins, &looks, false);
                slowlog_exec_steps(&lines, origin);
                Some(responses)
            })
        }
    }
}

/// What the counters say of a transaction's WATCHes.
enum WatchCheck {
    Clean,
    /// A key was written, flushed, expired or swapped away since its WATCH.
    Broken,
    /// Only these `EXISTS` can tell: keys missing when watched, in a database
    /// a SWAPDB has swapped since.
    Lookup(Vec<(Command, u8)>),
}

/// Whether a watched key has been touched, from the counters alone: what a
/// connection thread, which cannot run a command itself, can check before it
/// hands an EXEC over. The dispatcher checks again, with the lookups.
fn watch_broken(watched: &[((u8, Vec<u8>), Watched)]) -> bool {
    matches!(watch_check(watched), WatchCheck::Broken)
}

fn watch_check(watched: &[((u8, Vec<u8>), Watched)]) -> WatchCheck {
    // Without shared memory WATCH refused, so nothing is watched.
    let Some(ctl) = crate::watch_state() else {
        return WatchCheck::Clean;
    };
    // `touchAllWatchedKeysInDb`: a SWAPDB touches a watched key that was in
    // either database. One that was there when watched was in this one; one
    // that was not is touched only if the swap brought it in, which only a
    // look at the key now can tell. A swap of tables names no keys, so this
    // costs a lookup per such key, after a swap only.
    let mut missing = Vec::new();
    for ((db, key), w) in watched {
        let now = crate::watch::version(ctl, *db, key);
        if w.broken(now, crate::server::flush_epoch(*db)) {
            return WatchCheck::Broken;
        }
        if crate::server::swap_epoch(*db) != w.swap_epoch {
            if w.existed {
                return WatchCheck::Broken;
            }
            let keys = vec![key.clone()];
            missing.push((Command::Exists { keys }, *db));
        }
    }
    if missing.is_empty() {
        WatchCheck::Clean
    } else {
        WatchCheck::Lookup(missing)
    }
}

thread_local! {
    /// The client a connection thread serves, which `dispatch_one` names in
    /// every command it sends.
    static CONN_CLIENT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

const QUEUE_LIMIT: usize = 10_000;

/// How long a connection with no message watcher sleeps on its messages
/// before looking at its socket again: the fallback when the watcher thread
/// cannot be started.
const SUBSCRIBE_POLL: Duration = Duration::from_millis(5);
/// How long a subscribed connection waits on its client and its messages
/// before looking again at whether it was killed or lost its permissions.
/// Neither a command nor a message waits on it: either wakes the wait.
const SUBSCRIBE_RECHECK: Duration = Duration::from_millis(250);
/// How long a write to a subscriber waits for it to read before looking
/// again at whether the connection is to close: its queue past
/// `client-output-buffer-limit pubsub`, or a CLIENT KILL. Redis closes such a
/// client at once, not when the socket next drains.
const WRITE_SLICE: Duration = Duration::from_millis(100);

pub fn worker_main(db_oid_datum: pgrx::pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    // A FATAL error exits without unwinding to the guards that release the
    // database locks, and a worker that exits so is restarted with shared
    // memory as it was: release them on the way out.
    crate::pg::before_exit(crate::dblock::release_held);
    let db_oid = pgrx::pg_sys::Oid::from_u32(db_oid_datum.value() as u32);
    if db_oid == pgrx::pg_sys::InvalidOid {
        let db_name = crate::DATABASE
            .get()
            .as_deref()
            .and_then(|s| s.to_str().ok())
            .unwrap_or("postgres")
            .to_string();
        BackgroundWorker::connect_worker_to_spi(Some(&db_name), None);
    } else {
        BackgroundWorker::connect_worker_to_spi_by_oid(Some(db_oid), None);
    }

    // The policies set with `redis.set_policy`, before anyone is served.
    BackgroundWorker::transaction(|| Spi::connect_mut(crate::storage::load));

    crate::shm::attach();
    crate::pubheap::attach();
    // The users in `aclfile`, and redis.password, before anyone is served.
    // One worker loads them; the others wait for it.
    crate::config::snapshot_gucs();
    let guc_password = crate::config::live_gucs().password();
    crate::acl::startup(guc_password.as_deref());
    // memory+snapshot databases filled back in before anyone is served.
    crate::storage::restore_snapshots();
    crate::storage::worker_started();

    // Load persisted routes into shared memory. Only the first BGW to win the CAS does the load;
    // others skip (routes are already in shared memory).
    if let Some(route_ctl) = crate::route_state() {
        use std::sync::atomic::Ordering;
        let init = &route_ctl.initialised;
        if init
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            BackgroundWorker::transaction(|| {
                Spi::connect(|client| {
                    // Guard against the extension not yet being installed (e.g. during pgrx tests
                    // workers start before CREATE EXTENSION runs and the table doesn't exist yet).
                    let table_exists: bool = client
                        .select(
                            "SELECT 1 FROM pg_catalog.pg_class c \
                             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                             WHERE n.nspname = 'redis' AND c.relname = 'pubsub_routes'",
                            Some(1),
                            &[],
                        )
                        .ok()
                        .map(|t| !t.is_empty())
                        .unwrap_or(false);

                    if !table_exists {
                        return;
                    }

                    match client.select(
                        "SELECT channel, schema, tbl FROM redis.pubsub_routes",
                        None,
                        &[],
                    ) {
                        Ok(rows) => {
                            for row in rows {
                                let ch: Option<String> = row.get(1).unwrap_or(None);
                                let sc: Option<String> = row.get(2).unwrap_or(None);
                                let tb: Option<String> = row.get(3).unwrap_or(None);
                                if let (Some(ch), Some(sc), Some(tb)) = (ch, sc, tb) {
                                    // Fetched here rather than captured: the closure
                                    // must be unwind-safe, and the table is not.
                                    if let Some(routes) = crate::route_state() {
                                        crate::pubsub::route_add(
                                            routes,
                                            ch.as_bytes(),
                                            sc.as_bytes(),
                                            tb.as_bytes(),
                                        );
                                    }
                                }
                            }
                        }
                        Err(e) => pgrx::warning!("pg_redis: failed to load routes: {e}"),
                    }
                })
            });
            init.store(2, Ordering::Release);
        }
    }

    // Connection threads report these through CONFIG GET and INFO, and may
    // not read a GUC themselves.
    crate::config::snapshot_gucs();
    // The address is bound once and needs a restart to change; the port
    // follows CONFIG SET port.
    // Everything else a connection uses is read from the snapshot as it is
    // needed, so a reload reaches new connections and the next AUTH.
    let port = crate::PORT.get() as u16;
    let listen_addr = crate::LISTEN_ADDRESS
        .get()
        .as_deref()
        .and_then(|s| s.to_str().ok())
        .unwrap_or("0.0.0.0")
        .to_string();
    let mut batch_size = crate::BATCH_SIZE.get().max(1) as usize;

    let (cmd_tx, cmd_rx) = mpsc::sync_channel::<DispatchMsg>(256);

    std::thread::spawn(move || accept_loop(port, cmd_tx, listen_addr));

    let mut last_expiry_scan = Instant::now();
    // What this worker last applied of `appendfsync`: nothing yet.
    let mut applied_fsync: Option<bool> = None;
    // When the event loop's next cron tick is due: on a fixed schedule, as
    // Redis's timer fires, however long each round's own work took.
    let mut next_cron = Instant::now() + crate::eventloop::CRON;

    loop {
        if BackgroundWorker::sigterm_received() {
            break;
        }
        // `pg_reload_conf()` or SIGHUP: read the configuration file again, as
        // a backend does between queries, and hand the result to the
        // connection threads.
        if BackgroundWorker::sighup_received() {
            crate::pg::reload_config();
            crate::config::snapshot_gucs();
            crate::acl::sync_password(crate::config::live_gucs().password().as_deref());
            batch_size = crate::BATCH_SIZE.get().max(1) as usize;
        }
        // The loop that stands for Redis's event loop wakes at its cron's
        // rate (`eventloop.rs`); the others only for work and the sweep.
        let owner = crate::eventloop::claim();
        let idle = if owner {
            next_cron.saturating_duration_since(Instant::now())
        } else {
            Duration::from_millis(250)
        };
        let received = cmd_rx.recv_timeout(idle);
        let woke = Instant::now();
        let mut served = match &received {
            Ok(DispatchMsg::Cmd(..)) => 1,
            Ok(DispatchMsg::Batch(cmds, ..)) => cmds.len() as u64,
            Ok(DispatchMsg::FireAndForget(..)) => 1,
            _ => 0,
        };
        match received {
            Ok(first) => match first {
                DispatchMsg::Move(keys, drains, tx) => {
                    run_move(&keys, &drains);
                    tx.send(()).ok();
                }
                DispatchMsg::Evict(tx) => {
                    crate::evict::perform();
                    tx.send(()).ok();
                }
                DispatchMsg::FireAndForget(cmd, db) => {
                    run_held(&[(cmd, db)], &[0], &[None], true);
                }
                DispatchMsg::Batch(cmds, origin, resp_tx, kind) => {
                    resp_tx.send(run_batch_msg(cmds, origin, kind)).ok();
                }
                // A script or a multi-step command batches with the others:
                // the batch then holds its databases exclusive (`plan_batch`).
                // The commands run one after another on this thread, so each
                // is still whole, and a table-backed batch shares one commit.
                DispatchMsg::Cmd(first_cmd, first_db, first_origin, first_resp_tx, first_look) => {
                    let mut cmds: Vec<(Command, u8)> = Vec::with_capacity(batch_size);
                    let mut looks: Vec<Option<Lookups>> = Vec::with_capacity(batch_size);
                    let mut origins: Vec<u64> = Vec::with_capacity(batch_size);
                    let mut txs: Vec<mpsc::SyncSender<Response>> = Vec::with_capacity(batch_size);
                    let mut faf_cmds: Vec<(Command, u8)> = Vec::new();
                    let mut pending_batch: PendingBatch = None;

                    cmds.push((first_cmd, first_db));
                    looks.push(first_look);
                    origins.push(first_origin);
                    txs.push(first_resp_tx);

                    while cmds.len() < batch_size {
                        match cmd_rx.try_recv() {
                            Ok(DispatchMsg::Cmd(c, d, o, tx, look)) => {
                                cmds.push((c, d));
                                looks.push(look);
                                origins.push(o);
                                txs.push(tx);
                            }
                            Ok(DispatchMsg::Batch(batch_cmds, batch_origin, batch_tx, kind)) => {
                                pending_batch = Some((batch_cmds, batch_origin, batch_tx, kind));
                                break;
                            }
                            Ok(DispatchMsg::FireAndForget(c, d)) => {
                                faf_cmds.push((c, d));
                            }
                            // Another connection's; independent of these.
                            Ok(DispatchMsg::Move(keys, drains, tx)) => {
                                run_move(&keys, &drains);
                                tx.send(()).ok();
                            }
                            Ok(DispatchMsg::Evict(tx)) => {
                                crate::evict::perform();
                                tx.send(()).ok();
                            }
                            Err(_) => break,
                        }
                    }

                    served = (cmds.len() + faf_cmds.len()) as u64;
                    let responses = run_held(&cmds, &origins, &looks, true);
                    for (tx, resp) in txs.into_iter().zip(responses) {
                        tx.send(resp).ok();
                    }

                    if !faf_cmds.is_empty() {
                        let zeros = vec![0; faf_cmds.len()];
                        run_held(&faf_cmds, &zeros, &vec![None; faf_cmds.len()], true);
                    }

                    if let Some((batch_cmds, batch_origin, batch_tx, kind)) = pending_batch {
                        batch_tx
                            .send(run_batch_msg(batch_cmds, batch_origin, kind))
                            .ok();
                    }
                }
            },
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                break;
            }
        }
        let cmd_usec = woke.elapsed().as_micros() as u64;
        let cron = Instant::now();

        // What this worker's commits wrote, for autovacuum to go by.
        crate::pg::report_table_stats();

        // `appendfsync`, from `redis.appendfsync` or a CONFIG SET: whether the
        // next round's commits wait for their WAL to reach disk.
        let fsync_always = crate::config::get_str("appendfsync") == "always";
        if applied_fsync != Some(fsync_always) {
            crate::pg::set_synchronous_commit(fsync_always);
            applied_fsync = Some(fsync_always);
        }

        // Redis keeps the tracking table to `tracking-table-max-keys` from
        // its cron as well as before each command, invalidating keys at
        // random to get back under it.
        crate::tracking::limit_used_slots();

        // And closes a subscriber held past its soft output limit for its
        // time, though no message has reached it since.
        if let Some(slots) = crate::pubsub_state() {
            crate::pubsub::enforce_limits(slots);
        }

        // Redis's `evictionTimeProc`: past the limit — a `CONFIG SET
        // maxmemory` below what is held, or a round that ran out of time —
        // eviction carries on with no command to start it.
        crate::evict::perform();

        // memory+snapshot databases whose interval has passed.
        crate::storage::snapshots_round();

        // Migrating databases move the keys nobody touched, a time-boxed
        // slice per round so commands keep their turn (docs/STORAGE.md).
        if crate::storage::any_migrating() {
            let until = Instant::now() + Duration::from_millis(50);
            for db in 0..crate::commands::NUM_DBS as u8 {
                while crate::storage::migrating(db)
                    && crate::dblock::try_hold_shared(db)
                        .is_some_and(|_held| crate::storage::sweep(db, 256))
                    && Instant::now() < until
                {}
            }
        }
        // Redis expires nothing while clients are paused: the keys wait for
        // the pause to end.
        // `DEBUG SET-ACTIVE-EXPIRE 0` stops it, leaving keys to expire as
        // they are read.
        if last_expiry_scan.elapsed() >= Duration::from_secs(1)
            && !crate::server::paused()
            && crate::server::active_expire()
        {
            last_expiry_scan = Instant::now();
            let cycle = Instant::now();
            // redis.kv_* only exist where CREATE EXTENSION has run, and the
            // worker connects to redis.database, which commonly has not. A
            // missing relation raises, which killed the worker on a loop.
            let sql_tables_exist = kv_tables_exist();
            let notify = crate::notify::flags();
            let names = notify & crate::notify::EXPIRED != 0 || crate::server::tracking_active();
            for db in 0u8..16 {
                // Shared, like a command: no script or transaction on the
                // database sees a key expire in the middle of it. One that
                // holds the database now is not waited for: its keys are
                // swept next round.
                let Some(held) = crate::dblock::try_hold_shared(db) else {
                    continue;
                };
                let (count, keys) = if let Some(slot) = crate::storage::slot(db) {
                    crate::shm::with_db(slot, |m| m.sweep_expired(names)).unwrap_or_default()
                } else if sql_tables_exist {
                    // A client's write can deadlock with the sweep, which
                    // deletes across a database's tables in one statement.
                    // Losing that is no reason to stop the worker: roll back,
                    // and the next tick sweeps the same keys.
                    let keys: Vec<Vec<u8>> = crate::pg::transaction_or_abort(|| {
                        Spi::connect_mut(|client| {
                            client
                                .update(
                                    &crate::commands::sql::sweep_expired(db as usize),
                                    None,
                                    &[],
                                )
                                .ok()
                                .map(|t| {
                                    t.filter_map(|r| r.get::<Vec<u8>>(1).ok().flatten())
                                        .collect()
                                })
                        })
                    })
                    .unwrap_or_default();
                    (keys.len(), keys)
                } else {
                    (0, Vec::new())
                };
                // Then the hash fields past their deadline (`hfe.rs`), in a
                // transaction of their own on the tables, so a deadlock lost
                // in one sweep does not undo the other.
                let fields = if let Some(slot) = crate::storage::slot(db) {
                    crate::shm::with_db(slot, |m| m.sweep_field_ttls()).unwrap_or_default()
                } else if sql_tables_exist && crate::hfe::sql_live(db) {
                    crate::pg::transaction_or_abort(|| {
                        Spi::connect_mut(|client| Some(crate::hfe::sweep(client, db)))
                    })
                    .unwrap_or_default()
                } else {
                    Vec::new()
                };
                drop(held);
                crate::server::count_expired(count as u64);
                crate::tracking::invalidate(&keys, 0);
                for key in keys {
                    crate::notify::emit(notify, crate::notify::EXPIRED, "expired", &key, db);
                }
                crate::hfe::report(db, &fields);
            }
            crate::latency::record(
                crate::latency::EXPIRE_CYCLE,
                cycle.elapsed().as_millis() as u64,
            );
        }
        crate::eventloop::cycle(owner, served, cmd_usec, cron.elapsed().as_micros() as u64);
        let now = Instant::now();
        if now >= next_cron {
            next_cron += crate::eventloop::CRON;
            // Far behind, after a long command: the next tick is a period on.
            if next_cron <= now {
                next_cron = now + crate::eventloop::CRON;
            }
        }
    }
    // Left on SIGTERM: shutdown or `redis.remove_workers`.
    crate::eventloop::release();
    crate::storage::worker_exiting();
}

/// Whether this database has the `redis.kv_*` tables the SQL expiry sweep needs.
///
/// Re-checked each tick rather than cached, so a worker that started before
/// `CREATE EXTENSION` begins sweeping once the tables appear, without a restart.
fn kv_tables_exist() -> bool {
    BackgroundWorker::transaction(kv_tables_present)
}

/// The catalog probe behind [`kv_tables_exist`], without the surrounding
/// transaction — callable from an ordinary backend, which is what lets a test
/// exercise it.
pub(crate) fn kv_tables_present() -> bool {
    Spi::get_one::<bool>("SELECT to_regclass('redis.kv_1') IS NOT NULL")
        .ok()
        .flatten()
        .unwrap_or(false)
}

/// The reply for a command PostgreSQL chose as a deadlock victim. Two workers'
/// batches can take the same rows in opposite orders — concurrent `SADD`s of
/// shared members do — and the victim did nothing wrong. `run_dispatch_batch`
/// re-runs it after its batch commits; a client only sees this if every retry
/// lost too.
const LOCK_CONFLICT: &str = "ERR deadlock detected between concurrent writes, retry the command";
const LOCK_CONFLICT_RETRIES: usize = 3;

/// The subtransaction xids a backend caches for its transaction:
/// PostgreSQL's `PGPROC_MAX_CACHED_SUBXIDS`.
const CACHED_SUBXIDS: usize = 64;

/// The reply for a PostgreSQL error raised while running a command, and the
/// line to log for it. Overflow gets Redis's wording; anything else is a bug in
/// a statement, so the client is told only that the command failed. Catching
/// the error stops PostgreSQL reporting it, so nothing else writes it down.
fn sql_error_response(caught: &pg_sys::panic::CaughtError) -> (Response, String) {
    let (code, message) = match caught {
        pg_sys::panic::CaughtError::PostgresError(e)
        | pg_sys::panic::CaughtError::ErrorReport(e)
        | pg_sys::panic::CaughtError::RustPanic { ereport: e, .. } => {
            (e.sql_error_code(), e.message().to_string())
        }
    };
    let log = format!("command failed: {message} (SQLSTATE {code:?})");
    match code {
        pg_sys::errcodes::PgSqlErrorCode::ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE => (
            Response::Error("ERR increment or decrement would overflow".to_string()),
            log,
        ),
        pg_sys::errcodes::PgSqlErrorCode::ERRCODE_T_R_DEADLOCK_DETECTED
        | pg_sys::errcodes::PgSqlErrorCode::ERRCODE_T_R_SERIALIZATION_FAILURE => {
            (Response::Error(LOCK_CONFLICT.to_string()), log)
        }
        _ => (
            Response::Error("ERR internal error executing the command".to_string()),
            log,
        ),
    }
}

/// Run a command in its own subtransaction (`pg::subtransaction`), keeping
/// its writes only if it succeeded, and answering an ERROR it raised as a
/// reply rather than a dead worker.
pub(crate) fn in_subtransaction<F: FnOnce() -> Response>(body: F) -> Response {
    let (response, raised) = crate::pg::subtransaction(
        body,
        |r| !matches!(r, Response::Error(_)),
        sql_error_response,
    );
    if let Some(log) = raised {
        pgrx::warning!("pg_redis: {log}");
    }
    response
}

/// A MULTI's queue: each command as parsed, or the error it parsed to, with
/// the line it came from.
type Queue = Vec<Result<(Command, Vec<Vec<u8>>), String>>;

/// Key-value pairs to write, grouped by database.
type PairsByDb = Vec<(u8, Vec<(Vec<u8>, Vec<u8>)>)>;

/// A batch whose every command is a plain `SET` or an `MSET`: one statement
/// per database writes them all, the last value of a key named twice
/// winning, as running them in order would leave it.
///
/// One statement is also what keeps concurrent batches from deadlocking.
/// Each statement locks its rows in key order (`Store::mset` sorts them), so
/// two workers' batches wait for each other at most one way round. Run as one
/// statement per command they could not: an `MSET` of random keys on one
/// worker and another on a second would each lock some rows and wait for
/// the other's, and PostgreSQL only breaks that after `deadlock_timeout`, a
/// second in which every worker queued behind them waits too.
fn plain_sets(cmds: &[(Command, u8)]) -> Option<PairsByDb> {
    let mut by_db: PairsByDb = Vec::new();
    for (cmd, db) in cmds {
        let pairs = match cmd {
            Command::Set {
                key,
                value,
                ex_ms: None,
                nx: false,
                xx: false,
                get: false,
                keepttl: false,
                ..
            } => vec![(key.clone(), value.clone())],
            Command::MSet { pairs } => pairs.clone(),
            _ => return None,
        };
        match by_db.iter_mut().find(|(d, _)| d == db) {
            Some((_, held)) => held.extend(pairs),
            None => by_db.push((*db, pairs)),
        }
    }
    Some(by_db)
}

/// Run a batch in one transaction with no subtransaction per command — the
/// begin, release and subxid each one costs — and commit it only if every
/// command succeeded. Anything else — an error reply, a raised error, a lost
/// lock — rolls the whole batch back and returns `None`, and the caller runs
/// it again the careful way, each command in its own subtransaction, which
/// answers the failing command and keeps the others' writes.
///
/// A batch of nothing but plain `SET`s and `MSET`s is written with one
/// statement per database (`Store::mset`, see `plain_sets`): what a burst of
/// clients setting keys turns into. Past `maxmemory` it is not: the careful
/// way refuses each command as it would on its own.
fn run_flat<F>(
    cmds: &[(Command, u8)],
    origins: &[u64],
    mut run: F,
) -> Option<Vec<(Response, Vec<Vec<u8>>)>>
where
    F: FnMut(&mut pgrx::spi::SpiClient<'_>, usize, &Command, u8) -> (Response, Vec<Vec<u8>>),
{
    use crate::store::Store;
    crate::pg::transaction_or_abort(|| {
        Spi::connect_mut(|client| {
            if let Some(by_db) = plain_sets(cmds) {
                if !crate::evict::make_room() {
                    return None;
                }
                for (db, pairs) in &by_db {
                    let mut store = crate::store::SqlStore {
                        client: &mut *client,
                        db: *db,
                    };
                    if store.mset(pairs).is_err() {
                        return None;
                    }
                }
                // Counted as each command would count itself.
                for (cmd, _) in cmds {
                    crate::dirty::add(crate::dirty::of(cmd, &Response::Ok));
                }
                return Some(cmds.iter().map(|_| (Response::Ok, Vec::new())).collect());
            }
            let mut out = Vec::with_capacity(cmds.len());
            for (i, ((cmd, db), origin)) in cmds.iter().zip(origins).enumerate() {
                crate::tracking::set_origin(*origin);
                let r = run(client, i, cmd, *db);
                if matches!(r.0, Response::Error(_)) {
                    return None;
                }
                out.push(r);
            }
            Some(out)
        })
    })
}

/// `retry_conflicts` re-runs a deadlock victim on its own once the batch has
/// committed. Right for a batch of independent commands from different
/// connections; wrong for an EXEC, whose commands must run in the order queued.
fn run_dispatch_batch(
    cmds: &[(Command, u8)],
    origins: &[u64],
    looks: &[Option<Lookups>],
    retry_conflicts: bool,
) -> Vec<Response> {
    // Whether one command is served from shared memory. Decided per command:
    // a batch may mix halves — commands from different connections, or a
    // MULTI that SELECTs across them — and a memory-half command must never
    // fall through to SQL, where it would land in `kv_N`, a table the memory
    // half never reads.
    let on_mem = |cmd: &Command, db: u8| crate::storage::slot(db).is_some() && !cmd.needs_sql();
    // A lookup on whichever backend serves its database: what keyspace
    // notifications and the lazy-free count ask around a command.
    let probe = |client: Option<&mut pgrx::spi::SpiClient<'_>>, d: u8, probe: Command| {
        if on_mem(&probe, d) {
            probe.execute_mem(d)
        } else if let Some(client) = client {
            probe.execute(client, d)
        } else {
            Response::Null
        }
    };
    // Whether a key is there.
    let exists = |client: Option<&mut pgrx::spi::SpiClient<'_>>, d: u8, k: &[u8]| {
        let r = probe(
            client,
            d,
            Command::Exists {
                keys: vec![k.to_vec()],
            },
        );
        matches!(r, Response::Integer(n) if n > 0)
    };
    // Whether each of `keys` is there, in one go: one statement for a
    // database in tables, however many keys a read named.
    let exists_many =
        |client: Option<&mut pgrx::spi::SpiClient<'_>>, d: u8, keys: &[Vec<u8>]| -> Vec<bool> {
            match client {
                Some(client) if crate::storage::slot(d).is_none() => {
                    let named: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
                    let kinds = Command::sql_key_kinds(client, d, &named);
                    keys.iter()
                        .map(|k| kinds.iter().any(|(held, kind)| held == k && kind.is_some()))
                        .collect()
                }
                _ => keys.iter().map(|k| exists(None, d, k)).collect(),
            }
        };
    // With each reply, the keys the command named as written and left as
    // they were: no WATCH is broken on them and no tracking client told.
    // `guarded`: in a subtransaction of its own (`in_subtransaction`), or
    // as a plain statement of a batch that `run_flat` can roll back whole.
    STEP_USEC.with_borrow_mut(Vec::clear);
    // Only an EXEC's steps are read (`slowlog_exec_steps`), and an EXEC is
    // never retried: a batch of other clients' commands skips the clock.
    let time_steps = !retry_conflicts;
    // Only a batch with a read lookup in it keeps tallies.
    TALLIES.with_borrow_mut(|t| {
        t.clear();
        if looks.iter().any(Option::is_some) {
            t.resize_with(cmds.len(), || None);
        }
    });
    let run_as = |client: &mut pgrx::spi::SpiClient<'_>,
                  i: usize,
                  cmd: &Command,
                  db: u8,
                  guarded: bool| {
        let started = Instant::now();
        let lazy = crate::lazyfree::before(cmd, db, &mut |d, c| probe(Some(&mut *client), d, c));
        let before = crate::notify::before(cmd, db, &mut |d, k| exists(Some(&mut *client), d, k));
        let r = if on_mem(cmd, db) {
            cmd.execute_mem(db)
        } else if guarded {
            in_subtransaction(|| cmd.execute(client, db))
        } else {
            crate::pg::statement(|| cmd.execute(client, db))
        };
        crate::notify::after(before, cmd, db, &r, &mut |d, k| {
            exists(Some(&mut *client), d, k)
        });
        crate::lazyfree::after(lazy, &r);
        if let Some(l) = looks.get(i).and_then(Option::as_ref) {
            let t = keystats::tally(db, l, &r, &mut |d, k| exists_many(Some(&mut *client), d, k));
            TALLIES.with_borrow_mut(|v| {
                if let Some(slot) = v.get_mut(i) {
                    *slot = Some(t);
                }
            });
        }
        STEP_USEC.with_borrow_mut(|t| t.push(started.elapsed().as_micros() as i64));
        (r, crate::notify::take_untouched())
    };
    let run = |client: &mut pgrx::spi::SpiClient<'_>, i: usize, cmd: &Command, db: u8| {
        run_as(client, i, cmd, db, true)
    };
    // The flat path's conditions: every command on tables, so a rollback
    // undoes all of it; none with an effect outside the database during the
    // run (`needs_sql` names those: PUBLISH, scripts, blocking commands, the
    // composites); and no keyspace events, which go out as a command runs.
    let flat_ok = cmds.len() > 1
        && crate::notify::flags() == 0
        && cmds
            .iter()
            .all(|(cmd, db)| !on_mem(cmd, *db) && !cmd.needs_sql());
    let flat = if flat_ok {
        run_flat(cmds, origins, |client, i, cmd, db| {
            run_as(client, i, cmd, db, false)
        })
    } else {
        None
    };
    let ran: Vec<(Response, Vec<Vec<u8>>)> = if let Some(ran) = flat {
        ran
    } else if cmds.iter().all(|(cmd, db)| on_mem(cmd, *db)) {
        crate::pg::use_top_memory_context();
        cmds.iter()
            .zip(origins)
            .enumerate()
            .map(|(i, ((cmd, db), origin))| {
                crate::tracking::set_origin(*origin);
                // One reading of the clock for the whole command, Redis's
                // `commandTimeSnapshot`: its expiry checks and access times
                // otherwise read it again for every key.
                let _now = crate::server::freeze_time();
                let started = time_steps.then(Instant::now);
                let lazy = crate::lazyfree::before(cmd, *db, &mut |d, c| probe(None, d, c));
                let before = crate::notify::before(cmd, *db, &mut |d, k| exists(None, d, k));
                let r = cmd.execute_mem(*db);
                if let Some(started) = started {
                    STEP_USEC.with_borrow_mut(|t| t.push(started.elapsed().as_micros() as i64));
                }
                crate::notify::after(before, cmd, *db, &r, &mut |d, k| exists(None, d, k));
                crate::lazyfree::after(lazy, &r);
                if let Some(l) = looks.get(i).and_then(Option::as_ref) {
                    let t = keystats::tally(*db, l, &r, &mut |d, k| exists_many(None, d, k));
                    TALLIES.with_borrow_mut(|v| {
                        if let Some(slot) = v.get_mut(i) {
                            *slot = Some(t);
                        }
                    });
                }
                (r, crate::notify::take_untouched())
            })
            .collect()
    } else if cmds.len() == 1 {
        // Still a subtransaction with no sibling to protect: an SPI error
        // unwinds by longjmp past the `Err` arms that look like they handle it
        // and kills the worker. The routed-table INSERT reaches user tables
        // this extension never validated, so it is a reachable path.
        let (cmd, db) = &cmds[0];
        crate::tracking::set_origin(origins[0]);
        vec![BackgroundWorker::transaction(|| {
            Spi::connect_mut(|client| run(client, 0, cmd, *db))
        })]
    } else {
        // Each command's subtransaction takes an xid, and a backend caches 64
        // of a transaction's (`PGPROC_MAX_CACHED_SUBXIDS`); one more and the
        // cache overflows, and every other backend's snapshot then checks
        // visibility through `pg_subtrans` until the transaction ends.
        // Independent commands commit in groups that fit. An EXEC's are one
        // transaction, as Redis runs them, whatever it costs.
        let group = if retry_conflicts {
            CACHED_SUBXIDS
        } else {
            cmds.len()
        };
        let at: Vec<usize> = (0..cmds.len()).collect();
        at.chunks(group)
            .flat_map(|at| {
                BackgroundWorker::transaction(|| {
                    Spi::connect_mut(|client| {
                        at.iter()
                            .map(|&i| {
                                let (cmd, db) = &cmds[i];
                                crate::tracking::set_origin(origins[i]);
                                run(client, i, cmd, *db)
                            })
                            .collect::<Vec<_>>()
                    })
                })
            })
            .collect()
    };
    let (mut responses, mut untouched): (Vec<Response>, Vec<Vec<Vec<u8>>>) =
        ran.into_iter().unzip();
    // Retried after the commit, not inside the batch: the locks the batch's
    // earlier commands took are held until then, so an immediate retry would
    // wait on the same peer and lose the same way.
    if retry_conflicts {
        for (i, (cmd, db)) in cmds.iter().enumerate() {
            let mut attempts = 0;
            while attempts < LOCK_CONFLICT_RETRIES
                && matches!(&responses[i], Response::Error(e) if e == LOCK_CONFLICT)
            {
                attempts += 1;
                crate::tracking::set_origin(origins[i]);
                (responses[i], untouched[i]) = BackgroundWorker::transaction(|| {
                    Spi::connect_mut(|client| run(client, i, cmd, *db))
                });
            }
        }
    }
    // Each command's lookups, from the run that stood.
    keystats::apply_all(TALLIES.take().into_iter().flatten());
    publish_writes(cmds, &responses, &untouched, origins);
    responses
}

/// After a run: break the WATCHes on what it wrote, on every worker, and send
/// tracking clients their invalidations.
fn publish_writes(
    cmds: &[(Command, u8)],
    responses: &[Response],
    untouched: &[Vec<Vec<u8>>],
    origins: &[u64],
) {
    let mut w = writes_of(cmds, responses, untouched, origins);
    // What scripts' sub-commands wrote, recorded as they ran.
    for (origin, target) in crate::scripting::take_writes() {
        match target {
            None => w.all = true,
            Some((d, key)) => w.keys.push((d, key, Some(origin))),
        }
    }
    w.publish();
}

/// What a run wrote, worked out from its commands and their replies: the
/// WATCHes it breaks and what tracking clients are told. Worked out apart
/// from being published so `sqlapi` can hold a logged database's writes back
/// until the transaction that made them commits: published earlier, a WATCH
/// taken in between would read the old value and never see it change.
#[derive(Default)]
pub(crate) struct Writes {
    /// Databases whose flush epoch moves.
    epochs: Vec<u8>,
    /// Every WATCH breaks: a command whose keys cannot be listed.
    all: bool,
    /// Each key written, with the client to credit when tracking clients are
    /// told (`None`: the command failed, which breaks WATCHes and tells no one).
    keys: Vec<(u8, Vec<u8>, Option<u64>)>,
    /// The tracking table empties.
    flushed: bool,
}

pub(crate) fn writes_of(
    cmds: &[(Command, u8)],
    responses: &[Response],
    untouched: &[Vec<Vec<u8>>],
    origins: &[u64],
) -> Writes {
    let mut w = Writes::default();
    for (i, (((cmd, db), resp), origin)) in cmds.iter().zip(responses).zip(origins).enumerate() {
        if wrote_nothing(cmd, resp) {
            continue;
        }
        let failed = matches!(resp, Response::Error(_));
        match cmd {
            Command::FlushDb { .. } => w.epochs.push(*db),
            Command::FlushAll { .. } => w.epochs.extend(0..crate::commands::NUM_DBS as u8),
            _ => {}
        }
        if matches!(cmd, Command::FlushDb { .. } | Command::FlushAll { .. }) && !failed {
            w.flushed = true;
        }
        match watch_targets(cmd, *db) {
            None => w.all = true,
            Some(keys) => {
                for (d, key) in keys {
                    if d == *db && untouched.get(i).is_some_and(|u| u.contains(&key)) {
                        continue;
                    }
                    w.keys.push((d, key, (!failed).then_some(*origin)));
                }
            }
        }
    }
    w
}

impl Writes {
    pub(crate) fn is_empty(&self) -> bool {
        self.epochs.is_empty() && !self.all && self.keys.is_empty() && !self.flushed
    }

    pub(crate) fn append(&mut self, mut other: Writes) {
        self.epochs.append(&mut other.epochs);
        self.all |= other.all;
        self.keys.append(&mut other.keys);
        self.flushed |= other.flushed;
    }

    /// Break the WATCHes, on every worker, and tell tracking clients.
    pub(crate) fn publish(self) {
        let Some(watch_ctl) = crate::watch_state() else {
            return;
        };
        let tracking = crate::server::tracking_active();
        for db in &self.epochs {
            crate::server::bump_flush_epoch(*db);
        }
        if self.all {
            crate::watch::bump_all(watch_ctl);
        }
        // What each client wrote, for the tracking invalidations: grouped by
        // client, so a transaction's BCAST messages carry all its keys, one
        // message per prefix, as Redis sends them.
        let mut written: Vec<(u64, Vec<Vec<u8>>)> = Vec::new();
        for (d, key, origin) in self.keys {
            crate::watch::bump(watch_ctl, d, &key);
            if let (true, Some(origin)) = (tracking, origin) {
                match written.last_mut() {
                    Some((o, keys)) if *o == origin => keys.push(key),
                    _ => written.push((origin, vec![key])),
                }
            }
        }
        // A flush empties the tracking table even with nobody tracking now.
        if self.flushed {
            crate::tracking::invalidate_all();
        }
        if tracking {
            for (origin, keys) in written {
                crate::tracking::invalidate(&keys, origin);
            }
        }
    }
}

/// A blocking try that found nothing wrote nothing; bumping its keys would
/// abort a WATCH on a list nobody touched.
pub(crate) fn wrote_nothing(cmd: &Command, resp: &Response) -> bool {
    matches!(cmd, Command::Block(_) | Command::BlockTry { .. })
        && matches!(
            resp,
            Response::NullArray | Response::Null | Response::Error(_)
        )
}

/// The keys a command may have written, by database — `None` when it writes
/// keys it cannot name and every WATCH must be invalidated.
pub(crate) fn watch_targets(cmd: &Command, db: u8) -> Option<Vec<(u8, Vec<u8>)>> {
    let owned = |v: Vec<(u8, &[u8])>| v.into_iter().map(|(d, k)| (d, k.to_vec())).collect();
    match cmd {
        Command::Block(op) | Command::BlockTry { op, .. } => Some(owned(op.write_targets(db))),
        // A flush breaks the WATCH on every key that existed, through the
        // flush epoch, not the per-key counters.
        Command::FlushDb { .. } | Command::FlushAll { .. } => Some(Vec::new()),
        // SWAPDB breaks the WATCH on the keys it moved itself.
        Command::Composite(crate::composite::Op::SwapDb { .. }) => Some(Vec::new()),
        // A composite names the database of each key it may write.
        Command::Composite(op) if op.touches_everything() => None,
        Command::Composite(op) => Some(owned(op.write_targets(db))),
        // A script's writes are recorded by its sub-commands as they run.
        Command::Script(_) => Some(Vec::new()),
        _ => {
            // COPY ... DB n writes its destination in the other database.
            let write_db = match cmd {
                Command::Copy {
                    db: Some(target), ..
                } => *target,
                _ => db,
            };
            Some(
                cmd.write_keys()
                    .into_iter()
                    .map(|k| (write_db, k.to_vec()))
                    .collect(),
            )
        }
    }
}

/// A listener on `addr:port`, shared with the other workers' through
/// `SO_REUSEPORT`, which the kernel spreads connections across.
pub(crate) fn bind_listener(listen_addr: &str, port: u16) -> std::io::Result<TcpListener> {
    let addr: SocketAddr = format!("{listen_addr}:{port}")
        .parse()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let socket = Socket::new(Domain::IPV4, Type::STREAM, None)?;
    if let Err(e) = socket.set_reuse_address(true) {
        eprintln!("pg_redis: SO_REUSEADDR failed: {}", e);
    }
    socket.set_reuse_port(true)?;
    socket.bind(&addr.into())?;
    socket.listen(128)?;
    Ok(socket.into())
}

/// Accept connections on the port `CONFIG GET port` names: bound at start,
/// moved when `CONFIG SET port` changes it, closed at 0, as Redis does.
fn accept_loop(port: u16, cmd_tx: mpsc::SyncSender<DispatchMsg>, listen_addr: String) {
    let conn_count = Arc::new(AtomicUsize::new(0));
    let mut bound: Option<(u16, TcpListener)> = None;
    loop {
        let want = u16::try_from(crate::config::get_i64("port")).unwrap_or(port);
        if bound.as_ref().map(|(p, _)| *p) != Some(want) {
            bound = None;
            if want != 0 {
                match bind_listener(&listen_addr, want) {
                    Ok(l) => {
                        // The Redis port bypasses PostgreSQL authentication
                        // entirely: whoever reaches it gets read/write access
                        // to every redis.* table through the worker's own
                        // privileges. Binding it off-host without a password
                        // is almost never intended.
                        let loopback = l.local_addr().is_ok_and(|a| a.ip().is_loopback());
                        if crate::acl::current().default_open() && !loopback {
                            eprintln!(
                                "pg_redis: WARNING listening on {listen_addr}:{want} with no redis.password set — \
                                 any host that can reach this port has full access to redis.* data"
                            );
                        }
                        bound = Some((want, l));
                    }
                    Err(e) => {
                        eprintln!("pg_redis: failed to listen on {listen_addr}:{want}: {e}");
                        std::thread::sleep(Duration::from_secs(1));
                        continue;
                    }
                }
            }
        }
        let Some((_, listener)) = &bound else {
            std::thread::sleep(Duration::from_millis(250));
            continue;
        };
        // In slices, so a changed port is noticed between connections.
        if !crate::sys::wait_readable(listener, Duration::from_millis(250)) {
            continue;
        }
        match listener.accept() {
            Ok((s, _)) => {
                let settings = crate::config::live_gucs();
                if conn_count.load(Ordering::Relaxed) >= settings.maxclients.max(1) as usize {
                    if let Ok(mut w) = s.try_clone() {
                        write_error(&mut w, "max clients reached").ok();
                    }
                    continue;
                }
                if let Err(e) = s.set_read_timeout(Some(Duration::from_secs(30))) {
                    eprintln!("pg_redis: set_read_timeout failed: {}", e);
                }
                if let Err(e) = s.set_nodelay(true) {
                    eprintln!("pg_redis: set_nodelay failed: {}", e);
                }
                let tx = cmd_tx.clone();
                let counter = Arc::clone(&conn_count);
                let default_db = settings.default_db;
                counter.fetch_add(1, Ordering::Relaxed);
                std::thread::spawn(move || {
                    conn_loop(s, tx, default_db);
                    counter.fetch_sub(1, Ordering::Relaxed);
                });
            }
            Err(e) => {
                eprintln!("pg_redis: accept error: {}", e);
            }
        }
    }
}

fn conn_loop(stream: TcpStream, cmd_tx: mpsc::SyncSender<DispatchMsg>, default_db: u8) {
    let write_stream = match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let addr = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_default();
    let laddr = stream
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or_default();
    let fd = {
        use std::os::fd::AsRawFd;
        stream.as_raw_fd()
    };
    let client = crate::server::ClientHandle::register(&addr, &laddr, fd);
    // Waits happen between commands, in the poll below; a read only starts
    // once data is there, so no timeout is needed mid-command.
    stream.set_read_timeout(None).ok();
    let mut writer = ConnWriter::new(write_stream);
    let mut parser = RespParser::new(stream);
    let mut reply_mode = crate::admin::ReplyMode::On;
    let mut in_flight: Option<InFlight> = None;
    let mut db = default_db;
    let mut proto: u8 = 2;
    // The ACL user, and whether the connection has authenticated: at once
    // when the default user is on and needs no password.
    let mut session = crate::acl::Session::new();
    client.set_user(session.serial);
    let mut multi = false;
    // Queued commands with the lines they came from, which MONITOR shows
    // when EXEC runs them.
    let mut queue: Queue = Vec::new();
    let mut watched: HashMap<(u8, Vec<u8>), Watched> = HashMap::new();
    // RESP3: a subscribed connection stays in this loop, running any command,
    // with its messages delivered between commands as push frames. RESP2 has
    // a subscribe mode of its own instead (`subscribe_loop`).
    let mut sub_slot: Option<usize> = None;
    // Whether `sub_slot` listens on this client's tracking channel.
    let mut track_sub = false;
    // Whether another client's invalidations are redirected here.
    let mut redirect_target = false;
    CONN_CLIENT.with(|c| c.set(client.id));
    client.set_proto(2);

    'conn: loop {
        // Replies wait for the rest of a pipeline only while its commands
        // are being answered.
        writer.more_input = false;
        if let Some(job) = in_flight.take() {
            // Normally done as the reply was flushed; here for one that
            // never was.
            writer.remember_read();
            let client_cmd = job
                .args
                .first()
                .is_some_and(|a| a.eq_ignore_ascii_case(b"CLIENT"));
            crate::tracking::command_done(&client, client_cmd, multi);
            finish(job, &client);
            client.unblock_answered();
        }
        if sub_slot.is_none() {
            track_sub = false;
        }
        // A RESP3 client hears invalidations on its own channel: its own
        // when it tracks, and those redirected to it.
        adopt_handoff(
            &mut sub_slot,
            &mut track_sub,
            &mut redirect_target,
            &mut writer,
            &client,
            proto,
        );
        if proto == 3 && !track_sub && (redirect_target || tracking_on(&client)) {
            track_sub = listen_for_invalidations(&mut sub_slot, &client);
        }
        if let Some(s) = client.slot() {
            s.track_listening
                .store(u32::from(track_sub), std::sync::atomic::Ordering::Release);
        }
        client.set_qbuf(0);
        // A client that hung up may have left a pipeline in the read buffer.
        // Redis drops it with the client; running it would land writes after
        // the client — and whoever runs next — believes the connection gone.
        if writer.broken || client.killed() {
            break;
        }
        if !subscriptions_still_allowed(&client, &session, sub_slot) {
            break;
        }
        // Between commands, wait in short slices so a CLIENT KILL from any
        // worker, or the `timeout` setting, is noticed while the client idles.
        if let Some(idx) = sub_slot {
            deliver_messages(&mut writer, idx, proto);
        }
        if !parser.has_buffered() {
            let idle_since = std::time::Instant::now();
            // Started once the client goes quiet, and dropped at the block's
            // end, before the next command can free the slot it sleeps on.
            let mut watch: Option<MessageWatch> = None;
            loop {
                adopt_handoff(
                    &mut sub_slot,
                    &mut track_sub,
                    &mut redirect_target,
                    &mut writer,
                    &client,
                    proto,
                );
                let ready = match (sub_slot, crate::pubsub_state()) {
                    // Wait on the client and the messages together: a
                    // SUBSCRIBE is read the moment it arrives, so a PUBLISH
                    // sent after it finds it in place, as in Redis.
                    (Some(idx), Some(slots)) => {
                        if watch.as_ref().is_some_and(|w| w.idx != idx) {
                            watch = None;
                        }
                        if watch.is_none() {
                            if parser.wait_readable(Duration::ZERO) {
                                true
                            } else {
                                let tail = crate::pubsub::current_tail(slots, idx);
                                watch = MessageWatch::start(slots, idx).ok();
                                if watch.is_none() {
                                    // Nothing to wait on but the socket: the
                                    // old slices, in which messages still move.
                                    crate::pubsub::wait_for_message(
                                        slots,
                                        idx,
                                        tail,
                                        SUBSCRIBE_POLL,
                                    );
                                    deliver_messages(&mut writer, idx, proto);
                                    parser.wait_readable(Duration::ZERO)
                                } else {
                                    // Published before the watch began.
                                    deliver_messages(&mut writer, idx, proto);
                                    false
                                }
                            }
                        } else if let Some(w) = watch.as_mut() {
                            let (client_ready, message) =
                                parser.wait_readable_or(&w.woken, SUBSCRIBE_RECHECK);
                            if message {
                                w.clear();
                                deliver_messages(&mut writer, idx, proto);
                            }
                            client_ready
                        } else {
                            false
                        }
                    }
                    _ => {
                        watch = None;
                        parser.wait_readable(Duration::from_millis(100))
                    }
                };
                if ready {
                    break;
                }
                if client.killed() || writer.broken {
                    break 'conn;
                }
                if !subscriptions_still_allowed(&client, &session, sub_slot) {
                    break 'conn;
                }
                // Redis never times out a subscriber.
                let timeout = crate::config::get_i64("timeout");
                if sub_slot.is_none()
                    && timeout > 0
                    && idle_since.elapsed().as_secs() as i64 >= timeout
                {
                    break 'conn;
                }
            }
        }
        parser.set_authenticated(!crate::acl::current().auth_required(&session));
        let parts = match parser.read_command() {
            Ok(p) if p.is_empty() => continue,
            Ok(p) => p,
            Err(e) => {
                // A malformed request is answered before the connection
                // closes, so the client learns why.
                if let Some(reason) = crate::resp::protocol_error_reason(&e) {
                    reply(&mut writer, |w| write_error(w, &reason));
                }
                break;
            }
        };

        let cmd_name = parts
            .first()
            .map(|p| String::from_utf8_lossy(p).to_uppercase())
            .unwrap_or_default();
        writer.more_input = parser.has_buffered();

        // What `CLIENT LIST` reports as this client's query buffer while the
        // command runs: the command as it came over the wire.
        client.set_qbuf(
            parts
                .iter()
                .map(|p| p.len() + 5 + p.len().to_string().len())
                .sum::<usize>()
                + 3
                + parts.len().to_string().len(),
        );
        let counted = stat_name(&parts);
        // Queued commands are never paused: only the EXEC that runs them is.
        let queueing = multi && !matches!(cmd_name.as_str(), "EXEC" | "DISCARD" | "RESET" | "QUIT");
        if !queueing {
            wait_while_paused(&client, || {
                pause_holds(&parts, &counted, multi.then_some(&queue), &cmd_tx)
            });
            if crate::storage::any_migrating() {
                migrate_first(
                    &cmd_tx,
                    db,
                    &parts,
                    (multi && cmd_name == "EXEC").then_some(&queue),
                );
            }
        }
        client.touch(&counted, db);
        crate::resp::REPLIED_ERROR.with(|e| e.set(false));
        crate::resp::REPLIED_REJECTION.with(|e| e.set(false));
        // CLIENT REPLY: SKIP drops this one reply, OFF every reply until ON —
        // and ON itself answers, which the admin arm unmutes for.
        writer.muted = !matches!(reply_mode, crate::admin::ReplyMode::On);
        if reply_mode == crate::admin::ReplyMode::Skip {
            reply_mode = crate::admin::ReplyMode::On;
        }
        let known = stat_index(&counted);
        in_flight = Some(InFlight {
            started: std::time::Instant::now(),
            stat: known,
            rejected: false,
            args: parts.clone(),
            db,
            queued: queueing,
            exec: Vec::new(),
        });
        writer.pending_read = Some(PendingRead {
            slot: client.slot(),
            id: client.id,
            // Only a client that tracks has its reads remembered, and only
            // CLIENT TRACKING, which is not a read, turns that on.
            args: if tracking_on(&client) {
                parts.clone()
            } else {
                Vec::new()
            },
            multi,
            exec: Vec::new(),
        });

        // The ACL, once the connection is past AUTH: Redis checks it after a
        // command's name and arity and before anything runs or is queued,
        // so a refused command inside MULTI flags the transaction.
        if !crate::acl::current().auth_required(&session) {
            match crate::acl::evaluate(session.serial, &parts) {
                crate::acl::Verdict::Allowed => {}
                crate::acl::Verdict::Gone => break 'conn,
                crate::acl::Verdict::Denied(d) => {
                    let ctx = if multi {
                        crate::acl::Context::Multi
                    } else {
                        crate::acl::Context::Toplevel
                    };
                    crate::acl::record_denial(&d, ctx, client.id);
                    if let Some(job) = in_flight.as_mut() {
                        job.rejected = true;
                    }
                    let msg = format!("NOPERM {}", d.message(false));
                    if cmd_name == "EXEC" {
                        // `rejectCommand` on EXEC: `execCommandAbort`.
                        multi = false;
                        queue.clear();
                        watched.clear();
                        let abort = format!("EXECABORT Transaction discarded because of: {msg}");
                        reply(&mut writer, |w| write_error(w, &abort));
                        continue;
                    }
                    if multi {
                        queue.push(Err(msg.clone()));
                    }
                    reply(&mut writer, |w| write_error(w, &msg));
                    continue;
                }
            }
            if !multi && let Some(e) = crate::acl::sort_denied(session.serial, &parts) {
                reply(&mut writer, |w| write_error(w, e));
                continue;
            }
        }

        // A script that has run past `busy-reply-threshold` holds a
        // dispatcher; until it ends, only the commands meant for that moment
        // — SCRIPT KILL, FUNCTION STATS, the transaction verbs — are let
        // through, as Redis lets them.
        if let Some(eval) =
            crate::server::busy_script(|| crate::config::get_i64("busy-reply-threshold"))
            && !crate::scripting::allowed_while_busy(&parts)
        {
            if let Some(job) = in_flight.as_mut() {
                job.rejected = true;
            }
            let msg = if eval {
                "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE."
            } else {
                "BUSY Redis is busy running a script. You can only call FUNCTION KILL or SHUTDOWN NOSAVE."
            };
            if multi && cmd_name == "EXEC" {
                // `execCommandAbort`: the transaction is over.
                multi = false;
                queue.clear();
                watched.clear();
                let abort = format!("EXECABORT Transaction discarded because of: {msg}");
                reply(&mut writer, |w| write_error(w, &abort));
                continue;
            }
            if multi {
                // `rejectCommand` flags the transaction, so EXEC aborts.
                queue.push(Err(msg.to_string()));
            }
            reply(&mut writer, |w| write_error(w, msg));
            continue;
        }

        // `min-replicas-to-write` with no replicas to count: a write is
        // refused as Redis's `processCommand` refuses it, queued or not.
        if crate::server::too_few_replicas() && crate::scripting::flagged(&parts, "write") {
            let msg = crate::scripting::NOREPLICAS;
            if multi {
                queue.push(Err(msg.to_string()));
            }
            reply(&mut writer, |w| write_error(w, msg));
            continue;
        }

        // RESET and QUIT act immediately even inside MULTI, as in Redis.
        if multi && !matches!(cmd_name.as_str(), "RESET" | "QUIT") {
            match cmd_name.as_str() {
                "EXEC" => {
                    multi = false;
                    let has_errors = queue.iter().any(|r| r.is_err());
                    if has_errors {
                        feed_monitors(&parts, db, &client);
                        queue.clear();
                        watched.clear();
                        write_error(
                            &mut writer,
                            "EXECABORT Transaction discarded because of previous errors.",
                        )
                        .ok();
                        flush(&mut writer);
                        continue;
                    }
                    // An EXEC carrying a command that may grow memory is
                    // itself refused past the limit (`execCommandAbort`).
                    let mut at = db;
                    let oom = queue.iter().flatten().any(|(c, _)| {
                        if let Command::Select { db: selected } = c {
                            at = *selected;
                        }
                        refused_for_memory(c, at)
                    });
                    if oom {
                        feed_monitors(&parts, db, &client);
                        queue.clear();
                        watched.clear();
                        let e =
                            format!("EXECABORT Transaction discarded because of: {}", oom_text());
                        write_error(&mut writer, &e).ok();
                        flush(&mut writer);
                        continue;
                    }
                    // Re-read the shared counters: any worker may have written
                    // one of these keys since WATCH snapshotted it. Checked
                    // again by the dispatcher once it holds the databases.
                    let watches: Vec<((u8, Vec<u8>), Watched)> = watched.drain().collect();
                    let watch_dirty = watch_broken(&watches);
                    // A queued SELECT moves every command after it, and the
                    // connection itself once the transaction has run. Each
                    // command is checked against the ACL again: the rules may
                    // have changed since it was queued (`execCommand`).
                    let mut exec_db = db;
                    let mut lines: Vec<(Vec<Vec<u8>>, u8)> = Vec::new();
                    let mut refused: Vec<Option<String>> = Vec::new();
                    let mut cmds: Vec<(Command, u8)> = Vec::new();
                    for (cmd, line) in queue.drain(..).filter_map(|r| r.ok()) {
                        let at = exec_db;
                        let no = match crate::acl::evaluate(session.serial, &line) {
                            crate::acl::Verdict::Denied(d) => {
                                crate::acl::record_denial(
                                    &d,
                                    crate::acl::Context::Multi,
                                    client.id,
                                );
                                Some(d.exec_message())
                            }
                            _ => crate::acl::sort_denied(session.serial, &line).map(str::to_string),
                        };
                        // A queued AUTH runs in its turn, as Redis runs it:
                        // the commands after it are checked as its user.
                        let no = match (&no, &cmd) {
                            (None, Command::Auth { user, password }) => exec_auth(
                                &mut session,
                                &client,
                                user.as_deref(),
                                password,
                                &line[0],
                            ),
                            _ => no,
                        };
                        if no.is_none()
                            && let Command::Select { db: selected } = &cmd
                        {
                            exec_db = *selected;
                        }
                        lines.push((line, at));
                        if no.is_none() {
                            cmds.push((cmd, at));
                        }
                        refused.push(no);
                    }
                    if !watch_dirty {
                        for ((line, at), no) in lines.iter().zip(&refused) {
                            if no.is_none() {
                                feed_monitors(line, *at, &client);
                            }
                        }
                    }
                    feed_monitors(&parts, db, &client);
                    if watch_dirty {
                        if proto == 3 {
                            write!(&mut writer, "_\r\n").ok();
                        } else {
                            write_null_array(&mut writer).ok();
                        }
                        flush(&mut writer);
                        continue;
                    }
                    if let Some(job) = in_flight.as_mut() {
                        job.exec = lines.clone();
                    }
                    // The reads the transaction runs are remembered for
                    // tracking as each runs in Redis, before EXEC replies.
                    if let Some(p) = writer.pending_read.as_mut() {
                        p.exec = lines
                            .iter()
                            .zip(&refused)
                            .filter(|(_, no)| no.is_none())
                            .map(|((line, _), _)| line.clone())
                            .collect();
                    }
                    let unblocks: Option<Vec<(u8, Vec<u8>)>> = crate::server::waiters_active()
                        .then(|| {
                            cmds.iter()
                                .filter_map(|(c, d)| watch_targets(c, *d))
                                .flatten()
                                .collect()
                        });
                    // A RESP3 transaction may change the connection's own
                    // subscriptions. Those commands run here, in order: the
                    // commands around them go to the dispatcher in segments,
                    // so each sees the subscriptions the ones before it left.
                    if proto == 3 && cmds.iter().any(|(c, _)| subscription_command(c)) {
                        write_array_header(&mut writer, lines.len()).ok();
                        let mut segment: Vec<(Command, u8)> = Vec::new();
                        let mut segment_lines: Vec<Vec<Vec<u8>>> = Vec::new();
                        let mut ok = true;
                        let run_segment =
                            |segment: &mut Vec<(Command, u8)>,
                             lines: &mut Vec<Vec<Vec<u8>>>,
                             writer: &mut ConnWriter| {
                                if segment.is_empty() {
                                    return true;
                                }
                                let (tx, rx) = mpsc::sync_channel(1);
                                if cmd_tx
                                    .send(DispatchMsg::Batch(
                                        std::mem::take(segment),
                                        client.id,
                                        tx,
                                        // Checked above; the segments around
                                        // a subscription each run atomically.
                                        BatchKind::Exec(Vec::new(), lines.clone()),
                                    ))
                                    .is_err()
                                {
                                    return false;
                                }
                                let Ok(Some(responses)) = rx.recv() else {
                                    return false;
                                };
                                for (resp, line) in responses.into_iter().zip(lines.drain(..)) {
                                    count_exec_step(&line, matches!(resp, Response::Error(_)));
                                    write_reply(writer, resp, &line, proto).ok();
                                }
                                true
                            };
                        let mut queued = cmds.into_iter();
                        for ((line, _), no) in lines.iter().zip(&refused) {
                            if let Some(e) = no {
                                ok &= run_segment(&mut segment, &mut segment_lines, &mut writer);
                                exec_refusal(&mut writer, line, e);
                                continue;
                            }
                            let Some((cmd, d)) = queued.next() else { break };
                            if !subscription_command(&cmd) {
                                segment.push((cmd, d));
                                segment_lines.push(line.clone());
                                continue;
                            }
                            ok &= run_segment(&mut segment, &mut segment_lines, &mut writer);
                            match &cmd {
                                Command::Subscribe { channels } => subscribe_in_place(
                                    &mut writer,
                                    &mut sub_slot,
                                    channels,
                                    SubKind::Channel,
                                    proto,
                                    &client,
                                ),
                                Command::PSubscribe { patterns } => subscribe_in_place(
                                    &mut writer,
                                    &mut sub_slot,
                                    patterns,
                                    SubKind::Pattern,
                                    proto,
                                    &client,
                                ),
                                Command::SSubscribe { channels } => {
                                    let stored: Vec<Vec<u8>> = channels
                                        .iter()
                                        .map(|c| crate::pubsub::shard_name(c))
                                        .collect();
                                    subscribe_in_place(
                                        &mut writer,
                                        &mut sub_slot,
                                        &stored,
                                        SubKind::Shard,
                                        proto,
                                        &client,
                                    )
                                }
                                _ => unsubscribe_here(
                                    &mut writer,
                                    &cmd,
                                    &mut sub_slot,
                                    proto,
                                    &client,
                                ),
                            }
                        }
                        ok &= run_segment(&mut segment, &mut segment_lines, &mut writer);
                        if !ok {
                            break;
                        }
                        settle(unblocks, true);
                        db = exec_db;
                        crate::resp::REPLIED_ERROR.with(|e| e.set(false));
                        crate::resp::REPLIED_REJECTION.with(|e| e.set(false));
                        flush(&mut writer);
                        continue;
                    }
                    let (resp_tx, resp_rx) = mpsc::sync_channel(1);
                    if cmd_tx
                        .send(DispatchMsg::Batch(
                            cmds,
                            client.id,
                            resp_tx,
                            BatchKind::Exec(
                                watches,
                                lines
                                    .iter()
                                    .zip(&refused)
                                    .filter(|(_, no)| no.is_none())
                                    .map(|((line, _), _)| line.clone())
                                    .collect(),
                            ),
                        ))
                        .is_err()
                    {
                        break;
                    }
                    match resp_rx.recv() {
                        // A watched key changed between the check above and
                        // the dispatcher taking the databases.
                        Ok(None) => {
                            if proto == 3 {
                                write!(&mut writer, "_\r\n").ok();
                            } else {
                                write_null_array(&mut writer).ok();
                            }
                            flush(&mut writer);
                        }
                        Ok(Some(responses)) => {
                            settle(unblocks, true);
                            db = exec_db;
                            write_array_header(&mut writer, lines.len()).ok();
                            let mut responses = responses.into_iter();
                            for ((line, _), no) in lines.iter().zip(&refused) {
                                match no {
                                    Some(e) => exec_refusal(&mut writer, line, e),
                                    None => {
                                        if let Some(resp) = responses.next() {
                                            count_exec_step(
                                                line,
                                                matches!(resp, Response::Error(_)),
                                            );
                                            write_reply(&mut writer, resp, line, proto).ok();
                                        }
                                    }
                                }
                            }
                            // The errors inside are the steps', not EXEC's.
                            crate::resp::REPLIED_ERROR.with(|e| e.set(false));
                            crate::resp::REPLIED_REJECTION.with(|e| e.set(false));
                            flush(&mut writer);
                        }
                        Err(_) => break,
                    }
                }
                "DISCARD" => {
                    multi = false;
                    queue.clear();
                    watched.clear();
                    reply(&mut writer, |w| write_simple_string(w, "OK"));
                }
                "MULTI" => {
                    write_error(&mut writer, "MULTI calls can not be nested").ok();
                    flush(&mut writer);
                }
                "WATCH" => {
                    // Refused, but Redis does not flag the transaction for it:
                    // the EXEC that follows still runs.
                    write_error(&mut writer, "ERR WATCH inside MULTI is not allowed").ok();
                    flush(&mut writer);
                }
                _ => {
                    if queue.len() >= QUEUE_LIMIT {
                        multi = false;
                        queue.clear();
                        watched.clear();
                        write_error(&mut writer, "transaction queue limit exceeded").ok();
                        flush(&mut writer);
                    } else if crate::scripting::flagged(&parts, "no_multi") {
                        // `rejectCommand`: refused, and the transaction flagged.
                        let e = "ERR Command not allowed inside a transaction".to_string();
                        write_error(&mut writer, &e).ok();
                        queue.push(Err(e));
                        flush(&mut writer);
                    } else {
                        match Command::parse(&parts) {
                            // `processCommand`'s OOM check, which a queued
                            // command meets too: refused, and the
                            // transaction flagged.
                            Ok(cmd) if refused_for_memory(&cmd, queued_db(&queue, db)) => {
                                let e = oom_text();
                                write_error(&mut writer, &e).ok();
                                queue.push(Err(e));
                                flush(&mut writer);
                            }
                            Ok(cmd) => {
                                queue.push(Ok((cmd, parts.clone())));
                                reply(&mut writer, |w| write_simple_string(w, "QUEUED"));
                            }
                            Err(e) => {
                                queue.push(Err(e.clone()));
                                write_error(&mut writer, &e).ok();
                                flush(&mut writer);
                            }
                        }
                    }
                }
            }
            continue;
        }

        let cmd = match Command::parse(&parts) {
            Ok(c) => c,
            Err(e) => {
                write_error(&mut writer, &e).ok();
                flush(&mut writer);
                continue;
            }
        };
        feed_monitors(&parts, db, &client);

        match &cmd {
            Command::Hello {
                proto: requested_proto,
                auth: inline_auth,
                setname,
            } => {
                if let Some((user, password)) = inline_auth {
                    match crate::acl::authenticate(user, password, &parts[0], multi, client.id) {
                        Some(serial) => {
                            session = crate::acl::Session {
                                serial,
                                authenticated: true,
                            };
                            client.set_user(serial);
                        }
                        None => {
                            reply(&mut writer, |w| write_error(w, crate::acl::WRONGPASS));
                            continue;
                        }
                    }
                }
                // Redis's reply to a HELLO that neither comes authenticated
                // nor carries AUTH; the protocol stays as it was.
                if !session.authenticated {
                    reply(&mut writer, |w| {
                        write_error(
                            w,
                            "NOAUTH HELLO must be called with the client already authenticated, \
                             otherwise the HELLO <proto> AUTH <user> <pass> option can be used to \
                             authenticate the client and select the RESP protocol version at the \
                             same time",
                        )
                    });
                    continue;
                }
                if let Some(name) = setname {
                    client.set_name(name);
                }
                if let Some(v) = requested_proto {
                    proto = *v;
                    client.set_proto(proto);
                    // Invalidations redirected here before the switch now
                    // arrive as pushes.
                    redirect_target = proto == 3 && crate::server::redirected_to(client.id);
                }
                let negotiated = proto;
                if negotiated == 3 {
                    reply(&mut writer, |w| {
                        write_map_header(w, 7)?;
                        write_bulk_string(w, b"server")?;
                        write_bulk_string(w, b"redis")?;
                        write_bulk_string(w, b"version")?;
                        write_bulk_string(w, crate::commands::REDIS_VERSION.as_bytes())?;
                        write_bulk_string(w, b"proto")?;
                        write_integer(w, 3)?;
                        write_bulk_string(w, b"id")?;
                        write_integer(w, client.id as i64)?;
                        write_bulk_string(w, b"mode")?;
                        write_bulk_string(w, b"standalone")?;
                        write_bulk_string(w, b"role")?;
                        write_bulk_string(w, b"master")?;
                        write_bulk_string(w, b"modules")?;
                        write_array_header(w, 0)
                    });
                } else {
                    reply(&mut writer, |w| {
                        write_array_header(w, 14)?;
                        write_bulk_string(w, b"server")?;
                        write_bulk_string(w, b"redis")?;
                        write_bulk_string(w, b"version")?;
                        write_bulk_string(w, crate::commands::REDIS_VERSION.as_bytes())?;
                        write_bulk_string(w, b"proto")?;
                        write_integer(w, 2)?;
                        write_bulk_string(w, b"id")?;
                        write_integer(w, client.id as i64)?;
                        write_bulk_string(w, b"mode")?;
                        write_bulk_string(w, b"standalone")?;
                        write_bulk_string(w, b"role")?;
                        write_bulk_string(w, b"master")?;
                        write_bulk_string(w, b"modules")?;
                        write_array_header(w, 0)
                    });
                }
                continue;
            }
            Command::Reset => {
                if let (Some(idx), Some(slots)) = (sub_slot.take(), crate::pubsub_state()) {
                    crate::pubsub::slot_free(slots, idx);
                    client.set_flag(crate::server::flag::PUBSUB, false);
                }
                crate::tracking::disable(&client);
                proto = 2;
                client.set_proto(2);
                session = crate::acl::Session::new();
                client.set_user(session.serial);
                client.set_name(b"");
                db = default_db;
                multi = false;
                queue.clear();
                watched.clear();
                reply(&mut writer, |w| write_simple_string(w, "RESET"));
                continue;
            }
            Command::Quit => {
                writer.quit_reply = true;
                break;
            }
            // Behind the password like everything but AUTH, HELLO, QUIT and
            // RESET, the commands Redis flags `no_auth`.
            Command::Ping { msg } if !crate::acl::current().auth_required(&session) => {
                match msg {
                    Some(m) => write_bulk_string(&mut writer, m).ok(),
                    None => write_simple_string(&mut writer, "PONG").ok(),
                };
                flush(&mut writer);
                continue;
            }
            Command::Auth { user, password } => {
                let name = match user {
                    Some(u) => u.clone(),
                    None if crate::acl::current().default_user().nopass() => {
                        reply(&mut writer, |w| {
                            write_error(
                                w,
                                "ERR AUTH <password> called without any password configured for \
                                 the default user. Are you sure your configuration is correct?",
                            )
                        });
                        continue;
                    }
                    None => b"default".to_vec(),
                };
                match crate::acl::authenticate(&name, password, &parts[0], multi, client.id) {
                    Some(serial) => {
                        session = crate::acl::Session {
                            serial,
                            authenticated: true,
                        };
                        client.set_user(serial);
                        reply(&mut writer, |w| write_simple_string(w, "OK"));
                    }
                    None => reply(&mut writer, |w| write_error(w, crate::acl::WRONGPASS)),
                }
                continue;
            }
            _ => {}
        }

        if crate::acl::current().auth_required(&session) {
            reply(&mut writer, |w| {
                write_error(w, "NOAUTH Authentication required.")
            });
            continue;
        }

        match &cmd {
            Command::Echo { msg } => reply(&mut writer, |w| write_bulk_string(w, msg)),
            Command::Select { db: selected_db } => {
                db = *selected_db;
                reply(&mut writer, |w| write_simple_string(w, "OK"));
            }
            Command::Multi => {
                multi = true;
                reply(&mut writer, |w| write_simple_string(w, "OK"));
            }
            Command::Exec => {
                write_error(&mut writer, "EXEC without MULTI").ok();
                flush(&mut writer);
            }
            Command::Discard => {
                write_error(&mut writer, "DISCARD without MULTI").ok();
                flush(&mut writer);
            }
            Command::Watch { keys } => match crate::watch_state() {
                // Refuse rather than accept a WATCH that cannot detect anything:
                // silently returning OK here would let EXEC commit over a
                // conflicting write.
                None => reply(&mut writer, |w| write_error(w, WATCH_NOT_LOADED)),
                Some(ctl) => {
                    // The counters first, then what the keys hold: a write in
                    // between moves a counter, which breaks the WATCH anyway.
                    let marks: Vec<(u64, u64, u64)> = keys
                        .iter()
                        .map(|k| {
                            (
                                crate::watch::version(ctl, db, k),
                                crate::server::flush_epoch(db),
                                crate::server::swap_epoch(db),
                            )
                        })
                        .collect();
                    // One round trip for every key: whether it exists, and
                    // when it expires.
                    let (resp_tx, resp_rx) = mpsc::sync_channel(1);
                    let probes = keys
                        .iter()
                        .map(|k| (Command::PTtl { key: k.clone() }, db))
                        .collect();
                    let ttls = match cmd_tx.send(DispatchMsg::Batch(
                        probes,
                        client.id,
                        resp_tx,
                        BatchKind::Probe,
                    )) {
                        Ok(()) => resp_rx.recv().ok().flatten().unwrap_or_default(),
                        Err(_) => Vec::new(),
                    };
                    let now = crate::server::now_ms();
                    for (i, key) in keys.iter().enumerate() {
                        let (version, flush_epoch, swap_epoch) = marks[i];
                        let (existed, deadline_ms) = match ttls.get(i) {
                            Some(Response::Integer(-2)) => (false, None),
                            Some(Response::Integer(ms)) if *ms >= 0 => (true, Some(now + ms)),
                            _ => (true, None),
                        };
                        watched.insert(
                            (db, key.clone()),
                            Watched {
                                version,
                                flush_epoch,
                                swap_epoch,
                                existed,
                                deadline_ms,
                            },
                        );
                    }
                    reply(&mut writer, |w| write_simple_string(w, "OK"));
                }
            },
            Command::Unwatch => {
                watched.clear();
                reply(&mut writer, |w| write_simple_string(w, "OK"));
            }
            Command::Time => {
                write_reply(&mut writer, crate::commands::time_reply(), &parts, proto).ok();
                flush(&mut writer);
            }
            Command::Stream(sc)
                if matches!(sc.name.as_str(), "XREAD" | "XREADGROUP")
                    && sc.args.iter().any(|a| a.eq_ignore_ascii_case(b"BLOCK")) =>
            {
                let sc = sc.clone();
                let read = |resolved: Option<Vec<Vec<u8>>>| {
                    dispatch_one(
                        &cmd_tx,
                        Command::StreamRead {
                            cmd: sc.clone(),
                            resolved,
                        },
                        db,
                    )
                };
                // The deadline counts from now, not from the first wait.
                let deadline = sc
                    .args
                    .windows(2)
                    .find(|w| w[0].eq_ignore_ascii_case(b"BLOCK"))
                    .and_then(|w| crate::blocking::parse_timeout_ms(&w[1]).ok())
                    .unwrap_or(0);
                let resolved = match read(None) {
                    Response::StreamWait(ids) => ids,
                    r => {
                        write_reply(&mut writer, r, &parts, proto).ok();
                        flush(&mut writer);
                        continue;
                    }
                };
                let keys: Vec<Vec<u8>> = sc.keys().into_iter().map(|k| k.to_vec()).collect();
                let group = sc.name == "XREADGROUP";
                writer.send_now();
                let outcome = wait_blocked(
                    &parser,
                    &client,
                    db,
                    &keys,
                    Wait {
                        deadline_ms: deadline,
                        timeout_reply: Response::NullArray,
                        nokey: group,
                    },
                    Vec::new(),
                    || match read(Some(resolved.clone())) {
                        Response::StreamWait(_) => None,
                        // A blocked XREAD is served by a stream and nothing
                        // else: a key that became another type, or went, is
                        // not ready yet. XREADGROUP reruns and answers
                        // whatever that rerun answers, NOGROUP included.
                        Response::Error(e) if !group && e.starts_with("WRONGTYPE") => None,
                        r => Some(r),
                    },
                );
                match outcome {
                    Some(r) => {
                        write_reply(&mut writer, r, &parts, proto).ok();
                        flush(&mut writer);
                    }
                    None => break 'conn,
                }
            }
            Command::Block(op) => {
                let op = op.clone();
                let attempt = |first: bool| {
                    dispatch_one(
                        &cmd_tx,
                        Command::BlockTry {
                            op: op.clone(),
                            first,
                        },
                        db,
                    )
                };
                let written: Vec<(u8, Vec<u8>)> = op
                    .write_targets(db)
                    .into_iter()
                    .map(|(d, k)| (d, k.to_vec()))
                    .collect();
                let first = attempt(true);
                if !matches!(first, Response::NullArray) {
                    // An immediate move is a write like any other.
                    if !matches!(first, Response::Null | Response::Error(_)) {
                        settle(Some(written), true);
                    }
                    write_reply(&mut writer, first, &parts, proto).ok();
                    flush(&mut writer);
                    continue;
                }
                // A blocked command is checked again each time it is retried,
                // as Redis reprocesses it: the rules may have changed.
                let refused = std::cell::Cell::new(false);
                writer.send_now();
                let outcome = wait_blocked(
                    &parser,
                    &client,
                    db,
                    &op.keys,
                    Wait {
                        deadline_ms: op.deadline_ms,
                        timeout_reply: op.timeout_reply(),
                        nokey: false,
                    },
                    written,
                    || {
                        if let crate::acl::Verdict::Denied(d) =
                            crate::acl::evaluate(session.serial, &parts)
                        {
                            crate::acl::record_denial(&d, crate::acl::Context::Toplevel, client.id);
                            refused.set(true);
                            return Some(Response::Error(format!("NOPERM {}", d.message(false))));
                        }
                        let r = attempt(false);
                        (!matches!(r, Response::NullArray)).then_some(r)
                    },
                );
                if refused.get()
                    && let Some(job) = in_flight.as_mut()
                {
                    job.rejected = true;
                }
                match outcome {
                    Some(r) => {
                        write_reply(&mut writer, r, &parts, proto).ok();
                        flush(&mut writer);
                    }
                    None => break 'conn,
                }
            }
            Command::Monitor => {
                if !monitor_loop(&mut writer, &mut parser, &client) {
                    break 'conn;
                }
            }
            // SAVE snapshots the memory+snapshot databases, which needs SPI:
            // the dispatcher runs it.
            Command::Admin(a) if a.name == "SAVE" => {
                let response = dispatch_one(&cmd_tx, Command::Admin(a.clone()), db);
                write_reply(&mut writer, response, &parts, proto).ok();
                flush(&mut writer);
            }
            Command::Admin(a) => {
                // Redis evicts before every command, so what INFO reports
                // after a CONFIG SET maxmemory below what is held already
                // counts the keys that went. Eviction runs on the main thread.
                if crate::shm::over_limit() {
                    let (tx, rx) = mpsc::sync_channel(1);
                    if cmd_tx.send(DispatchMsg::Evict(tx)).is_ok() {
                        rx.recv().ok();
                    }
                }
                let mut conn = crate::admin::Conn {
                    client: &client,
                    db,
                    reply: reply_mode,
                    session,
                    may_wait: true,
                };
                let response = crate::admin::execute(a, &mut conn, &mut |cmd, d| {
                    dispatch_one(&cmd_tx, cmd, d)
                });
                reply_mode = conn.reply;
                // CLIENT REPLY ON answers; OFF and SKIP do not — not even to
                // the command that set them.
                writer.muted = !matches!(reply_mode, crate::admin::ReplyMode::On);
                write_reply(&mut writer, response, &parts, proto).ok();
                flush(&mut writer);
            }
            Command::Publish { channel, message } => match crate::pubsub_state() {
                None => reply(&mut writer, |w| write_error(w, PUBSUB_NOT_LOADED)),
                Some(slots) => {
                    let n = crate::pubsub::publish(slots, channel, message);
                    if let Some(route_ctl) = crate::route_state()
                        && let Some((schema, table)) =
                            crate::pubsub::route_lookup(route_ctl, channel)
                    {
                        let cmd = Command::TablePublish {
                            schema,
                            table,
                            channel: channel.to_vec(),
                            payload: message.to_vec(),
                        };
                        if cmd_tx.try_send(DispatchMsg::FireAndForget(cmd, 0)).is_err() {
                            eprintln!("pg_redis: route publish dropped — dispatcher queue full");
                        }
                    }
                    reply(&mut writer, |w| write_integer(w, n));
                }
            },
            Command::PubSubChannels { pattern, shard } => match crate::pubsub_state() {
                None => reply(&mut writer, |w| write_error(w, PUBSUB_NOT_LOADED)),
                Some(slots) => {
                    let channels =
                        crate::pubsub::pubsub_channels(slots, pattern.as_deref(), *shard);
                    reply(&mut writer, |w| {
                        write_array_header(w, channels.len())?;
                        for ch in &channels {
                            write_bulk_string(w, ch)?;
                        }
                        Ok(())
                    });
                }
            },
            Command::PubSubNumSub { channels, shard } => match crate::pubsub_state() {
                None => reply(&mut writer, |w| write_error(w, PUBSUB_NOT_LOADED)),
                Some(slots) => {
                    let stored: Vec<Vec<u8>> = if *shard {
                        channels
                            .iter()
                            .map(|c| crate::pubsub::shard_name(c))
                            .collect()
                    } else {
                        channels.clone()
                    };
                    let counts = crate::pubsub::pubsub_numsub(slots, &stored);
                    reply(&mut writer, |w| {
                        write_array_header(w, channels.len() * 2)?;
                        for (ch, n) in channels.iter().zip(&counts) {
                            write_bulk_string(w, ch)?;
                            write_integer(w, *n)?;
                        }
                        Ok(())
                    });
                }
            },
            Command::PubSubNumPat => match crate::pubsub_state() {
                None => reply(&mut writer, |w| write_error(w, PUBSUB_NOT_LOADED)),
                Some(slots) => {
                    let n = crate::pubsub::pubsub_numpat(slots);
                    reply(&mut writer, |w| write_integer(w, n));
                }
            },
            Command::PubSubHelp => {
                reply(&mut writer, |w| {
                    write_array_header(w, 4)?;
                    write_bulk_string(
                        w,
                        b"PUBSUB <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                    )?;
                    write_bulk_string(w, b"CHANNELS [<pattern>] -- Return the currently active channels matching a pattern (default: all).")?;
                    write_bulk_string(w, b"NUMSUB [<channel> ...] -- Return the number of subscribers for the specified channels.")?;
                    write_bulk_string(
                        w,
                        b"NUMPAT -- Return the number of subscriptions to patterns.",
                    )
                });
            }
            Command::Subscribe { channels } => {
                if proto == 3 {
                    subscribe_in_place(
                        &mut writer,
                        &mut sub_slot,
                        channels,
                        SubKind::Channel,
                        proto,
                        &client,
                    );
                    continue;
                }
                client.set_flag(crate::server::flag::PUBSUB, true);
                let cont = enter_subscribe_mode(
                    &mut writer,
                    &mut parser,
                    (&client, &session),
                    (proto, db),
                    channels,
                    SubKind::Channel,
                    crate::pubsub::slot_alloc_and_subscribe,
                );
                client.set_flag(crate::server::flag::PUBSUB, false);
                if !cont {
                    break;
                }
            }
            Command::SSubscribe { channels } => {
                let stored: Vec<Vec<u8>> = channels
                    .iter()
                    .map(|c| crate::pubsub::shard_name(c))
                    .collect();
                if proto == 3 {
                    subscribe_in_place(
                        &mut writer,
                        &mut sub_slot,
                        &stored,
                        SubKind::Shard,
                        proto,
                        &client,
                    );
                    continue;
                }
                client.set_flag(crate::server::flag::PUBSUB, true);
                let cont = enter_subscribe_mode(
                    &mut writer,
                    &mut parser,
                    (&client, &session),
                    (proto, db),
                    &stored,
                    SubKind::Shard,
                    crate::pubsub::slot_alloc_and_subscribe,
                );
                client.set_flag(crate::server::flag::PUBSUB, false);
                if !cont {
                    break;
                }
            }
            Command::PSubscribe { patterns } => {
                if proto == 3 {
                    subscribe_in_place(
                        &mut writer,
                        &mut sub_slot,
                        patterns,
                        SubKind::Pattern,
                        proto,
                        &client,
                    );
                    continue;
                }
                client.set_flag(crate::server::flag::PUBSUB, true);
                let cont = enter_subscribe_mode(
                    &mut writer,
                    &mut parser,
                    (&client, &session),
                    (proto, db),
                    patterns,
                    SubKind::Pattern,
                    crate::pubsub::slot_alloc_and_psubscribe,
                );
                client.set_flag(crate::server::flag::PUBSUB, false);
                if !cont {
                    break;
                }
            }
            Command::Unsubscribe { .. }
            | Command::PUnsubscribe { .. }
            | Command::SUnsubscribe { .. } => {
                unsubscribe_here(&mut writer, &cmd, &mut sub_slot, proto, &client);
                flush(&mut writer);
            }
            _ => {
                // Only worked out while someone is blocked: then the clients
                // this write unblocks are served before it replies.
                let unblocks = crate::server::waiters_active()
                    .then(|| watch_targets(&cmd, db))
                    .flatten();
                let (resp_tx, resp_rx) = mpsc::sync_channel(1);
                if cmd_tx
                    .send(DispatchMsg::Cmd(
                        cmd,
                        db,
                        client.id,
                        resp_tx,
                        keystats::lookups(&parts),
                    ))
                    .is_err()
                {
                    break;
                }
                match resp_rx.recv() {
                    Ok(response) => {
                        if !matches!(response, Response::Error(_)) {
                            settle(unblocks, true);
                        }
                        write_reply(&mut writer, response, &parts, proto).ok();
                        flush(&mut writer);
                    }
                    Err(_) => break,
                }
            }
        }
    }
    // A RESP3 subscriber's slot outlives no connection, and neither does one
    // handed to it and not yet taken.
    if let Some(slots) = crate::pubsub_state() {
        if let Some(idx) = sub_slot {
            crate::pubsub::slot_free(slots, idx);
        }
        let handed = client.slot().map_or(crate::server::HANDOFF_NONE, |s| {
            s.track_handoff.swap(
                crate::server::HANDOFF_CLOSED,
                std::sync::atomic::Ordering::AcqRel,
            )
        });
        if handed >= 0 {
            crate::pubsub::slot_free(slots, handed as usize);
        }
    }
    crate::tracking::disable(&client);
    // QUIT answers only once the client is gone, as Redis frees it in the
    // same step that writes the reply: whoever sees the OK can rely on the
    // client no longer existing — a tracking redirect to it is broken, a
    // CLIENT LIST omits it.
    drop(client);
    if writer.quit_reply {
        write_simple_string(&mut writer, "OK").ok();
    }
    writer.send_now();
}

/// When an ACL change took channel permissions from this client's user:
/// whether its subscriptions are all still allowed. A subscriber that holds
/// one no longer allowed is closed, as Redis closes it
/// (`ACLKillPubsubClientsIfNeeded`).
fn subscriptions_still_allowed(
    client: &crate::server::ClientHandle,
    session: &crate::acl::Session,
    sub_slot: Option<usize>,
) -> bool {
    if !client.acl_recheck_asked() {
        return true;
    }
    let ok = match (sub_slot, crate::pubsub_state()) {
        (Some(idx), Some(slots)) => crate::acl::subscriptions_allowed(
            session.serial,
            &crate::pubsub::channel_names(slots, idx),
            &crate::pubsub::pattern_names(slots, idx),
        ),
        _ => true,
    };
    if ok {
        client.acl_recheck_done();
    }
    ok
}

/// The ACL check for a command a RESP2 subscriber sends: `None` when it may
/// run, the error to answer otherwise.
fn acl_refusal(
    client: &crate::server::ClientHandle,
    session: &crate::acl::Session,
    parts: &[Vec<u8>],
) -> Option<String> {
    match crate::acl::evaluate(session.serial, parts) {
        crate::acl::Verdict::Allowed => None,
        crate::acl::Verdict::Gone => {
            client.kill();
            Some("NOPERM this connection's user was deleted".to_string())
        }
        crate::acl::Verdict::Denied(d) => {
            crate::acl::record_denial(&d, crate::acl::Context::Toplevel, client.id);
            Some(format!("NOPERM {}", d.message(false)))
        }
    }
}

/// A queued `AUTH`, checked as `EXEC` reaches it: the session the rest of the
/// queue is checked as becomes the user's, or the error is its reply. The
/// client's user changes when the dispatcher runs it, in its turn.
fn exec_auth(
    session: &mut crate::acl::Session,
    client: &crate::server::ClientHandle,
    user: Option<&[u8]>,
    password: &[u8],
    name: &[u8],
) -> Option<String> {
    let user = match user {
        Some(u) => u.to_vec(),
        None if crate::acl::current().default_user().nopass() => {
            return Some(
                "ERR AUTH <password> called without any password configured for the default \
                 user. Are you sure your configuration is correct?"
                    .to_string(),
            );
        }
        None => b"default".to_vec(),
    };
    match crate::acl::authenticate(&user, password, name, true, client.id) {
        Some(serial) => {
            *session = crate::acl::Session {
                serial,
                authenticated: true,
            };
            None
        }
        None => Some(crate::acl::WRONGPASS.to_string()),
    }
}

fn tracking_on(client: &crate::server::ClientHandle) -> bool {
    client.slot().is_some_and(|s| {
        s.tracking.load(std::sync::atomic::Ordering::Relaxed) & crate::tracking::ON != 0
    })
}

/// After a command replied: if this client tracks, remember the keys a
/// read-only command named. Inside MULTI the queued command has not run yet.
fn track_read(
    slot: Option<&'static crate::server::ClientSlot>,
    id: u64,
    argv: &[Vec<u8>],
    multi: bool,
) {
    crate::tracking::limit_used_slots();
    let tracking = slot.is_some_and(|s| {
        s.tracking.load(std::sync::atomic::Ordering::Relaxed) & crate::tracking::ON != 0
    });
    if multi || argv.is_empty() || !tracking {
        return;
    }
    let name = stat_name(argv);
    // A read-only script is not itself a read: only the commands it runs are
    // (`call()` in server.c), and those are remembered as they run.
    if matches!(name.as_str(), "eval_ro" | "evalsha_ro" | "fcall_ro") {
        return;
    }
    let readonly = crate::commands::COMMAND_SPECS
        .get(name.as_str())
        .is_some_and(|s| s.flags.contains(&"readonly") && !s.flags.contains(&"pubsub"));
    if !readonly {
        return;
    }
    if let Ok(keys) = crate::admin::get_keys(argv) {
        crate::tracking::after_read(id, keys.into_iter().map(|(k, _)| k).collect());
    }
}

/// Before a command runs on a migrating database, have the dispatcher move
/// the keys it names there — or drain the database, for a command that has
/// to see all of it — and wait for that. An EXEC does it for every queued
/// command, following any SELECT among them.
fn migrate_first(
    cmd_tx: &mpsc::SyncSender<DispatchMsg>,
    db: u8,
    parts: &[Vec<u8>],
    queue: Option<&Queue>,
) {
    let mut keys = Vec::new();
    let mut drains = Vec::new();
    let mut add = |db: u8, line: &[Vec<u8>]| {
        let (k, d) = crate::storage::plan(db, line);
        keys.extend(k);
        drains.extend(d);
    };
    match queue {
        Some(queue) => {
            let mut d = db;
            for (cmd, line) in queue.iter().flatten() {
                if let Command::Select { db: to } = cmd {
                    d = *to;
                }
                add(d, line);
            }
        }
        None => add(db, parts),
    }
    if keys.is_empty() && drains.is_empty() {
        return;
    }
    drains.sort_unstable();
    drains.dedup();
    let (tx, rx) = mpsc::sync_channel(1);
    if cmd_tx.send(DispatchMsg::Move(keys, drains, tx)).is_ok() {
        rx.recv().ok();
    }
}

/// Take over a pub/sub slot another connection subscribed to this one's
/// tracking channel (`tracking::offer_listener`): as the connection's slot
/// when it has none; otherwise the connection's own slot joins the channel
/// first and the handed one is drained and freed, so an invalidation landing
/// in between may arrive twice but never not at all.
fn adopt_handoff(
    sub_slot: &mut Option<usize>,
    track_sub: &mut bool,
    redirect_target: &mut bool,
    writer: &mut ConnWriter,
    client: &crate::server::ClientHandle,
    proto: u8,
) {
    use std::sync::atomic::Ordering;
    let Some(s) = client.slot() else { return };
    if s.track_handoff.load(Ordering::Acquire) < 0 {
        return;
    }
    let idx = s
        .track_handoff
        .swap(crate::server::HANDOFF_NONE, Ordering::AcqRel);
    if idx < 0 {
        return;
    }
    let idx = idx as usize;
    *redirect_target = true;
    match *sub_slot {
        None => {
            *sub_slot = Some(idx);
            *track_sub = true;
        }
        Some(_) => {
            if !*track_sub {
                *track_sub = listen_for_invalidations(sub_slot, client);
            }
            deliver_messages(writer, idx, proto);
            if let Some(slots) = crate::pubsub_state() {
                crate::pubsub::slot_free(slots, idx);
            }
        }
    }
    s.track_listening
        .store(u32::from(*track_sub), Ordering::Release);
}

/// Subscribe the connection's slot — taking one if it has none — to its own
/// tracking channel. Not a subscription the client sees: it is not counted,
/// and does not put the connection in pub/sub mode.
fn listen_for_invalidations(
    sub_slot: &mut Option<usize>,
    client: &crate::server::ClientHandle,
) -> bool {
    let Some(slots) = crate::pubsub_state() else {
        return false;
    };
    let channel = vec![crate::tracking::channel(client.id)];
    match *sub_slot {
        Some(idx) => {
            crate::pubsub::subscribe(slots, idx, &channel);
            true
        }
        None => match crate::pubsub::slot_alloc_and_subscribe(slots, client.id, &channel) {
            Some((idx, _)) => {
                *sub_slot = Some(idx);
                true
            }
            None => false,
        },
    }
}

/// `UNSUBSCRIBE` and its kin, on the connection that runs them: drop the
/// names from the connection's slot — freeing it once nothing is left — or,
/// outside pub/sub mode, one frame per name counting zero (a single nil frame
/// when no names were given).
fn unsubscribe_here(
    writer: &mut ConnWriter,
    cmd: &Command,
    sub_slot: &mut Option<usize>,
    proto: u8,
    client: &crate::server::ClientHandle,
) {
    let (kind, names) = match cmd {
        Command::PUnsubscribe { names } => (SubKind::Pattern, names),
        Command::SUnsubscribe { names } => (SubKind::Shard, names),
        Command::Unsubscribe { names } => (SubKind::Channel, names),
        _ => return,
    };
    // A pub/sub frame goes out even under CLIENT REPLY OFF.
    let muted = std::mem::replace(&mut writer.muted, false);
    if let (Some(idx), Some(slots)) = (*sub_slot, crate::pubsub_state()) {
        let stored: Vec<Vec<u8>> = if kind == SubKind::Shard {
            names.iter().map(|c| crate::pubsub::shard_name(c)).collect()
        } else {
            names.clone()
        };
        let mut freed = false;
        let done = handle_unsub(
            writer,
            SubSlot { slots, idx },
            proto,
            &stored,
            kind,
            |slots, idx, items| {
                if kind == SubKind::Pattern {
                    crate::pubsub::punsubscribe(slots, idx, items)
                } else {
                    crate::pubsub::unsubscribe(slots, idx, items)
                }
            },
            &mut freed,
        );
        if done {
            if !freed {
                crate::pubsub::slot_free(slots, idx);
            }
            *sub_slot = None;
            client.set_flag(crate::server::flag::PUBSUB, false);
        }
        writer.muted = muted;
        return;
    }
    let verb = kind.unverb();
    let frames: Vec<Option<&[u8]>> = if names.is_empty() {
        vec![None]
    } else {
        names.iter().map(|n| Some(n.as_slice())).collect()
    };
    for name in frames {
        write_pubsub_header(writer, 3, proto).ok();
        write_bulk_string(writer, verb).ok();
        match name {
            Some(n) => write_bulk_string(writer, n).ok(),
            None => write_null_bulk(writer).ok(),
        };
        write_integer(writer, 0).ok();
    }
    writer.muted = muted;
}

/// A pub/sub command that changes the connection's own subscriptions, which
/// only the connection can run.
fn subscription_command(cmd: &Command) -> bool {
    matches!(
        cmd,
        Command::Subscribe { .. }
            | Command::PSubscribe { .. }
            | Command::SSubscribe { .. }
            | Command::Unsubscribe { .. }
            | Command::PUnsubscribe { .. }
            | Command::SUnsubscribe { .. }
    )
}

/// Deliver what is waiting in a RESP3 subscriber's ring. A pub/sub frame is a
/// push: it goes out even under CLIENT REPLY OFF, as in Redis.
fn deliver_messages(writer: &mut ConnWriter, idx: usize, proto: u8) {
    let Some(slots) = crate::pubsub_state() else {
        return;
    };
    writer.limit_stalls(idx);
    let muted = std::mem::replace(&mut writer.muted, false);
    let mut any = false;
    while let Some((channel, pattern, payload)) = crate::pubsub::poll_message(slots, idx) {
        write_message_frame(writer, &channel, &pattern, &payload, proto);
        any = true;
    }
    if any {
        writer.flush().ok();
    }
    writer.muted = muted;
    // Messages were dropped: close the connection, as Redis does at its
    // pub/sub output buffer limit. The connection loop leaves on `broken`.
    if crate::pubsub::overflowed(slots, idx) {
        eprintln!("pg_redis: closing a subscriber that fell behind its message queue");
        writer.broken = true;
    }
}

/// One published message, as the subscriber receives it.
fn write_message_frame(
    writer: &mut ConnWriter,
    channel: &[u8],
    pattern: &[u8],
    payload: &[u8],
    proto: u8,
) {
    if channel.starts_with(crate::tracking::TRACK_PREFIX) {
        match crate::tracking::frame(payload, proto) {
            Some((kind, value)) if proto == 3 => {
                write!(writer, ">2\r\n").ok();
                write_bulk_string(writer, kind.as_bytes()).ok();
                write_value3(writer, &value).ok();
            }
            Some((_, value)) => {
                write_array_header(writer, 3).ok();
                write_bulk_string(writer, b"message").ok();
                write_bulk_string(writer, b"__redis__:invalidate").ok();
                write_value(writer, &value).ok();
            }
            None => {}
        }
    } else if let Some(shard) = channel.strip_prefix(crate::pubsub::SHARD_PREFIX) {
        write_pubsub_header(writer, 3, proto).ok();
        write_bulk_string(writer, b"smessage").ok();
        write_bulk_string(writer, shard).ok();
        write_bulk_string(writer, payload).ok();
    } else if pattern.is_empty() {
        write_pubsub_header(writer, 3, proto).ok();
        write_bulk_string(writer, b"message").ok();
        write_bulk_string(writer, channel).ok();
        write_bulk_string(writer, payload).ok();
    } else {
        write_pubsub_header(writer, 4, proto).ok();
        write_bulk_string(writer, b"pmessage").ok();
        write_bulk_string(writer, pattern).ok();
        write_bulk_string(writer, channel).ok();
        write_bulk_string(writer, payload).ok();
    }
}

/// `SUBSCRIBE` and its kin on a RESP3 connection: the subscriptions join the
/// connection's slot, taken with the first one, and the loop goes on.
fn subscribe_in_place(
    writer: &mut ConnWriter,
    sub_slot: &mut Option<usize>,
    items: &[Vec<u8>],
    kind: SubKind,
    proto: u8,
    client: &crate::server::ClientHandle,
) {
    let Some(slots) = crate::pubsub_state() else {
        reply(writer, |w| write_error(w, PUBSUB_NOT_LOADED));
        return;
    };
    let muted = std::mem::replace(&mut writer.muted, false);
    match *sub_slot {
        Some(idx) => confirm_subscriptions(writer, slots, idx, proto, items, kind),
        None => {
            let alloc = if kind == SubKind::Pattern {
                crate::pubsub::slot_alloc_and_psubscribe(slots, client.id, &items[..1])
            } else {
                crate::pubsub::slot_alloc_and_subscribe(slots, client.id, &items[..1])
            };
            match alloc {
                None => reply(writer, |w| write_error(w, PUBSUB_FULL)),
                Some((idx, _)) => {
                    *sub_slot = Some(idx);
                    client.set_flag(crate::server::flag::PUBSUB, true);
                    // A client in pub/sub mode is where a REDIRECT can point.
                    let own = vec![crate::tracking::channel(client.id)];
                    crate::pubsub::subscribe(slots, idx, &own);
                    write_pubsub_header(writer, 3, proto).ok();
                    write_bulk_string(writer, kind.verb()).ok();
                    write_bulk_string(writer, crate::pubsub::shown_name(&items[0])).ok();
                    write_integer(writer, sub_count(slots, idx, kind) as i64).ok();
                    confirm_subscriptions(writer, slots, idx, proto, &items[1..], kind);
                }
            }
        }
    }
    writer.muted = muted;
}

fn enter_subscribe_mode(
    writer: &mut ConnWriter,
    parser: &mut crate::resp::RespParser,
    who: (&crate::server::ClientHandle, &crate::acl::Session),
    (proto, db): (u8, u8),
    items: &[Vec<u8>],
    kind: SubKind,
    alloc_fn: impl Fn(&'static crate::pubsub::Slots, u64, &[Vec<u8>]) -> Option<(usize, u32)>,
) -> bool {
    let Some(slots) = crate::pubsub_state() else {
        reply(writer, |w| write_error(w, PUBSUB_NOT_LOADED));
        return true;
    };
    // Pub/sub frames are pushes: they go out even under CLIENT REPLY OFF.
    writer.muted = false;
    let own_channel = vec![crate::tracking::channel(CONN_CLIENT.with(|c| c.get()))];
    // The slot is taken with the first name; the rest go through the same
    // path as a SUBSCRIBE already in subscribe mode, so duplicates are
    // answered the way Redis would.
    match alloc_fn(slots, who.0.id, &items[..1]) {
        None => {
            reply(writer, |w| write_error(w, PUBSUB_FULL));
            true
        }
        Some((idx, _)) => {
            // A client in pub/sub mode is where a REDIRECT can point.
            crate::pubsub::subscribe(slots, idx, &own_channel);
            write_pubsub_header(writer, 3, proto).ok();
            write_bulk_string(writer, kind.verb()).ok();
            write_bulk_string(writer, crate::pubsub::shown_name(&items[0])).ok();
            write_integer(writer, 1).ok();
            confirm_subscriptions(writer, slots, idx, proto, &items[1..], kind);
            subscribe_loop(writer, parser, idx, (proto, db), who)
        }
    }
}

/// Turns the publishes to a subscriber's slot into bytes on a local socket, so
/// its connection can wait on its client and its messages in one `poll`: a
/// publisher in another worker can only wake a futex, and a futex cannot be
/// polled alongside a socket. One thread per subscribed connection, asleep on
/// the slot's futex until a message lands.
struct MessageWatch {
    slots: &'static crate::pubsub::Slots,
    idx: usize,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    woken: std::os::unix::net::UnixStream,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl MessageWatch {
    /// Start watching. Messages already queued are the connection's to drain:
    /// only the ones published from here on are signalled.
    fn start(slots: &'static crate::pubsub::Slots, idx: usize) -> io::Result<Self> {
        use std::io::Write as _;
        use std::sync::atomic::Ordering;
        let (woken, mut wake) = std::os::unix::net::UnixStream::pair()?;
        woken.set_nonblocking(true)?;
        // A full socket already holds a wake-up the connection has not read.
        wake.set_nonblocking(true)?;
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stopping = stop.clone();
        let thread = std::thread::Builder::new()
            .name("pg_redis-subscriber".into())
            .spawn(move || {
                let mut seen = crate::pubsub::current_tail(slots, idx);
                while !stopping.load(Ordering::Acquire) {
                    // Returns at once if a message landed since `seen` was
                    // read, so none slips between the look and the sleep.
                    let slept = std::time::Instant::now();
                    crate::pubsub::wait_for_message(slots, idx, seen, Duration::from_secs(1));
                    let now = crate::pubsub::current_tail(slots, idx);
                    if now != seen {
                        seen = now;
                        let _ = wake.write(&[1]);
                    } else if slept.elapsed() < Duration::from_millis(1) {
                        // Back at once with nothing new: the slot is going
                        // away, or a stop is on its way. Don't spin on it.
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
            })?;
        Ok(Self {
            slots,
            idx,
            stop,
            woken,
            thread: Some(thread),
        })
    }

    /// Empty the wake-ups: the messages themselves are drained from the slot.
    fn clear(&mut self) {
        use std::io::Read as _;
        let mut buf = [0u8; 64];
        while matches!(self.woken.read(&mut buf), Ok(n) if n > 0) {}
    }
}

impl Drop for MessageWatch {
    /// Stop and join the thread before the slot it sleeps on can be freed.
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        if let Some(thread) = self.thread.take() {
            // Moves the word the thread sleeps on, so it wakes whether it is
            // asleep yet or about to be, and sees the stop: no timed wait
            // stands between a command and its reply.
            crate::pubsub::wake_waiter(self.slots, self.idx);
            let _ = thread.join();
        }
    }
}

fn subscribe_loop(
    writer: &mut ConnWriter,
    parser: &mut crate::resp::RespParser,
    slot_idx: usize,
    (proto, db): (u8, u8),
    (client, session): (&crate::server::ClientHandle, &crate::acl::Session),
) -> bool {
    // Capture state once — these pointers are stable for the lifetime of the process.
    let Some(slots) = crate::pubsub_state() else {
        return true;
    };
    // A command is read only once the socket has something, so the read never
    // waits; the timeout only bounds a command that arrives in pieces.
    parser.set_read_timeout(Some(SUBSCRIBE_POLL)).ok();
    let mut keep_conn = true;
    let mut slot_freed = false;
    writer.limit_stalls(slot_idx);
    // Started before the first drain, so a message published after it is
    // either drained below or wakes the wait.
    let mut watch = match MessageWatch::start(slots, slot_idx) {
        Ok(w) => Some(w),
        Err(e) => {
            eprintln!("pg_redis: could not watch a subscriber's messages: {e}");
            None
        }
    };

    'outer: loop {
        // Drain ring buffer — lock-free, safe from any thread (AtomicU32, no pg_sys)
        loop {
            match crate::pubsub::poll_message(slots, slot_idx) {
                None => break,
                Some((channel, pattern, payload)) => {
                    write_message_frame(writer, &channel, &pattern, &payload, proto);
                    writer.flush().ok();
                }
            }
        }
        // Messages were dropped: close the connection, as Redis does at its
        // pub/sub output buffer limit.
        if crate::pubsub::overflowed(slots, slot_idx) {
            eprintln!("pg_redis: closing a subscriber that fell behind its message queue");
            keep_conn = false;
            break 'outer;
        }
        if client.killed()
            || writer.broken
            || !subscriptions_still_allowed(client, session, Some(slot_idx))
        {
            keep_conn = false;
            break 'outer;
        }

        // Wait for the client or a message, whichever is first: a SUBSCRIBE
        // takes effect as soon as it arrives, as in Redis, so a PUBLISH sent
        // right after it is not lost. A pipelined command already buffered is
        // read without waiting.
        if !parser.has_buffered() {
            if watch.is_none() {
                watch = MessageWatch::start(slots, slot_idx).ok();
            }
            let client_ready = match watch.as_mut() {
                Some(w) => {
                    let (client_ready, message) =
                        parser.wait_readable_or(&w.woken, SUBSCRIBE_RECHECK);
                    if message {
                        w.clear();
                    }
                    client_ready
                }
                // No thread to watch the messages: look at the socket in
                // short slices, draining between them.
                None => parser.wait_readable(SUBSCRIBE_POLL),
            };
            if !client_ready {
                continue;
            }
        }

        let parts = match parser.read_command() {
            // Readable, but the command has not all arrived yet.
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(e) => {
                if let Some(reason) = crate::resp::protocol_error_reason(&e) {
                    write_error(writer, &reason).ok();
                    writer.flush().ok();
                }
                keep_conn = false;
                break;
            }
            Ok(p) if p.is_empty() => continue,
            Ok(p) => p,
        };
        if let Some(e) = acl_refusal(client, session, &parts) {
            write_error(writer, &e).ok();
            writer.flush().ok();
            continue;
        }
        // MONITOR sees what a subscribed client sends, as in Redis:
        // UNSUBSCRIBE and PUNSUBSCRIBE included.
        feed_monitors(&parts, db, client);

        let cmd_name = parts
            .first()
            .map(|p| String::from_utf8_lossy(p).to_uppercase())
            .unwrap_or_default();
        let args = if parts.len() > 1 {
            &parts[1..]
        } else {
            &[][..]
        };
        // The watcher sleeps on the slot: stop it before anything that frees
        // the slot. The unsubscribes below keep the slot, so the watcher can
        // outlive them: a publish counts the connection out as soon as the
        // names go, as in Redis, rather than after the thread is joined.
        if matches!(cmd_name.as_str(), "RESET" | "QUIT") {
            watch = None;
        }

        match cmd_name.as_str() {
            "SUBSCRIBE" if !args.is_empty() => {
                confirm_subscriptions(writer, slots, slot_idx, proto, args, SubKind::Channel);
            }
            "PSUBSCRIBE" if !args.is_empty() => {
                confirm_subscriptions(writer, slots, slot_idx, proto, args, SubKind::Pattern);
            }
            "SSUBSCRIBE" if !args.is_empty() => {
                let stored: Vec<Vec<u8>> =
                    args.iter().map(|c| crate::pubsub::shard_name(c)).collect();
                confirm_subscriptions(writer, slots, slot_idx, proto, &stored, SubKind::Shard);
            }
            "SUNSUBSCRIBE" => {
                let stored: Vec<Vec<u8>> =
                    args.iter().map(|c| crate::pubsub::shard_name(c)).collect();
                if handle_unsub(
                    writer,
                    SubSlot {
                        slots,
                        idx: slot_idx,
                    },
                    proto,
                    &stored,
                    SubKind::Shard,
                    unsub_keeping_slot,
                    &mut slot_freed,
                ) {
                    break 'outer;
                }
            }
            "UNSUBSCRIBE" => {
                if handle_unsub(
                    writer,
                    SubSlot {
                        slots,
                        idx: slot_idx,
                    },
                    proto,
                    args,
                    SubKind::Channel,
                    unsub_keeping_slot,
                    &mut slot_freed,
                ) {
                    break 'outer;
                }
            }
            "PUNSUBSCRIBE" => {
                if handle_unsub(
                    writer,
                    SubSlot {
                        slots,
                        idx: slot_idx,
                    },
                    proto,
                    args,
                    SubKind::Pattern,
                    punsub_keeping_slot,
                    &mut slot_freed,
                ) {
                    break 'outer;
                }
            }
            "PING" => {
                let msg = args.first().map(|v| v.as_slice()).unwrap_or(b"");
                write_pubsub_header(writer, 2, proto).ok();
                write_bulk_string(writer, b"pong").ok();
                write_bulk_string(writer, msg).ok();
                writer.flush().ok();
            }
            "RESET" => {
                crate::pubsub::slot_free(slots, slot_idx);
                slot_freed = true;
                write_simple_string(writer, "RESET").ok();
                writer.flush().ok();
                break 'outer;
            }
            "QUIT" => {
                crate::pubsub::slot_free(slots, slot_idx);
                slot_freed = true;
                writer.quit_reply = true;
                keep_conn = false;
                break 'outer;
            }
            _ => {
                write_error(writer, "Command not allowed in subscribe mode").ok();
                writer.flush().ok();
            }
        }
    }

    // Joined before the slot it sleeps on is freed.
    drop(watch);
    if !slot_freed {
        crate::pubsub::slot_free(slots, slot_idx);
    }
    parser.set_read_timeout(Some(Duration::from_secs(30))).ok();
    keep_conn
}

/// The three kinds of subscription a connection holds.
#[derive(Clone, Copy, PartialEq)]
enum SubKind {
    Channel,
    Pattern,
    /// `SSUBSCRIBE`: a channel in the sharded namespace.
    Shard,
}

impl SubKind {
    fn verb(self) -> &'static [u8] {
        match self {
            SubKind::Channel => b"subscribe",
            SubKind::Pattern => b"psubscribe",
            SubKind::Shard => b"ssubscribe",
        }
    }

    fn unverb(self) -> &'static [u8] {
        match self {
            SubKind::Channel => b"unsubscribe",
            SubKind::Pattern => b"punsubscribe",
            SubKind::Shard => b"sunsubscribe",
        }
    }
}

/// What a slot holds of one kind, as the registry stores the names.
fn names_of(slots: &'static crate::pubsub::Slots, slot_idx: usize, kind: SubKind) -> Vec<Vec<u8>> {
    match kind {
        SubKind::Pattern => crate::pubsub::pattern_names(slots, slot_idx),
        SubKind::Channel => crate::pubsub::channel_names(slots, slot_idx)
            .into_iter()
            .filter(|n| !crate::pubsub::is_internal(n))
            .collect(),
        SubKind::Shard => crate::pubsub::channel_names(slots, slot_idx)
            .into_iter()
            .filter(|n| n.starts_with(crate::pubsub::SHARD_PREFIX))
            .collect(),
    }
}

/// The count a confirmation reports: Redis counts sharded subscriptions apart
/// from channels and patterns, which it counts together.
fn sub_count(slots: &'static crate::pubsub::Slots, slot_idx: usize, kind: SubKind) -> usize {
    match kind {
        SubKind::Shard => names_of(slots, slot_idx, SubKind::Shard).len(),
        _ => {
            names_of(slots, slot_idx, SubKind::Channel).len()
                + names_of(slots, slot_idx, SubKind::Pattern).len()
        }
    }
}

/// Subscribe one name at a time so every confirmation carries the real count.
/// A name the slot has no room for is refused with an error rather than
/// confirmed: a confirmed subscription that receives nothing is worse than none.
fn confirm_subscriptions(
    writer: &mut ConnWriter,
    slots: &'static crate::pubsub::Slots,
    slot_idx: usize,
    proto: u8,
    names: &[Vec<u8>],
    kind: SubKind,
) {
    for name in names {
        let one = std::slice::from_ref(name);
        let before = names_of(slots, slot_idx, kind);
        if kind == SubKind::Pattern {
            crate::pubsub::psubscribe(slots, slot_idx, one);
        } else {
            crate::pubsub::subscribe(slots, slot_idx, one);
        }
        let now = names_of(slots, slot_idx, kind);
        if now.len() == before.len() && !before.contains(name) {
            write_error(writer, PUBSUB_FULL).ok();
            continue;
        }
        write_pubsub_header(writer, 3, proto).ok();
        write_bulk_string(writer, kind.verb()).ok();
        write_bulk_string(writer, crate::pubsub::shown_name(name)).ok();
        write_integer(writer, sub_count(slots, slot_idx, kind) as i64).ok();
    }
    writer.flush().ok();
}

/// `UNSUBSCRIBE` in the subscribe loop: the slot stays, freed by the loop
/// once its message watcher is stopped.
fn unsub_keeping_slot(
    slots: &'static crate::pubsub::Slots,
    idx: usize,
    names: &[Vec<u8>],
) -> (u32, u32) {
    crate::pubsub::unsubscribe_keeping_slot(slots, idx, names, false);
    (0, 0)
}

/// `PUNSUBSCRIBE` in the subscribe loop, keeping the slot likewise.
fn punsub_keeping_slot(
    slots: &'static crate::pubsub::Slots,
    idx: usize,
    names: &[Vec<u8>],
) -> (u32, u32) {
    crate::pubsub::unsubscribe_keeping_slot(slots, idx, names, true);
    (0, 0)
}

/// Returns `true` when the caller should exit subscribe mode — when the
/// connection holds no subscription of any kind.
/// A connection's pub/sub slot: the shared state and its index in it.
#[derive(Clone, Copy)]
struct SubSlot {
    slots: &'static crate::pubsub::Slots,
    idx: usize,
}

fn handle_unsub(
    writer: &mut ConnWriter,
    slot: SubSlot,
    proto: u8,
    args: &[Vec<u8>],
    kind: SubKind,
    unsub_fn: impl Fn(&'static crate::pubsub::Slots, usize, &[Vec<u8>]) -> (u32, u32),
    slot_freed: &mut bool,
) -> bool {
    let SubSlot {
        slots,
        idx: slot_idx,
    } = slot;
    let total = || {
        sub_count(slots, slot_idx, SubKind::Channel) + sub_count(slots, slot_idx, SubKind::Shard)
    };
    // A bare unsubscribe drops every name of its own kind, and only those.
    let to_unsub: Vec<Vec<u8>> = if args.is_empty() {
        names_of(slots, slot_idx, kind)
    } else {
        args.to_vec()
    };
    if to_unsub.is_empty() {
        // Nothing of this kind to drop; the other kinds keep the connection
        // in subscribe mode, and the reply counts what remains of this one.
        write_pubsub_header(writer, 3, proto).ok();
        write_bulk_string(writer, kind.unverb()).ok();
        write_null_bulk(writer).ok();
        write_integer(writer, sub_count(slots, slot_idx, kind) as i64).ok();
        writer.flush().ok();
        // Do not mark slot_freed — let subscribe_loop's cleanup call slot_free.
        return total() == 0;
    }
    for item in &to_unsub {
        unsub_fn(slots, slot_idx, std::slice::from_ref(item));
        write_pubsub_header(writer, 3, proto).ok();
        write_bulk_string(writer, kind.unverb()).ok();
        write_bulk_string(writer, crate::pubsub::shown_name(item)).ok();
        write_integer(writer, sub_count(slots, slot_idx, kind) as i64).ok();
    }
    writer.flush().ok();
    // No subscription left — but the slot still holds the connection's
    // internal tracking channel, so it was not reset on its own: the caller
    // frees it.
    let _ = slot_freed;
    total() == 0
}

fn write_value(w: &mut impl std::io::Write, v: &crate::commands::Value) -> std::io::Result<()> {
    use crate::commands::Value;
    match v {
        Value::Nil => write_null_bulk(w),
        Value::NilArray => write_null_array(w),
        Value::Int(n) => write_integer(w, *n),
        Value::Bulk(b) => write_bulk_string(w, b),
        Value::Simple(s) => write_simple_string(w, s),
        Value::Error(e) => write_error_verbatim(w, e),
        Value::CountedError(e) => write_counted_error(w, e),
        Value::Array(items) => {
            write_array_header(w, items.len())?;
            items.iter().try_for_each(|i| write_value(w, i))
        }
        Value::Map(pairs) => {
            write_array_header(w, pairs.len() * 2)?;
            pairs.iter().try_for_each(|(k, v)| {
                write_value(w, k)?;
                write_value(w, v)
            })
        }
        Value::Double(d) => write_bulk_string(w, crate::commands::format_score(*d).as_bytes()),
        Value::Set(items) => {
            write_array_header(w, items.len())?;
            items.iter().try_for_each(|i| write_value(w, i))
        }
        Value::Bool(b) => write_integer(w, i64::from(*b)),
        Value::Verbatim(text) => write_bulk_string(w, text.as_bytes()),
        Value::BigNum(n) => write_bulk_string(w, n.as_bytes()),
        Value::Attributed(_, v) | Value::Pushed(_, v) => write_value(w, v),
    }
}

/// A value framed as RESP3: maps, sets, doubles, booleans, verbatim strings
/// and the one null for every kind of nil.
fn write_value3(w: &mut impl std::io::Write, v: &crate::commands::Value) -> std::io::Result<()> {
    use crate::commands::Value;
    match v {
        Value::Nil | Value::NilArray => write!(w, "_\r\n"),
        Value::Int(n) => write_integer(w, *n),
        Value::Bulk(b) => write_bulk_string(w, b),
        Value::Simple(s) => write_simple_string(w, s),
        Value::Error(e) => write_error_verbatim(w, e),
        Value::CountedError(e) => write_counted_error(w, e),
        Value::Array(items) => {
            write_array_header(w, items.len())?;
            items.iter().try_for_each(|i| write_value3(w, i))
        }
        Value::Set(items) => {
            write!(w, "~{}\r\n", items.len())?;
            items.iter().try_for_each(|i| write_value3(w, i))
        }
        Value::Map(pairs) => {
            write_map_header(w, pairs.len())?;
            pairs.iter().try_for_each(|(k, v)| {
                write_value3(w, k)?;
                write_value3(w, v)
            })
        }
        Value::Double(d) => write!(w, ",{}\r\n", crate::commands::format_score(*d)),
        Value::Bool(b) => write!(w, "#{}\r\n", if *b { 't' } else { 'f' }),
        Value::Verbatim(text) => {
            write!(w, "={}\r\ntxt:", text.len() + 4)?;
            w.write_all(text.as_bytes())?;
            write!(w, "\r\n")
        }
        Value::BigNum(n) => write!(w, "({n}\r\n"),
        Value::Attributed(pairs, v) => {
            write!(w, "|{}\r\n", pairs.len())?;
            pairs.iter().try_for_each(|(k, v)| {
                write_value3(w, k)?;
                write_value3(w, v)
            })?;
            write_value3(w, v)
        }
        Value::Pushed(items, v) => {
            write!(w, ">{}\r\n", items.len())?;
            items.iter().try_for_each(|i| write_value3(w, i))?;
            write_value3(w, v)
        }
    }
}

/// A command's reply in the protocol the connection negotiated. RESP2 keeps
/// the writer that has always served it; RESP3 reframes the reply for the
/// command that produced it.
fn write_reply(
    w: &mut impl std::io::Write,
    response: Response,
    argv: &[Vec<u8>],
    proto: u8,
) -> std::io::Result<()> {
    if proto != 3 {
        return write_response(w, response);
    }
    // An error keeps the RESP2 writer's code vetting and errorstats counting.
    if let Response::Error(e) = &response {
        return write_error(w, e);
    }
    write_value3(w, &crate::resp3::shape(argv, response.into_value()))
}

fn write_response(w: &mut impl std::io::Write, response: Response) -> std::io::Result<()> {
    match response {
        Response::Pong(None) => write_simple_string(w, "PONG"),
        Response::Pong(Some(msg)) => write_bulk_string(w, &msg),
        Response::Null => write_null_bulk(w),
        Response::NullArray => write_null_array(w),
        Response::Ok => write_simple_string(w, "OK"),
        Response::Integer(n) => write_integer(w, n),
        Response::BulkString(data) => write_bulk_string(w, &data),
        Response::SimpleString(s) => write_simple_string(w, &s),
        Response::Array(items) => {
            write_array_header(w, items.len())?;
            for item in items {
                match item {
                    Some(data) => write_bulk_string(w, &data)?,
                    None => write_null_bulk(w)?,
                }
            }
            Ok(())
        }
        Response::IntegerArray(items) => {
            write_array_header(w, items.len())?;
            for n in items {
                write_integer(w, n)?;
            }
            Ok(())
        }
        Response::RankWithScore(rank, score) => {
            write_array_header(w, 2)?;
            write_integer(w, rank)?;
            write_bulk_string(w, &score)
        }
        Response::Value(v) => write_value(w, &v),
        // Consumed by the connection loop; never meant for a client.
        Response::StreamWait(_) => write_null_array(w),
        Response::ScanResult { cursor, keys } => {
            write_array_header(w, 2)?;
            write_bulk_string(w, cursor.to_string().as_bytes())?;
            write_array_header(w, keys.len())?;
            for item in keys {
                match item {
                    Some(data) => write_bulk_string(w, &data)?,
                    None => write_null_bulk(w)?,
                }
            }
            Ok(())
        }
        Response::Error(msg) => write_error(w, &msg),
    }
}

/// The write half of a connection. Remembers the first failed write, which is
/// how the read loop learns the client is gone.
struct ConnWriter {
    inner: BufWriter<TcpStream>,
    broken: bool,
    /// `CLIENT REPLY OFF|SKIP`: replies are produced and dropped.
    muted: bool,
    /// The command being answered, for a tracking client's read to be
    /// remembered before its reply leaves: once the client has the reply, a
    /// write from anyone else must invalidate what it read. Redis remembers
    /// the keys in `call()`, ahead of the reply.
    pending_read: Option<PendingRead>,
    /// QUIT was asked for: its OK goes out after the connection is torn
    /// down.
    quit_reply: bool,
    /// The client's pub/sub slot once it subscribes: its writes then wait
    /// in `WRITE_SLICE`s, and stop when the slot overflows.
    stall_limited: bool,
    subscriber: Option<usize>,
    /// Replies not yet sent, while a normal-class output limit is set: Redis
    /// keeps a client's replies until the event they answer is done, and a
    /// client whose replies pass the limit gets none of them and is closed.
    held: Vec<u8>,
    /// The command being answered has more of a pipeline behind it, already
    /// read: under a normal-class limit its reply waits for theirs, as
    /// Redis's waits for the whole read to be processed.
    more_input: bool,
}

struct PendingRead {
    slot: Option<&'static crate::server::ClientSlot>,
    id: u64,
    args: Vec<Vec<u8>>,
    multi: bool,
    /// For an EXEC: the queued commands it ran, each a read to remember.
    exec: Vec<Vec<Vec<u8>>>,
}

impl ConnWriter {
    fn new(stream: TcpStream) -> Self {
        Self {
            inner: BufWriter::new(stream),
            broken: false,
            muted: false,
            pending_read: None,
            quit_reply: false,
            stall_limited: false,
            subscriber: None,
            held: Vec::new(),
            more_input: false,
        }
    }

    /// From a client's first subscription, its writes wait for it in
    /// slices, so a client that stops reading is closed as soon as its queue
    /// passes the pubsub output limit, as Redis closes it.
    fn limit_stalls(&mut self, idx: usize) {
        self.subscriber = Some(idx);
        if !self.stall_limited {
            self.stall_limited = true;
            if let Err(e) = self.inner.get_ref().set_write_timeout(Some(WRITE_SLICE)) {
                eprintln!("pg_redis: set_write_timeout failed: {e}");
            }
        }
    }

    /// A subscriber's write that waited a slice: whether to give up on the
    /// connection rather than wait another.
    fn must_close(&self) -> bool {
        let overflowed = match (self.subscriber, crate::pubsub_state()) {
            (Some(idx), Some(slots)) => crate::pubsub::overflowed(slots, idx),
            _ => false,
        };
        let id = CONN_CLIENT.with(|c| c.get());
        overflowed
            || crate::server::slot_of(id)
                .is_some_and(|s| s.kill.load(std::sync::atomic::Ordering::Relaxed) != 0)
    }

    /// Run a write, waiting out the slices a subscriber's write times out in.
    /// What the socket took stays taken: a timed-out write is tried again
    /// with the rest.
    fn patiently<T>(
        &mut self,
        mut op: impl FnMut(&mut BufWriter<TcpStream>) -> io::Result<T>,
    ) -> io::Result<T> {
        loop {
            match op(&mut self.inner) {
                Err(e)
                    if self.stall_limited
                        && matches!(
                            e.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                        )
                        && !self.must_close() => {}
                r => return r,
            }
        }
    }

    /// Remember the pending command's keys, unless it answered with an error.
    fn remember_read(&mut self) {
        if let Some(p) = self.pending_read.take()
            && !crate::resp::REPLIED_ERROR.with(|e| e.get())
        {
            track_read(p.slot, p.id, &p.args, p.multi);
            for line in &p.exec {
                track_read(p.slot, p.id, line, false);
            }
        }
    }
}

impl Write for ConnWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.muted || self.broken {
            return Ok(buf.len());
        }
        // A subscriber's limit is the pubsub class's, on its queue.
        let hard = if self.stall_limited {
            0
        } else {
            crate::pubsub::normal_limits().hard
        };
        if hard > 0 {
            self.held.extend_from_slice(buf);
            // Redis counts what is past its static buffer in the 16 KB blocks
            // it allocates for it, and closes the client at the limit.
            let chunk = crate::pubsub::REPLY_CHUNK;
            let listed = self.held.len().saturating_sub(chunk).div_ceil(chunk) * chunk;
            if listed >= hard {
                self.held = Vec::new();
                self.broken = true;
                crate::server::count_output_limit_disconnection();
            }
            return Ok(buf.len());
        }
        let r = self
            .send_held()
            .and_then(|()| self.patiently(|w| w.write(buf)));
        self.broken |= r.is_err();
        r
    }

    fn flush(&mut self) -> io::Result<()> {
        self.remember_read();
        if self.broken {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        if self.more_input && !self.held.is_empty() {
            return Ok(());
        }
        let r = self
            .send_held()
            .and_then(|()| self.patiently(|w| w.flush()));
        self.broken |= r.is_err();
        r
    }
}

impl ConnWriter {
    /// Send what is held now, whatever follows in the pipeline: before the
    /// client blocks, and as the connection ends. Redis writes a blocked or
    /// departing client's replies then too.
    fn send_now(&mut self) {
        self.more_input = false;
        self.flush().ok();
    }

    fn send_held(&mut self) -> io::Result<()> {
        if self.held.is_empty() {
            return Ok(());
        }
        let held = std::mem::take(&mut self.held);
        // Held only for a normal client, whose writes never time out.
        self.inner.write_all(&held)
    }
}

/// Wait, as a blocked client, for a write to `keys` — or the deadline, a
/// CLIENT UNBLOCK, a CLIENT KILL, or the client hanging up — calling
/// `attempt` whenever a key's write counter moves and no older waiter shares
/// it. `attempt` answers `Some` once it has something. `None` means the
/// connection should close.
/// What a WATCH saw of a key. EXEC aborts when the key's write counter moved,
/// when the database was flushed while the key existed, or when the key
/// expired since — Redis counts an expiry as a touch.
struct Watched {
    version: u64,
    flush_epoch: u64,
    swap_epoch: u64,
    existed: bool,
    deadline_ms: Option<i64>,
}

impl Watched {
    fn broken(&self, version: u64, flush_epoch: u64) -> bool {
        version != self.version
            || (self.existed && flush_epoch != self.flush_epoch)
            || self
                .deadline_ms
                .is_some_and(|d| crate::server::now_ms() >= d)
    }
}

/// How long a write waits for the clients it unblocks to be served.
const SETTLE_LIMIT: Duration = Duration::from_millis(500);

/// The write counters of `(db, key)` pairs, paired with the ids the waiter
/// registry knows the keys by.
fn settle_targets(keys: &[(u8, Vec<u8>)]) -> Vec<(u64, u64)> {
    let Some(ctl) = crate::watch_state() else {
        return Vec::new();
    };
    keys.iter()
        .map(|(d, k)| {
            (
                crate::blocking::key_id(*d, k),
                crate::watch::version(ctl, *d, k),
            )
        })
        .collect()
}

/// After a write: wait until the clients blocked on what it wrote have been
/// served, as Redis serves them before the writer's reply.
fn settle(keys: Option<Vec<(u8, Vec<u8>)>>, wait_for_settling: bool) {
    if let Some(keys) = keys
        && crate::server::waiters_active()
    {
        crate::server::settle_waiters(&settle_targets(&keys), wait_for_settling, SETTLE_LIMIT);
    }
}

/// How a blocked command waits: until when, what it answers when the time
/// runs out, and `nokey` — whether a key that goes away serves it.
struct Wait {
    deadline_ms: i64,
    timeout_reply: Response,
    nokey: bool,
}

fn wait_blocked(
    parser: &RespParser,
    client: &crate::server::ClientHandle,
    db: u8,
    keys: &[Vec<u8>],
    wait: Wait,
    written: Vec<(u8, Vec<u8>)>,
    mut attempt: impl FnMut() -> Option<Response>,
) -> Option<Response> {
    let Wait {
        deadline_ms,
        timeout_reply,
        nokey,
    } = wait;
    let ids: Vec<u64> = keys
        .iter()
        .map(|k| crate::blocking::key_id(db, k))
        .collect();
    let versions = || -> Vec<u64> {
        match crate::watch_state() {
            Some(ctl) => keys
                .iter()
                .map(|k| crate::watch::version(ctl, db, k))
                .collect(),
            None => vec![],
        }
    };
    let mut seen = versions();
    let waiter = crate::server::WaiterHandle::register(&ids, &seen, nokey);
    client.set_flag(crate::server::flag::BLOCKED, true);
    let mut pending = false;
    let mut polling = false;
    let mut last_try = std::time::Instant::now();
    let outcome = loop {
        if client.killed() || parser.peer_closed() {
            break None;
        }
        if let Some(as_error) = client.take_unblock() {
            break Some(if as_error {
                Response::Error("UNBLOCKED client unblocked via CLIENT UNBLOCK".to_string())
            } else {
                timeout_reply
            });
        }
        if deadline_ms != 0 && crate::server::now_ms() >= deadline_ms {
            break Some(timeout_reply);
        }
        let now_v = versions();
        if now_v != seen {
            seen = now_v;
            pending = true;
            polling = false;
        }
        // A write that bypassed the counters is caught by trying now and then.
        if !pending && last_try.elapsed() >= Duration::from_millis(50) {
            pending = true;
            polling = true;
        }
        if pending && waiter.my_turn(&seen, polling) {
            pending = false;
            last_try = std::time::Instant::now();
            let tried_at = versions();
            if let Some(r) = attempt() {
                // Served: the clients this one's own write wakes are served
                // before it replies, as Redis chains them.
                waiter.set_settling();
                settle(Some(written), false);
                break Some(r);
            }
            waiter.mark_seen(&tried_at);
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    drop(waiter);
    client.set_flag(crate::server::flag::BLOCKED, false);
    outcome
}

/// The pub/sub channel MONITOR lines travel on. Its leading 0x01 marks it
/// internal: out of `PUBSUB CHANNELS` and out of every pattern subscription.
const MONITOR_CHANNEL: &[u8] = b"\x01pg_redis:monitor";

/// Redis's `sdscatrepr`: an argument quoted, with C escapes for anything not
/// printable.
fn repr(arg: &[u8], out: &mut String) {
    out.push('"');
    for &b in arg {
        match b {
            b'\\' => out.push_str("\\\\"),
            b'"' => out.push_str("\\\""),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            0x07 => out.push_str("\\a"),
            0x08 => out.push_str("\\b"),
            0x20..=0x7e => out.push(b as char),
            _ => out.push_str(&format!("\\x{b:02x}")),
        }
    }
    out.push('"');
}

/// Which arguments MONITOR shows as `(redacted)`: passwords, in the places
/// Redis redacts them.
fn redacted(parts: &[Vec<u8>]) -> Vec<bool> {
    let mut r = vec![false; parts.len()];
    let name = String::from_utf8_lossy(&parts[0]).to_ascii_uppercase();
    match name.as_str() {
        "AUTH" => r.iter_mut().skip(1).for_each(|x| *x = true),
        // Every rule of an ACL SETUSER: it may carry a password.
        "ACL"
            if parts
                .get(1)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"SETUSER")) =>
        {
            r.iter_mut().skip(2).for_each(|x| *x = true)
        }
        "HELLO" | "MIGRATE" => {
            for i in 1..parts.len() {
                if parts[i].eq_ignore_ascii_case(b"AUTH") {
                    let n = if name == "HELLO" { 2 } else { 1 };
                    (i + 1..(i + 1 + n).min(parts.len())).for_each(|j| r[j] = true);
                } else if parts[i].eq_ignore_ascii_case(b"AUTH2") {
                    (i + 1..(i + 3).min(parts.len())).for_each(|j| r[j] = true);
                }
            }
        }
        _ => {}
    }
    r
}

/// Send a command line to every MONITOR client, as Redis's
/// `replicationFeedMonitors` does: admin commands and the ones flagged
/// `skip_monitor` are never shown. Costs one atomic load when nobody watches.
fn feed_monitors(parts: &[Vec<u8>], db: u8, client: &crate::server::ClientHandle) {
    feed_monitors_from(parts, db, || client.addr());
}

/// What a script's `redis.call` runs, as MONITOR shows it: `[db lua]`.
pub(crate) fn feed_monitors_from_script(parts: &[Vec<u8>], db: u8) {
    feed_monitors_from(parts, db, || "lua".to_string());
}

fn feed_monitors_from(parts: &[Vec<u8>], db: u8, origin: impl FnOnce() -> String) {
    let Some(ctl) = crate::server::ctl() else {
        return;
    };
    if ctl.monitors.load(std::sync::atomic::Ordering::Relaxed) == 0 || parts.is_empty() {
        return;
    }
    let name = String::from_utf8_lossy(&parts[0]).to_ascii_lowercase();
    // The script commands are flagged skip-monitor, yet Redis feeds them to
    // MONITOR itself, ahead of the commands they run.
    let script = matches!(
        name.as_str(),
        "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro"
    );
    if !script
        && let Some(spec) = crate::commands::COMMAND_SPECS.get(name.as_str())
        && spec
            .flags
            .iter()
            .any(|f| *f == "admin" || *f == "skip_monitor")
    {
        return;
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let mut line = format!(
        "+{}.{:06} [{} {}] ",
        now.as_secs(),
        now.subsec_micros(),
        db,
        origin()
    );
    let hide = redacted(parts);
    for (i, a) in parts.iter().enumerate() {
        if i > 0 {
            line.push(' ');
        }
        if hide[i] {
            line.push_str("\"(redacted)\"");
        } else {
            repr(a, &mut line);
        }
    }
    line.push_str("\r\n");
    if let Some(pslots) = crate::pubsub_state() {
        crate::pubsub::publish(pslots, MONITOR_CHANNEL, line.as_bytes());
    }
}

/// MONITOR mode: every command any client runs, as it runs, until QUIT or
/// RESET. Returns whether the connection stays open.
fn monitor_loop(
    writer: &mut ConnWriter,
    parser: &mut RespParser,
    client: &crate::server::ClientHandle,
) -> bool {
    let (Some(ctl), Some(pslots)) = (crate::server::ctl(), crate::pubsub_state()) else {
        reply(writer, |w| write_error(w, PUBSUB_NOT_LOADED));
        return true;
    };
    let Some((idx, _)) =
        crate::pubsub::slot_alloc_and_subscribe(pslots, client.id, &[MONITOR_CHANNEL.to_vec()])
    else {
        reply(writer, |w| write_error(w, PUBSUB_FULL));
        return true;
    };
    ctl.monitors
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    client.set_flag(crate::server::flag::MONITOR, true);
    reply(writer, |w| write_simple_string(w, "OK"));
    let keep = loop {
        while let Some((_, _, payload)) = crate::pubsub::poll_message(pslots, idx) {
            writer.write_all(&payload).ok();
        }
        writer.flush().ok();
        if writer.broken || client.killed() {
            break false;
        }
        if parser.has_buffered() || parser.wait_readable(Duration::from_millis(2)) {
            match parser.read_command() {
                Err(_) => break false,
                Ok(p) if p.is_empty() => {}
                Ok(p) => match String::from_utf8_lossy(&p[0]).to_ascii_uppercase().as_str() {
                    "QUIT" => {
                        writer.quit_reply = true;
                        break false;
                    }
                    "RESET" => {
                        reply(writer, |w| write_simple_string(w, "RESET"));
                        break true;
                    }
                    _ => {}
                },
            }
        }
    };
    ctl.monitors
        .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    client.set_flag(crate::server::flag::MONITOR, false);
    crate::pubsub::slot_free(pslots, idx);
    keep
}

/// Run one data command on the dispatcher and wait for its reply.
fn dispatch_one(cmd_tx: &mpsc::SyncSender<DispatchMsg>, cmd: Command, db: u8) -> Response {
    let (resp_tx, resp_rx) = mpsc::sync_channel(1);
    let origin = CONN_CLIENT.with(|c| c.get());
    if cmd_tx
        .send(DispatchMsg::Cmd(cmd, db, origin, resp_tx, None))
        .is_err()
    {
        return Response::Error("ERR server is shutting down".to_string());
    }
    resp_rx
        .recv()
        .unwrap_or_else(|_| Response::Error("ERR server is shutting down".to_string()))
}

/// What a command was, for the accounting done once it has replied.
struct InFlight {
    started: std::time::Instant,
    stat: Option<usize>,
    rejected: bool,
    args: Vec<Vec<u8>>,
    /// The database it ran on, for the access fields of a logged one.
    db: u8,
    /// Queued inside MULTI: it has not run.
    queued: bool,
    /// For an EXEC that ran: each queued command and its database.
    exec: Vec<(Vec<Vec<u8>>, u8)>,
}

/// One command an `EXEC` ran, counted as Redis's `call()` counts it: a call,
/// failed when its own reply is an error.
fn count_exec_step(line: &[Vec<u8>], failed: bool) {
    if let Some(i) = stat_index(&stat_name(line)) {
        crate::server::count_command(i, 0, failed, false);
    }
}

/// Write an `EXEC` step's error: a queued `AUTH` that failed is a call that
/// failed; a command the ACL refused at `EXEC` never ran.
fn exec_refusal(writer: &mut ConnWriter, line: &[Vec<u8>], e: &str) {
    if line
        .first()
        .is_some_and(|c| c.eq_ignore_ascii_case(b"AUTH"))
    {
        count_exec_step(line, true);
    }
    write_error(writer, e).ok();
}

/// Index of a command in the generated table, which is also its
/// `INFO commandstats` slot.
pub(crate) fn stat_index(name: &str) -> Option<usize> {
    static INDEX: std::sync::LazyLock<HashMap<&'static str, usize>> =
        std::sync::LazyLock::new(|| {
            crate::redis_tables::COMMANDS
                .iter()
                .enumerate()
                .map(|(i, c)| (c.name, i))
                .collect()
        });
    INDEX.get(name).copied()
}

/// The name a command line is counted under: `config|get` for a container's
/// subcommand, the command itself otherwise.
pub(crate) fn stat_name(parts: &[Vec<u8>]) -> String {
    // The commands with subcommands, so every other command (nearly every
    // one a client sends) is named without building a `top|sub` to look up.
    static CONTAINERS: std::sync::LazyLock<std::collections::HashSet<&'static str>> =
        std::sync::LazyLock::new(|| {
            crate::redis_tables::COMMANDS
                .iter()
                .filter_map(|c| c.name.split_once('|').map(|(top, _)| top))
                .collect()
        });
    let top = String::from_utf8_lossy(&parts[0]).to_ascii_lowercase();
    if CONTAINERS.contains(top.as_str())
        && let Some(sub) = parts.get(1)
    {
        let full = format!(
            "{top}|{}",
            String::from_utf8_lossy(sub).to_ascii_lowercase()
        );
        if stat_index(&full).is_some() {
            return full;
        }
    }
    top
}

/// Close out a command: commandstats, latency, and the slow log.
/// Whether a command queued in MULTI, or an EXEC holding it, is refused for
/// memory: one that may grow a memory database while the arena is past the
/// limit under `noeviction`. Under an evicting policy the worker evicts
/// before running it, which a connection thread cannot do, so it is let
/// through and meets the limit there.
fn refused_for_memory(cmd: &Command, _db: u8) -> bool {
    cmd.may_grow()
        && crate::shm::over_limit()
        && crate::access::settings().policy == crate::access::Policy::NoEviction
}

fn oom_text() -> String {
    match crate::commands::mem_out_of_memory() {
        Response::Error(e) => e,
        _ => String::new(),
    }
}

/// The database a command queued now will run on: the connection's, or
/// what a SELECT queued before it chose.
fn queued_db(queue: &Queue, db: u8) -> u8 {
    queue
        .iter()
        .flatten()
        .filter_map(|(c, _)| match c {
            Command::Select { db } => Some(*db),
            _ => None,
        })
        .next_back()
        .unwrap_or(db)
}

fn finish(job: InFlight, client: &crate::server::ClientHandle) {
    let usec = job.started.elapsed().as_micros() as u64;
    crate::eventloop::command(usec);
    // A logged database's keys are touched here, after the command, from
    // the keys its arguments name (`access::after_command`).
    if !job.queued && !job.rejected {
        let no_touch = client.slot().is_some_and(|s| {
            s.flags.load(std::sync::atomic::Ordering::Relaxed) & crate::server::flag::NO_TOUCH != 0
        });
        crate::access::after_command(job.db, &job.args, no_touch);
        for (line, at) in &job.exec {
            crate::access::after_command(*at, line, no_touch);
        }
    }
    let failed = crate::resp::REPLIED_ERROR.with(|e| e.replace(false));
    let rejected = job.rejected || crate::resp::REPLIED_REJECTION.with(|e| e.replace(false));
    // A command queued in MULTI is counted when EXEC runs it
    // (`count_exec_step`); one refused as it was queued, now.
    if let Some(i) = job.stat
        && (!job.queued || rejected)
    {
        crate::server::count_command(i, usec, failed && !rejected, rejected);
        // The latency monitor's `command` or `fast-command` event.
        if !rejected {
            let fast = crate::redis_tables::COMMANDS[i].flags.contains(&"fast");
            let event = if fast {
                crate::latency::FAST_COMMAND
            } else {
                crate::latency::COMMAND
            };
            crate::latency::record(event, usec / 1000);
        }
    }
    let threshold = crate::config::get_i64("slowlog-log-slower-than");
    // An EXEC's commands are logged as they run (`slowlog_exec_steps`).
    let exec = job
        .args
        .first()
        .is_some_and(|c| c.eq_ignore_ascii_case(b"EXEC"));
    if threshold >= 0 && usec as i64 >= threshold && !job.rejected && !exec {
        let max_len = crate::config::get_i64("slowlog-max-len").max(0) as usize;
        // The slow log hides passwords where MONITOR does.
        let hide = redacted(&job.args);
        let args: Vec<Vec<u8>> = job
            .args
            .iter()
            .zip(hide)
            .map(|(a, h)| if h { b"(redacted)".to_vec() } else { a.clone() })
            .collect();
        crate::server::slowlog_push(&args, usec as i64, &client.addr(), &client.name(), max_len);
    }
}

/// Hold a command while `CLIENT PAUSE` applies to it: every command under
/// PAUSE ALL, the ones that may write under PAUSE WRITE.
/// `CLIENT PAUSE`: hold the command until the pause ends. Under `WRITE`, only
/// what `is_write` says is a write waits; it is only asked once a pause is on.
/// A held client counts as blocked, as Redis counts it.
fn wait_while_paused(client: &crate::server::ClientHandle, is_write: impl FnOnce() -> bool) {
    let Some(ctl) = crate::server::ctl() else {
        return;
    };
    use std::sync::atomic::Ordering::Relaxed;
    let paused = || {
        let until = ctl.pause_until_ms.load(Relaxed);
        until != 0 && crate::server::now_ms() < until
    };
    if !paused() {
        return;
    }
    if ctl.pause_writes_only.load(Relaxed) == 1 && !is_write() {
        return;
    }
    client.set_flag(crate::server::flag::BLOCKED, true);
    while paused() {
        std::thread::sleep(Duration::from_millis(5));
    }
    client.set_flag(crate::server::flag::BLOCKED, false);
}

/// Whether `CLIENT PAUSE WRITE` holds this command: Redis's write and
/// may-replicate flags, a script by what it declares, and an EXEC by what it
/// queued.
fn pause_holds(
    parts: &[Vec<u8>],
    spec_name: &str,
    queue: Option<&Queue>,
    cmd_tx: &mpsc::SyncSender<DispatchMsg>,
) -> bool {
    let name = spec_name.to_ascii_uppercase();
    let flags_of = |sha: Option<String>, function: Option<Vec<u8>>| match dispatch_one(
        cmd_tx,
        Command::Script(crate::scripting::ScriptCmd::Flags { sha, function }),
        0,
    ) {
        Response::Integer(f) => f,
        _ => -1,
    };
    match name.as_str() {
        "EVAL" => parts
            .get(1)
            .is_none_or(|b| crate::scripting::flags_write(crate::scripting::body_flags(b))),
        "EVALSHA" => crate::scripting::flags_write(flags_of(
            parts
                .get(1)
                .map(|s| String::from_utf8_lossy(s).to_ascii_lowercase()),
            None,
        )),
        "FCALL" => crate::scripting::flags_write(flags_of(None, parts.get(1).cloned())),
        "EXEC" => queue.is_some_and(|q| {
            q.iter().flatten().any(|(_, line)| {
                let n = stat_name(line);
                pause_holds(line, &n, None, cmd_tx)
            })
        }),
        _ => crate::commands::COMMAND_SPECS
            .get(spec_name)
            .is_some_and(|s| {
                s.flags
                    .iter()
                    .any(|f| *f == "write" || *f == "may_replicate")
            }),
    }
}

fn reply<W: std::io::Write>(w: &mut W, f: impl FnOnce(&mut W) -> std::io::Result<()>) {
    f(w).ok();
    w.flush().ok();
}

fn flush(w: &mut impl std::io::Write) {
    w.flush().ok();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::Duration;

    /// Stands in for the SPI dispatcher: answers every command with +OK and
    /// reports which db each single command was routed to.
    fn fake_dispatcher(cmd_rx: mpsc::Receiver<DispatchMsg>) -> mpsc::Receiver<u8> {
        let (db_tx, db_rx) = mpsc::sync_channel(16);
        std::thread::spawn(move || {
            for msg in cmd_rx {
                match msg {
                    DispatchMsg::Cmd(_, db, _, resp_tx, _) => {
                        db_tx.send(db).ok();
                        resp_tx.send(Response::Ok).ok();
                    }
                    DispatchMsg::Batch(cmds, _, resp_tx, _) => {
                        resp_tx
                            .send(Some(cmds.iter().map(|_| Response::Ok).collect()))
                            .ok();
                    }
                    DispatchMsg::FireAndForget(..) => {}
                    DispatchMsg::Move(_, _, tx) | DispatchMsg::Evict(tx) => {
                        tx.send(()).ok();
                    }
                }
            }
        });
        db_rx
    }

    struct Conn {
        client: TcpStream,
        dispatched: mpsc::Receiver<u8>,
    }

    impl Conn {
        fn open(default_db: u8) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let (cmd_tx, cmd_rx) = mpsc::sync_channel::<DispatchMsg>(256);
            let dispatched = fake_dispatcher(cmd_rx);
            std::thread::spawn(move || {
                let (stream, _) = listener.accept().unwrap();
                conn_loop(stream, cmd_tx, default_db);
            });
            let client = TcpStream::connect(addr).unwrap();
            client
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            Conn { client, dispatched }
        }

        fn send(&mut self, parts: &[&str]) -> &mut Self {
            let mut buf = format!("*{}\r\n", parts.len());
            for p in parts {
                buf.push_str(&format!("${}\r\n{}\r\n", p.len(), p));
            }
            self.client.write_all(buf.as_bytes()).unwrap();
            self
        }

        /// Read one RESP line, stripping the CRLF.
        fn line(&mut self) -> String {
            let mut out = String::new();
            let mut byte = [0u8; 1];
            loop {
                self.client.read_exact(&mut byte).unwrap();
                match byte[0] {
                    b'\n' => return out,
                    b'\r' => {}
                    c => out.push(c as char),
                }
            }
        }

        fn reply_to(&mut self, parts: &[&str]) -> String {
            self.send(parts).line()
        }

        /// The db a dispatched command was routed to, or None if nothing was dispatched.
        fn routed_db(&mut self) -> Option<u8> {
            self.dispatched.recv_timeout(Duration::from_secs(2)).ok()
        }

        fn dispatched_nothing(&mut self) -> bool {
            self.dispatched
                .recv_timeout(Duration::from_millis(100))
                .is_err()
        }
    }

    // ─────────────────────────── db selection ────────────────────────────────

    #[test]
    fn commands_route_to_the_connection_default_db() {
        for default_db in [0u8, 1] {
            let mut c = Conn::open(default_db);
            c.send(&["SET", "k", "v"]);
            assert_eq!(c.routed_db(), Some(default_db));
        }
    }

    #[test]
    fn select_switches_the_db_for_subsequent_commands() {
        let mut c = Conn::open(1);
        assert_eq!(c.reply_to(&["SELECT", "0"]), "+OK");
        c.send(&["SET", "k", "v"]);
        assert_eq!(c.routed_db(), Some(0));

        assert_eq!(c.reply_to(&["SELECT", "1"]), "+OK");
        c.send(&["SET", "k", "v"]);
        assert_eq!(c.routed_db(), Some(1));
    }

    #[test]
    fn selected_db_is_per_connection() {
        let (mut a, mut b) = (Conn::open(1), Conn::open(0));
        a.reply_to(&["SELECT", "2"]);
        b.reply_to(&["SELECT", "3"]);
        a.send(&["SET", "k", "v"]);
        b.send(&["SET", "k", "v"]);
        assert_eq!(a.routed_db(), Some(2), "connection A kept its own db");
        assert_eq!(b.routed_db(), Some(3), "connection B kept its own db");
    }

    // ───────────────────────────── dispatch ──────────────────────────────────

    #[test]
    fn data_commands_reach_the_dispatcher() {
        for cmd in [&["SET", "k", "v"][..], &["GET", "k"], &["DEL", "k"]] {
            let mut c = Conn::open(1);
            c.send(cmd);
            assert!(c.routed_db().is_some(), "{cmd:?} must reach the dispatcher");
        }
    }

    #[test]
    fn connection_local_commands_never_reach_the_dispatcher() {
        for cmd in [&["PING"][..], &["SELECT", "0"], &["MULTI"], &["UNWATCH"]] {
            let mut c = Conn::open(1);
            c.reply_to(cmd);
            assert!(c.dispatched_nothing(), "{cmd:?} must be answered locally");
        }
    }

    #[test]
    fn sets_and_msets_merge_into_one_write_per_database() {
        let parse = |line: &[&str]| {
            let parts: Vec<Vec<u8>> = line.iter().map(|a| a.as_bytes().to_vec()).collect();
            Command::parse(&parts).unwrap()
        };
        let pair = |k: &str, v: &str| (k.as_bytes().to_vec(), v.as_bytes().to_vec());
        let cmds = vec![
            (parse(&["MSET", "b", "1", "a", "2"]), 8),
            (parse(&["SET", "a", "3"]), 8),
            (parse(&["MSET", "c", "4"]), 9),
        ];
        // In the order the commands ran: `Store::mset` keeps the last value
        // of a key named twice.
        assert_eq!(
            plain_sets(&cmds),
            Some(vec![
                (8, vec![pair("b", "1"), pair("a", "2"), pair("a", "3")]),
                (9, vec![pair("c", "4")]),
            ])
        );
        // Anything else in the batch, an option on a SET included, and each
        // command runs on its own.
        for other in [
            &["SET", "a", "1", "NX"][..],
            &["MSETNX", "a", "1"],
            &["GET", "a"],
        ] {
            let mixed = vec![(parse(&["MSET", "a", "1"]), 8), (parse(other), 8)];
            assert_eq!(plain_sets(&mixed), None, "{other:?}");
        }
    }

    #[test]
    fn dispatcher_reply_is_forwarded_to_the_client() {
        let mut c = Conn::open(1);
        assert_eq!(c.reply_to(&["SET", "k", "v"]), "+OK");
    }

    // ─────────────────────────── MULTI / WATCH ───────────────────────────────

    #[test]
    fn simple_commands_get_their_documented_replies() {
        let cases: &[(&[&str], &str)] = &[
            (&["PING"], "+PONG"),
            (&["MULTI"], "+OK"),
            (&["UNWATCH"], "+OK"),
            // Redis's reply when the default user has no password.
            (
                &["AUTH", "anything"],
                "-ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?",
            ),
        ];
        for (cmd, expected) in cases {
            let mut c = Conn::open(1);
            assert_eq!(&c.reply_to(cmd), expected, "for {cmd:?}");
        }
    }

    /// WATCH needs the shared-memory counters, which exist only under
    /// `shared_preload_libraries`. Refusing is the safe answer: a +OK would let
    /// EXEC commit over a conflict it could not observe.
    #[test]
    fn watch_refuses_when_shared_memory_is_unavailable() {
        let mut c = Conn::open(1);
        let resp = c.reply_to(&["WATCH", "mykey"]);
        assert!(
            resp.starts_with("-ERR") && resp.contains("shared_preload_libraries"),
            "WATCH should refuse without shared memory, got {resp}"
        );
    }

    #[test]
    fn transaction_commands_out_of_context_return_errors() {
        // (setup, command that should error)
        let cases: &[(&[&[&str]], &[&str])] = &[
            (&[], &["EXEC"]),
            (&[], &["DISCARD"]),
            (&[&["MULTI"]], &["MULTI"]),
            (&[&["MULTI"]], &["WATCH", "k"]),
        ];
        for (setup, cmd) in cases {
            let mut c = Conn::open(1);
            for s in *setup {
                c.reply_to(s);
            }
            let resp = c.reply_to(cmd);
            assert!(resp.starts_with("-ERR"), "{cmd:?} should error, got {resp}");
        }
    }

    #[test]
    fn queued_commands_execute_on_exec() {
        let mut c = Conn::open(1);
        assert_eq!(c.reply_to(&["MULTI"]), "+OK");
        assert_eq!(c.reply_to(&["SET", "k", "v"]), "+QUEUED");
        c.send(&["EXEC"]);
        assert_eq!(c.line(), "*1", "EXEC returns one reply per queued command");
        assert_eq!(c.line(), "+OK");
    }

    #[test]
    fn discard_drops_the_queue_without_executing_it() {
        let mut c = Conn::open(1);
        c.reply_to(&["MULTI"]);
        c.reply_to(&["SET", "k", "v"]);
        assert_eq!(c.reply_to(&["DISCARD"]), "+OK");
        assert!(
            c.dispatched_nothing(),
            "discarded commands must not be executed"
        );
    }
}
