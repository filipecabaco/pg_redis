/**
 * The cases `parity.ts --valkey` runs: commands newer than Redis 7.2, which
 * the 7.2 reference cannot answer, diffed against Valkey 9.2.1, the
 * BSD-licensed fork that has them. Today that is the hash-field TTL family
 * (`HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HTTL`, `HPTTL`,
 * `HEXPIRETIME`, `HPEXPIRETIME`, `HPERSIST`) and what it does to the
 * commands around it.
 *
 * Steps whose first word starts with `@` are run by the harness, not sent:
 *
 *   ["@SLEEP", ms]   wait, on both servers at once
 *   ["@EVENTS"]      the keyspace events heard since the last `@EVENTS`, in
 *                    order, as "event key"; the database number is left out,
 *                    as the halves are numbered differently
 *
 * An argument `@PEER-DUMP` is replaced by the payload the *other* server's
 * last `DUMP` returned, so each restores what the other wrote. The two run
 * in lockstep for that, one step each.
 *
 * Every case starts with keyspace events off, the active expiry cycle on,
 * `maxmemory` 0, the stats reset and the database empty.
 */

type Cmd = string[];
type Register = (name: string, ...cmds: Cmd[]) => void;
type Helpers = {
	/** The reply's elements compare in any order: a hashtable's. */
	anyOrder: (cmd: Cmd) => Cmd;
	/** A reply of clock readings compared by class (gone, none, set). */
	clocked: (cmd: Cmd) => Cmd;
};

/** 2100-01-01T00:00:00Z: a deadline no case outlives, and one that reads
 * back the same on both servers. */
const FAR_S = 4102444800;
const far = (plusMs = 0) => String(FAR_S * 1000 + plusMs);
const farS = (plus = 0) => String(FAR_S + plus);

const many = (n: number, f: (i: number) => string[]) => Array.from({ length: n }, (_, i) => f(i)).flat();

export function valkeyCases(c: Register, { anyOrder, clocked }: Helpers) {
	// ───────────────────────── Replies, field by field ─────────────────────────

	c(
		"HEXPIRE family replies",
		["HEXPIRE", "missing", "100", "FIELDS", "2", "a", "b"],
		["HPEXPIRE", "missing", "100", "FIELDS", "1", "a"],
		["HSET", "h", "a", "1", "b", "2", "c", "3"],
		["HEXPIRE", "h", "100", "FIELDS", "2", "a", "nope"],
		["HPEXPIRE", "h", "100000", "FIELDS", "1", "b"],
		["HEXPIREAT", "h", farS(), "FIELDS", "1", "c"],
		["HPEXPIREAT", "h", far(1), "FIELDS", "1", "c"],
		["HEXPIRETIME", "h", "FIELDS", "1", "c"],
		["HPEXPIRETIME", "h", "FIELDS", "1", "c"],
		clocked(["HPEXPIRETIME", "h", "FIELDS", "3", "a", "b", "nope"]),
		["HTTL", "h", "FIELDS", "3", "a", "b", "nope"],
		["HPTTL", "h", "FIELDS", "1", "c"],
		["HEXPIRE", "h", "100", "FIELDS", "2", "a", "a"],
		["hexpire", "h", "100", "fields", "1", "a"],
		["HGETALL", "h"],
		["HLEN", "h"],
		["TYPE", "h"],
		["OBJECT", "ENCODING", "h"],
	);
	c(
		"HTTL, HEXPIRETIME and HPERSIST",
		["HTTL", "missing", "FIELDS", "1", "a"],
		["HPTTL", "missing", "FIELDS", "2", "a", "b"],
		["HEXPIRETIME", "missing", "FIELDS", "1", "a"],
		["HPEXPIRETIME", "missing", "FIELDS", "1", "a"],
		["HPERSIST", "missing", "FIELDS", "1", "a"],
		["HSET", "h", "a", "1", "b", "2"],
		["HTTL", "h", "FIELDS", "2", "a", "nope"],
		["HPEXPIREAT", "h", far(499), "FIELDS", "1", "a"],
		["HEXPIRETIME", "h", "FIELDS", "1", "a"],
		["HPEXPIREAT", "h", far(500), "FIELDS", "1", "a"],
		["HEXPIRETIME", "h", "FIELDS", "1", "a"],
		["HPEXPIREAT", "h", far(1), "FIELDS", "1", "a"],
		["HEXPIRETIME", "h", "FIELDS", "1", "a"],
		["HPEXPIRETIME", "h", "FIELDS", "2", "a", "b"],
		["HPERSIST", "h", "FIELDS", "3", "a", "b", "nope"],
		["HPERSIST", "h", "FIELDS", "1", "a"],
		["HTTL", "h", "FIELDS", "1", "a"],
		["HPERSIST", "h", "FIELDS", "2", "a", "a"],
	);
	c(
		"HTTL rounds to the nearest second",
		["HSET", "h", "a", "1", "b", "2", "c", "3"],
		["HPEXPIRE", "h", "100400", "FIELDS", "1", "a"],
		["HPEXPIRE", "h", "100600", "FIELDS", "1", "b"],
		["HPEXPIRE", "h", "1400", "FIELDS", "1", "c"],
		["HTTL", "h", "FIELDS", "3", "a", "b", "c"],
	);

	// ──────────────────────────────── Conditions ────────────────────────────────

	c(
		"NX, XX, GT and LT",
		["HSET", "h", "a", "1", "b", "2"],
		["HEXPIRE", "h", "100", "NX", "FIELDS", "2", "a", "b"],
		["HEXPIRE", "h", "200", "NX", "FIELDS", "1", "a"],
		["HPERSIST", "h", "FIELDS", "1", "b"],
		["HEXPIRE", "h", "200", "XX", "FIELDS", "2", "a", "b"],
		["HEXPIRE", "h", "300", "GT", "FIELDS", "2", "a", "b"],
		["HEXPIRE", "h", "250", "GT", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "250", "LT", "FIELDS", "2", "a", "b"],
		["HEXPIRE", "h", "260", "LT", "FIELDS", "1", "a"],
		["HPERSIST", "h", "FIELDS", "1", "b"],
		["HTTL", "h", "FIELDS", "2", "a", "b"],
		["HEXPIRE", "h", "100", "nx", "FIELDS", "1", "nope"],
	);
	c(
		"XX stands with GT or LT",
		["HSET", "h", "a", "1", "b", "2"],
		["HEXPIRE", "h", "100", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "200", "XX", "GT", "FIELDS", "2", "a", "b"],
		["HEXPIRE", "h", "50", "XX", "GT", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "150", "GT", "XX", "FIELDS", "2", "a", "b"],
		["HEXPIRE", "h", "300", "XX", "LT", "FIELDS", "2", "a", "b"],
		["HEXPIRE", "h", "100", "LT", "XX", "FIELDS", "2", "a", "b"],
		["HEXPIRE", "h", "100", "XX", "XX", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "NX", "NX", "FIELDS", "1", "b"],
		["HEXPIRE", "h", "300", "GT", "GT", "FIELDS", "1", "a"],
		["HTTL", "h", "FIELDS", "2", "a", "b"],
	);
	c(
		"conditions that cannot stand together",
		["HSET", "h", "a", "1"],
		["HEXPIRE", "h", "100", "NX", "XX", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "XX", "NX", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "NX", "GT", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "LT", "NX", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "GT", "LT", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "XX", "GT", "LT", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "BOGUS", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "NX", "BOGUS", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "BOGUS", "NX", "XX", "FIELDS", "1", "a"],
		["HTTL", "h", "FIELDS", "1", "a"],
	);

	// ─────────────────────────── The line, and its errors ───────────────────────

	c(
		"HEXPIRE's line and its errors",
		["HSET", "h", "a", "1"],
		["HEXPIRE", "h", "100", "FIELDS", "0", "a"],
		["HEXPIRE", "h", "100", "FIELDS", "-1", "a"],
		["HEXPIRE", "h", "100", "FIELDS", "x", "a"],
		["HEXPIRE", "h", "100", "FIELDS", "2", "a"],
		["HEXPIRE", "h", "100", "FIELDS", "1", "a", "b"],
		["HEXPIRE", "h", "100", "FIELD", "1", "a"],
		["HEXPIRE", "h", "100", "NX", "1", "a", "b"],
		["HEXPIRE", "h", "100", "a", "b", "FIELDS"],
		["HEXPIRE", "h", "100", "FIELDS", "1", "FIELDS"],
		["HEXPIRE", "h", "100", "FIELDS", "1", "a", "NX"],
		["HEXPIRE", "h", "100", "FIELDS", "2", "a", "NX"],
		["HEXPIRE", "h", "notanumber", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "-1", "FIELDS", "1", "a"],
		["HPEXPIRE", "h", "-1", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "1.5", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "9223372036854775807", "FIELDS", "1", "a"],
		["HEXPIREAT", "h", "9223372036854775", "FIELDS", "1", "a"],
		["HPEXPIRE", "h", "9223372036854775807", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "notanumber", "FIELDS", "2", "a"],
		["HEXPIRE", "h", "-1", "BOGUS", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "FIELDS", "1"],
		["HEXPIRE", "h", "100", "FIELDS"],
		["HTTL", "h", "FIELDS", "1", "a"],
	);
	c(
		"deadlines far in the future",
		["HSET", "h", "a", "1", "b", "2", "c", "3"],
		["HPEXPIREAT", "h", "281474976710655", "FIELDS", "1", "a"],
		["HPEXPIRETIME", "h", "FIELDS", "1", "a"],
		["HPEXPIREAT", "h", "281474976710656", "FIELDS", "1", "b"],
		["HPEXPIRETIME", "h", "FIELDS", "1", "b"],
		["HEXPIREAT", "h", "281474976710", "FIELDS", "1", "c"],
		["HEXPIRETIME", "h", "FIELDS", "1", "c"],
		["HGETALL", "h"],
	);
	c(
		"HTTL's and HPERSIST's line and their errors",
		["HSET", "h", "a", "1"],
		["HTTL", "h", "FIELDS", "0", "a"],
		["HTTL", "h", "FIELDS", "-1", "a"],
		["HTTL", "h", "FIELDS", "x", "a"],
		["HTTL", "h", "FIELDS", "2", "a"],
		["HTTL", "h", "FIELDS", "1", "a", "b"],
		["HTTL", "h", "FIELD", "1", "a"],
		["HPTTL", "h", "NX", "1", "a"],
		["HEXPIRETIME", "h", "FIELDS", "2", "a"],
		["HPEXPIRETIME", "h", "fields", "1", "a"],
		["HPERSIST", "h", "FIELDS", "0", "a"],
		["HPERSIST", "h", "FIELDS", "x", "a"],
		["HPERSIST", "h", "FIELDS", "2", "a"],
		["HPERSIST", "h", "FIELD", "1", "a"],
		["HPERSIST", "h", "fields", "1", "a"],
	);
	c(
		"errors against the type check",
		["SET", "s", "v"],
		["HEXPIRE", "s", "100", "FIELDS", "1", "a"],
		["HEXPIRE", "s", "100", "FIELDS", "2", "a"],
		["HEXPIRE", "s", "-1", "FIELDS", "1", "a"],
		["HEXPIRE", "s", "x", "FIELDS", "1", "a"],
		["HEXPIRE", "s", "100", "NX", "XX", "FIELDS", "1", "a"],
		["HEXPIRE", "s", "100", "BOGUS", "FIELDS", "1", "a"],
		["HTTL", "s", "FIELDS", "1", "a"],
		["HTTL", "s", "FIELDS", "2", "a"],
		["HTTL", "s", "FIELD", "1", "a"],
		["HPERSIST", "s", "FIELDS", "1", "a"],
		["HPERSIST", "s", "FIELDS", "2", "a"],
		["HPEXPIRETIME", "s", "FIELDS", "x", "a"],
	);
	c(
		"arity",
		["HEXPIRE", "h", "100", "FIELDS", "1"],
		["HEXPIRE", "h", "100", "FIELDS"],
		["HEXPIRE", "h"],
		["HPEXPIREAT", "h", "1", "FIELDS"],
		["HTTL", "h", "FIELDS", "1"],
		["HTTL", "h", "FIELDS"],
		["HPERSIST", "h", "FIELDS"],
		["HEXPIRETIME", "h"],
	);

	// ─────────────────────────── A deadline already past ────────────────────────

	c(
		"a deadline already past deletes the field",
		["HSET", "h", "a", "1", "b", "2", "c", "3"],
		["HEXPIRE", "h", "0", "FIELDS", "2", "a", "nope"],
		["HLEN", "h"],
		["HGETALL", "h"],
		["HPEXPIREAT", "h", "1", "FIELDS", "2", "b", "b"],
		["HEXPIREAT", "h", "1", "NX", "FIELDS", "1", "c"],
		["HEXPIRE", "h", "100", "FIELDS", "1", "c"],
		["HEXPIRE", "h", "0", "GT", "FIELDS", "1", "c"],
		["HEXPIRE", "h", "0", "LT", "FIELDS", "1", "c"],
		["EXISTS", "h"],
		["HSET", "h2", "x", "1", "y", "2"],
		["HEXPIRE", "h2", "100", "FIELDS", "1", "x"],
		["HPEXPIRE", "h2", "0", "FIELDS", "2", "x", "y"],
		["EXISTS", "h2"],
		["HEXPIRE", "missing", "0", "FIELDS", "1", "a"],
	);

	// ─────────────────────── Writes that keep or clear a TTL ────────────────────

	c(
		"writes that keep or clear a field's TTL",
		["HSET", "h", "a", "1", "b", "2", "c", "3", "d", "x"],
		["HEXPIRE", "h", "100", "FIELDS", "4", "a", "b", "c", "d"],
		["HSET", "h", "a", "9"],
		["HSETNX", "h", "b", "9"],
		["HINCRBY", "h", "c", "1"],
		["HINCRBYFLOAT", "h", "c", "0.5"],
		["HMSET", "h", "d", "y"],
		["HTTL", "h", "FIELDS", "4", "a", "b", "c", "d"],
		["HGETALL", "h"],
		["HDEL", "h", "b"],
		["HSET", "h", "b", "new"],
		["HTTL", "h", "FIELDS", "1", "b"],
		["HGETALL", "h"],
	);

	// ───────────────────────────── Order and encodings ──────────────────────────

	c(
		"a TTL leaves a listpack's order alone",
		["HSET", "h", "c", "1", "a", "2", "b", "3", "d", "4"],
		["HEXPIRE", "h", "300", "FIELDS", "1", "d"],
		["HEXPIRE", "h", "100", "FIELDS", "1", "b"],
		["HEXPIRE", "h", "200", "FIELDS", "1", "c"],
		["OBJECT", "ENCODING", "h"],
		["HGETALL", "h"],
		["HKEYS", "h"],
		["HVALS", "h"],
		["HSCAN", "h", "0"],
		["HPERSIST", "h", "FIELDS", "1", "b"],
		["HGETALL", "h"],
		["HSET", "h", "c", "9"],
		["HGETALL", "h"],
		["HRANDFIELD", "h", "10", "WITHVALUES"],
		["HSET", "h", "e", "5"],
		["HGETALL", "h"],
		["OBJECT", "ENCODING", "h"],
	);
	c(
		"a hash with field TTLs outgrows its listpack",
		["HSET", "h", ...many(512, (i) => [`f${i}`, "v"])],
		["HEXPIRE", "h", "100", "FIELDS", "2", "f0", "f511"],
		["OBJECT", "ENCODING", "h"],
		["HSET", "h", "f512", "v"],
		["OBJECT", "ENCODING", "h"],
		["HTTL", "h", "FIELDS", "3", "f0", "f511", "f512"],
		["HLEN", "h"],
		["HSET", "long", "a", "1", "b", "2"],
		["HEXPIRE", "long", "100", "FIELDS", "1", "a"],
		["HSET", "long", "c", "x".repeat(65)],
		["OBJECT", "ENCODING", "long"],
		["HTTL", "long", "FIELDS", "3", "a", "b", "c"],
		anyOrder(["HGETALL", "long"]),
		["HEXPIRE", "long", "0", "FIELDS", "1", "a"],
		["HLEN", "long"],
		["HDEL", "long", "b", "c"],
		["EXISTS", "long"],
		["HINCRBY", "inc", "f".repeat(65), "1"],
		["HEXPIRE", "inc", "100", "FIELDS", "1", "f".repeat(65)],
		["OBJECT", "ENCODING", "inc"],
		["HTTL", "inc", "FIELDS", "1", "f".repeat(65)],
	);

	// ───────────────────────── Copies, renames, payloads ────────────────────────

	c(
		"COPY, RENAME and MOVE carry the TTLs",
		["HSET", "h", "a", "1", "b", "2", "c", "3"],
		["HPEXPIREAT", "h", far(), "FIELDS", "1", "b"],
		["COPY", "h", "h2"],
		["HPEXPIRETIME", "h2", "FIELDS", "3", "a", "b", "c"],
		["HGETALL", "h2"],
		["OBJECT", "ENCODING", "h2"],
		["RENAME", "h2", "h3"],
		["HPEXPIRETIME", "h3", "FIELDS", "3", "a", "b", "c"],
		["HGETALL", "h3"],
		["HSET", "big", ...many(513, (i) => [`f${i}`, "v"])],
		["HPEXPIREAT", "big", far(), "FIELDS", "1", "f7"],
		["COPY", "big", "big2"],
		["OBJECT", "ENCODING", "big2"],
		["HPEXPIRETIME", "big2", "FIELDS", "2", "f7", "f8"],
		["HLEN", "big2"],
	);
	c(
		"DUMP and RESTORE carry the TTLs",
		["HSET", "h", "a", "1", "b", "2", "c", "3"],
		["DUMP", "h"],
		["HPEXPIREAT", "h", far(), "FIELDS", "1", "b"],
		["HPEXPIREAT", "h", far(5), "FIELDS", "1", "c"],
		["DUMP", "h"],
		["RESTORE", "r", "0", "@PEER-DUMP"],
		["HGETALL", "r"],
		["HPEXPIRETIME", "r", "FIELDS", "3", "a", "b", "c"],
		["OBJECT", "ENCODING", "r"],
		["DUMP", "h"],
		["RESTORE", "h", "0", "@PEER-DUMP", "REPLACE"],
		["HPEXPIRETIME", "h", "FIELDS", "3", "a", "b", "c"],
		["HSET", "big", ...many(513, (i) => [`f${i}`, "v"])],
		["HPEXPIREAT", "big", far(), "FIELDS", "1", "f3"],
		["DUMP", "big"],
		["RESTORE", "big2", "0", "@PEER-DUMP"],
		["OBJECT", "ENCODING", "big2"],
		["HPEXPIRETIME", "big2", "FIELDS", "2", "f3", "f4"],
		["HLEN", "big2"],
		["HSET", "past", "a", "1", "b", "2"],
		["HPEXPIRE", "past", "100000", "FIELDS", "1", "a"],
		["DUMP", "past"],
	);

	// ─────────────────────── A field past its TTL, not yet reaped ───────────────
	//
	// With the active expiry cycle stopped, a field past its deadline stays
	// in the hash until something removes it: every read hides it, but it
	// still counts in HLEN, and the key still exists.

	c(
		"a field past its TTL is hidden until it is reaped",
		["DEBUG", "SET-ACTIVE-EXPIRE", "0"],
		["HSET", "h", "a", "1", "b", "2", "c", "3"],
		["HPEXPIRE", "h", "1", "FIELDS", "1", "a"],
		["@SLEEP", "30"],
		["HGET", "h", "a"],
		["HMGET", "h", "a", "b"],
		["HEXISTS", "h", "a"],
		["HSTRLEN", "h", "a"],
		["HLEN", "h"],
		["HGETALL", "h"],
		["HKEYS", "h"],
		["HVALS", "h"],
		["HSCAN", "h", "0"],
		["HSCAN", "h", "0", "MATCH", "a"],
		["HRANDFIELD", "h", "10"],
		["HTTL", "h", "FIELDS", "2", "a", "b"],
		["HPEXPIRETIME", "h", "FIELDS", "1", "a"],
		["HPERSIST", "h", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "FIELDS", "1", "a"],
		["HDEL", "h", "a"],
		["HLEN", "h"],
		["OBJECT", "ENCODING", "h"],
		["EXISTS", "h"],
		["TYPE", "h"],
		["SORT", "h", "BY", "nosort"],
		["HPEXPIRE", "h", "1", "FIELDS", "2", "b", "c"],
		["@SLEEP", "30"],
		["HLEN", "h"],
		["HGETALL", "h"],
		["HRANDFIELD", "h"],
		["HRANDFIELD", "h", "-3"],
		["EXISTS", "h"],
		["TYPE", "h"],
		["DBSIZE"],
		["KEYS", "*"],
		["SCAN", "0"],
	);
	c(
		"writing a field past its TTL",
		["DEBUG", "SET-ACTIVE-EXPIRE", "0"],
		["HSET", "h", "a", "1", "b", "2", "c", "3", "d", "4", "e", "5"],
		["HPEXPIRE", "h", "1", "FIELDS", "5", "a", "b", "c", "d", "e"],
		["@SLEEP", "30"],
		["HSET", "h", "b", "9"],
		["HSETNX", "h", "c", "9"],
		["HINCRBY", "h", "d", "1"],
		["HINCRBYFLOAT", "h", "e", "1.5"],
		["HLEN", "h"],
		["HGETALL", "h"],
		["HTTL", "h", "FIELDS", "5", "a", "b", "c", "d", "e"],
		["HSET", "h", "a", "x", "f", "6"],
		["HGETALL", "h"],
		["HLEN", "h"],
	);
	c(
		"copies and payloads of a hash with fields past their TTL",
		["DEBUG", "SET-ACTIVE-EXPIRE", "0"],
		["HSET", "h", "a", "1", "b", "2"],
		["HPEXPIRE", "h", "1", "FIELDS", "1", "a"],
		["@SLEEP", "30"],
		["COPY", "h", "h2"],
		["HLEN", "h2"],
		["HGETALL", "h2"],
		["RENAME", "h2", "h3"],
		["HLEN", "h3"],
		["DUMP", "h"],
		["RESTORE", "r", "0", "@PEER-DUMP"],
		["HLEN", "r"],
		["HGETALL", "r"],
		["HPEXPIRE", "h", "1", "FIELDS", "1", "b"],
		["@SLEEP", "30"],
		["COPY", "h", "h4"],
		["EXISTS", "h4"],
		["HLEN", "h4"],
	);
	c(
		"the expiry cycle reaps them",
		["CONFIG", "SET", "notify-keyspace-events", "KEA"],
		["HSET", "h", "a", "1", "b", "2"],
		["HSET", "gone", "a", "1"],
		["HPEXPIRE", "h", "1", "FIELDS", "1", "a"],
		["HPEXPIRE", "gone", "1", "FIELDS", "1", "a"],
		["@SLEEP", "2500"],
		["HLEN", "h"],
		["EXISTS", "gone"],
		["@EVENTS"],
		["INFO", "stats"],
	);

	// ───────────────────────────── Keyspace events ──────────────────────────────

	c(
		"events of the field-TTL commands",
		["CONFIG", "SET", "notify-keyspace-events", "KEA"],
		["HSET", "h", "a", "1", "b", "2", "c", "3"],
		["HEXPIRE", "h", "100", "FIELDS", "2", "a", "nope"],
		["HEXPIRE", "h", "100", "NX", "FIELDS", "1", "a"],
		["HPERSIST", "h", "FIELDS", "1", "a"],
		["HPERSIST", "h", "FIELDS", "1", "a"],
		["HTTL", "h", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "FIELDS", "1", "b"],
		["HEXPIRE", "h", "0", "FIELDS", "2", "a", "c"],
		["HEXPIRE", "h", "0", "FIELDS", "1", "b"],
		["EXISTS", "h"],
		["HSET", "h2", "a", "1", "b", "2"],
		["HEXPIRE", "h2", "0", "FIELDS", "1", "a"],
		["HEXPIRE", "h2", "100", "FIELDS", "1", "b"],
		["@EVENTS"],
		["INFO", "stats"],
	);
	c(
		"which class each field-expiry event belongs to",
		["DEBUG", "SET-ACTIVE-EXPIRE", "0"],
		["CONFIG", "SET", "notify-keyspace-events", "Eh"],
		["HSET", "h", "a", "1", "b", "2"],
		["HPEXPIRE", "h", "1", "FIELDS", "1", "a"],
		["@SLEEP", "30"],
		["HSET", "h", "a", "2"],
		["HEXPIRE", "h", "0", "FIELDS", "1", "b"],
		["@EVENTS"],
		["CONFIG", "SET", "notify-keyspace-events", "Ex"],
		["HSET", "x", "a", "1", "b", "2"],
		["HPEXPIRE", "x", "1", "FIELDS", "1", "a"],
		["@SLEEP", "30"],
		["HSET", "x", "a", "2"],
		["HEXPIRE", "x", "0", "FIELDS", "1", "b"],
		["HPEXPIRE", "x", "1", "FIELDS", "1", "a"],
		["DEBUG", "SET-ACTIVE-EXPIRE", "1"],
		["@SLEEP", "2500"],
		["@EVENTS"],
		["CONFIG", "SET", "notify-keyspace-events", "Eh"],
		["HSET", "y", "a", "1", "b", "2"],
		["HPEXPIRE", "y", "1", "FIELDS", "1", "a"],
		["@SLEEP", "2500"],
		["@EVENTS"],
		["HLEN", "y"],
	);

	// ─────────────────────── WATCH, MULTI and out of memory ─────────────────────

	c(
		"a field-TTL change breaks a WATCH",
		["HSET", "h", "a", "1"],
		["WATCH", "h"],
		["HTTL", "h", "FIELDS", "1", "a"],
		["MULTI"],
		["HGET", "h", "a"],
		["EXEC"],
		["WATCH", "h"],
		["HPERSIST", "h", "FIELDS", "1", "a"],
		["MULTI"],
		["HGET", "h", "a"],
		["EXEC"],
		["WATCH", "h"],
		["HEXPIRE", "h", "100", "FIELDS", "1", "a"],
		["MULTI"],
		["HGET", "h", "a"],
		["EXEC"],
		["WATCH", "h"],
		["HEXPIRE", "h", "100", "NX", "FIELDS", "1", "a"],
		["MULTI"],
		["HGET", "h", "a"],
		["EXEC"],
		["MULTI"],
		["HEXPIRE", "h", "200", "FIELDS", "1", "a"],
		["HTTL", "h", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "100", "FIELDS", "0", "a"],
		["EXEC"],
		["MULTI"],
		["HTTL", "h", "FIELDS", "1"],
		["EXEC"],
	);
	c(
		"the expiry cycle breaks a WATCH",
		["HSET", "h", "a", "1", "b", "2"],
		["HPEXPIRE", "h", "200", "FIELDS", "1", "a"],
		["WATCH", "h"],
		["@SLEEP", "2500"],
		["MULTI"],
		["HLEN", "h"],
		["EXEC"],
	);
	c(
		"out of memory",
		["HSET", "h", "a", "1", "b", "2"],
		["CONFIG", "SET", "maxmemory-policy", "noeviction"],
		["CONFIG", "SET", "maxmemory", "1"],
		["HSET", "h", "c", "3"],
		["HEXPIRE", "h", "100", "FIELDS", "1", "a"],
		["HPEXPIREAT", "h", far(), "FIELDS", "1", "b"],
		["HPERSIST", "h", "FIELDS", "1", "a"],
		["HTTL", "h", "FIELDS", "1", "a"],
		["HEXPIRE", "h", "0", "FIELDS", "1", "a"],
		["CONFIG", "SET", "maxmemory", "0"],
		["HGETALL", "h"],
	);

	// ─────────────────────────────── Introspection ──────────────────────────────

	c(
		"COMMAND describes them",
		["COMMAND", "INFO", "hexpire", "hpexpire", "hexpireat", "hpexpireat"],
		["COMMAND", "INFO", "httl", "hpttl", "hexpiretime", "hpexpiretime", "hpersist"],
		["COMMAND", "DOCS", "hexpire"],
		["COMMAND", "DOCS", "httl", "hpersist"],
		["COMMAND", "GETKEYS", "HEXPIRE", "k", "10", "FIELDS", "1", "f"],
		["COMMAND", "GETKEYS", "HTTL", "k", "FIELDS", "1", "f"],
	);
}
