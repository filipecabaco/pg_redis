/**
 * The same commands to pg_redis and to a real Redis, replies compared byte for
 * byte, on both halves — they are different backends and can differ from Redis
 * in different places.
 *
 *   bun run parity.ts                     # report, exit 1 on a new difference
 *   bun run parity.ts --update-baseline   # record what differs today
 *
 * With `--valkey` it runs a second list instead, `parity-valkey.ts`: the
 * commands newer than Redis 7.2, against Valkey 9.2.1, with a baseline of
 * its own, `parity-valkey-baseline.json`. The reference is still named by
 * `REDIS_REF_*`.
 */

import { RawRedis } from "./resp";
import { valkeyCases } from "./parity-valkey";

const PG_HOST = process.env.PG_REDIS_HOST ?? "localhost";
const PG_PORT = Number(process.env.PG_REDIS_PORT ?? 6379);
const PG_PASSWORD = process.env.PG_REDIS_PASSWORD ?? "testpass";
const REDIS_HOST = process.env.REDIS_REF_HOST ?? "localhost";
const REDIS_PORT = Number(process.env.REDIS_REF_PORT ?? 6380);
const REDIS_PASSWORD = process.env.REDIS_REF_PASSWORD ?? "";

/** Diffing against Valkey, for the commands Redis 7.2 does not have. */
const VALKEY = process.argv.includes("--valkey");
const BASELINE = new URL(
	VALKEY ? "./parity-valkey-baseline.json" : "./parity-baseline.json",
	import.meta.url,
).pathname;
const updating = process.argv.includes("--update-baseline");

type Cmd = Array<string>;
type Case = { name: string; cmds: Cmd[] };

/**
 * Replies Redis leaves unordered: comparing them verbatim measures two
 * hash-table iteration orders, or two draws, not two behaviours.
 *
 * A hash's or set's elements are compared in order: pg_redis keeps the
 * encoding Redis would have given each one, and with it Redis's order — a
 * listpack's insertion order, an intset's sorted one. Only a collection
 * Redis keeps as a hash table has an order of its own, and the cases that
 * read one mark the command with `anyOrder`.
 */
const UNORDERED = new Set(["KEYS", "ZRANDMEMBER", "SRANDMEMBER", "SPOP"]);

/** Commands whose array reply compares in any order: see `UNORDERED`. */
const anyOrdered = new WeakSet<Cmd>();
const anyOrder = (cmd: Cmd): Cmd => {
	anyOrdered.add(cmd);
	return cmd;
};

/** Draws, clocks and builds: only the reply shape is comparable. `TIME` is
 * two clocks, and `DUMP` two valid spellings of one value — a hashtable's
 * iteration order alone makes byte identity impossible. */
const SHAPE_ONLY = new Set([
	"RANDOMKEY",
	"INFO",
	"DBSIZE",
	"COMMAND",
	"CONFIG",
	"CLIENT",
	"DEBUG",
	"MEMORY",
	"TIME",
	"DUMP",
]);

/**
 * The SCAN family's cursors name a position in each server's own structure,
 * so neither the cursor nor the split into pages can match. A reply that ends
 * the iteration in one call (cursor 0, as both servers give for a small
 * collection) is compared by the elements it returns, in any order and with
 * field-value or member-score pairs kept together; a page that does not end
 * it, by its shape alone.
 */
const SCAN_FAMILY = new Map([
	["SCAN", 1],
	["SSCAN", 1],
	["HSCAN", 2],
	["ZSCAN", 2],
]);

function scanForm(reply: Buffer, stride: number): string {
	const [node] = readNode(reply, 0);
	if (!Array.isArray(node) || node.length !== 2 || !Array.isArray(node[1])) {
		return shape(reply);
	}
	if (node[0] !== "$0") return "*2 page";
	const items = node[1].map(showNode);
	const groups: string[] = [];
	for (let i = 0; i < items.length; i += stride) {
		groups.push(items.slice(i, i + stride).join(" "));
	}
	return `*2 end [${groups.sort().join("|")}]`;
}

/** RESP type name for a reply, used when only the shape is comparable. */
function shape(reply: Buffer): string {
	const kind = String.fromCharCode(reply[0]);
	if (kind === "*") {
		const head = reply.indexOf("\r\n");
		return `*${reply.subarray(1, head).toString()}`;
	}
	if (kind === "$") {
		const head = reply.indexOf("\r\n");
		const len = Number(reply.subarray(1, head).toString());
		return len < 0 ? "$nil" : "$str";
	}
	return kind;
}

/** Split a multi-bulk reply into its elements, keeping the raw bytes. */
function elements(reply: Buffer): string[] {
	const head = reply.indexOf("\r\n");
	const count = Number(reply.subarray(1, head).toString());
	const out: string[] = [];
	let cur = head + 2;
	for (let i = 0; i < count; i++) {
		const h = reply.indexOf("\r\n", cur);
		const len = Number(reply.subarray(cur + 1, h).toString());
		if (len < 0) {
			out.push("nil");
			cur = h + 2;
		} else {
			out.push(reply.subarray(h + 2, h + 2 + len).toString("latin1"));
			cur = h + 2 + len + 2;
		}
	}
	return out;
}

/** A RESP2 reply as a tree: arrays nest, every other reply is its raw token. */
type Node = string | Node[];

function readNode(b: Buffer, at: number): [Node, number] {
	const h = b.indexOf("\r\n", at);
	const kind = String.fromCharCode(b[at]);
	const head = b.subarray(at + 1, h).toString("latin1");
	if (kind === "*") {
		const n = Number(head);
		if (n < 0) return ["*-1", h + 2];
		const out: Node[] = [];
		let cur = h + 2;
		for (let i = 0; i < n; i++) {
			const [x, next] = readNode(b, cur);
			out.push(x);
			cur = next;
		}
		return [out, cur];
	}
	if (kind === "$") {
		const n = Number(head);
		if (n < 0) return ["$-1", h + 2];
		return [`$${b.subarray(h + 2, h + 2 + n).toString("latin1")}`, h + 2 + n + 2];
	}
	return [kind + head, h + 2];
}

const showNode = (n: Node): string => (Array.isArray(n) ? `[${n.map(showNode).join(",")}]` : n);
const sortedNodes = (ns: Node[]) => [...ns].sort((a, b) => (showNode(a) < showNode(b) ? -1 : 1));

/**
 * `FUNCTION LIST` with its two orders taken out: Redis keeps libraries, and
 * each library's functions, in dicts whose hash it seeds at random on start
 * (`dictSetHashFunctionSeed`), so two Redis processes disagree on both.
 */
function functionList(reply: Buffer): string {
	const [libs] = readNode(reply, 0);
	if (!Array.isArray(libs)) return showNode(libs);
	return showNode(
		sortedNodes(
			libs.map((lib) =>
				Array.isArray(lib)
					? lib.map((v, i) => (i > 0 && lib[i - 1] === "$functions" && Array.isArray(v) ? sortedNodes(v) : v))
					: lib,
			),
		),
	);
}

/**
 * A clock reading, reduced to what is stable: Redis answers -2 for a key that
 * is gone, -1 for one with no expiry, and a positive number otherwise. Comparing
 * the number itself would compare two clocks; comparing only the shape would
 * hide a missing expiry, which is a real difference.
 */
const CLOCK = new Set(["TTL", "PTTL", "EXPIRETIME", "PEXPIRETIME"]);

/**
 * What the Valkey run compares where the 7.2 run's rules are too loose or too
 * strict, or null to fall through to them. Only for `--valkey`.
 *
 * - `COMMAND` and `DBSIZE` byte for byte: the run asks about nine commands,
 *   in a database it emptied.
 * - `HTTL` and `HPTTL`, and a reply marked `clocked`, field by field as a
 *   clock reading, as `TTL` is: gone, no TTL, or some TTL.
 * - `DUMP` by its type byte, and for a hash with field TTLs (type 22, Valkey's
 *   `RDB_TYPE_HASH_2`) whether the footer names an RDB version that has it.
 *   The rest of the payload is two valid spellings of one value; restoring
 *   one server's payload on the other (`@PEER-DUMP`) is what checks it.
 * - `INFO` by the one field the commands move, `expired_fields`.
 */
function normalizeValkey(cmd: Cmd, reply: Buffer): string | null {
	const name = cmd[0].toUpperCase();
	const raw = () => reply.toString("latin1").replace(/\r\n/g, "\\n");
	if (name === "COMMAND" || name === "DBSIZE") return raw();
	if ((name === "HTTL" || name === "HPTTL" || clockedCmds.has(cmd)) && reply[0] === 0x2a) {
		const [node] = readNode(reply, 0);
		if (!Array.isArray(node)) return showNode(node);
		return showNode(node.map((n) => (typeof n === "string" && n.startsWith(":") && Number(n.slice(1)) >= 0 ? ":set" : n)));
	}
	if (name === "DUMP" && reply[0] === 0x24) {
		const [node] = readNode(reply, 0);
		if (node === "$-1") return "$nil";
		const payload = reply.subarray(reply.indexOf("\r\n") + 2, reply.length - 2);
		const type = payload[0];
		const version = payload.readUInt16LE(payload.length - 10);
		return type === 22 ? `DUMP type ${type}, rdb ${version >= 80 ? ">= 80" : version}` : `DUMP type ${type}`;
	}
	if (name === "INFO" && reply[0] === 0x24) {
		const field = reply.toString("latin1").match(/\r\n(expired_fields:\d+)\r\n/);
		return field ? field[1] : "no expired_fields";
	}
	return null;
}

/** Commands whose reply is clock readings, compared by class. */
const clockedCmds = new WeakSet<Cmd>();
const clocked = (cmd: Cmd): Cmd => {
	clockedCmds.add(cmd);
	return cmd;
};

/** The comparable form of one reply, given the command that produced it. */
function normalize(cmd: Cmd, reply: Buffer): string {
	const name = cmd[0].toUpperCase();
	if (VALKEY) {
		const v = normalizeValkey(cmd, reply);
		if (v !== null) return v;
	}
	if (SHAPE_ONLY.has(name)) return shape(reply);
	const stride = SCAN_FAMILY.get(name);
	if (stride !== undefined && reply[0] === 0x2a) return scanForm(reply, stride);
	if (CLOCK.has(name) && reply[0] === 0x3a) {
		const n = Number(reply.subarray(1, reply.indexOf("\r\n")).toString());
		return n < 0 ? `:${n}` : ":positive";
	}
	// A count makes these an array, but the members are still a sample.
	if ((name === "SPOP" || name === "SRANDMEMBER") && cmd.length > 2) {
		return shape(reply);
	}
	if ((UNORDERED.has(name) || anyOrdered.has(cmd)) && reply[0] === 0x2a) {
		return `*[${elements(reply).sort().join("|")}]`;
	}
	if (name === "FUNCTION" && cmd[1]?.toUpperCase() === "LIST" && reply[0] === 0x2a) {
		return functionList(reply);
	}
	return reply.toString("latin1").replace(/\r\n/g, "\\n");
}

/**
 * How two replies differ, or null when they agree. Wording that differs is a
 * message to align; an error only one side raises is a behaviour.
 */
function classify(mine: string, theirs: string): string | null {
	if (mine === theirs) return null;
	const mineErr = mine.startsWith("-");
	const theirsErr = theirs.startsWith("-");
	if (mineErr && theirsErr) {
		const code = (s: string) => s.slice(1).split(" ")[0];
		return code(mine) === code(theirs) ? "error-text" : "error-code";
	}
	if (mineErr !== theirsErr) return "error-vs-value";
	return "value";
}

const cases: Case[] = [];
const c = (name: string, ...cmds: Cmd[]) => cases.push({ name, cmds });

// ─────────────────────────────── Strings ────────────────────────────────────

c("SET and GET", ["SET", "k", "v"], ["GET", "k"], ["GET", "missing"]);
c(
	"SET flags",
	["SET", "k", "v1"],
	["SET", "k", "v2", "NX"],
	["SET", "k", "v3", "XX"],
	["GET", "k"],
	["SET", "fresh", "v", "XX"],
	["SET", "fresh", "v", "NX"],
	["SET", "k", "v4", "GET"],
	["SET", "k", "v5", "EX", "100"],
	["SET", "k", "v6", "KEEPTTL"],
	["SET", "k", "v7", "EX", "0"],
	["SET", "k", "v8", "EX", "-1"],
	["SET", "k", "v9", "EX", "notanumber"],
);
c(
	"APPEND, STRLEN, GETSET, GETDEL",
	["APPEND", "s", "ab"],
	["APPEND", "s", "cd"],
	["GET", "s"],
	["STRLEN", "s"],
	["STRLEN", "missing"],
	["GETSET", "s", "new"],
	["GETSET", "fresh", "v"],
	["GETDEL", "s"],
	["GET", "s"],
	["GETDEL", "missing"],
);
c(
	"SETNX, MSET, MSETNX, MGET",
	["SETNX", "a", "1"],
	["SETNX", "a", "2"],
	["MSET", "b", "1", "c", "2"],
	["MSETNX", "c", "9", "d", "9"],
	["MSETNX", "e", "1", "f", "2"],
	["MGET", "a", "b", "c", "d", "e", "missing"],
);
c(
	"counters",
	["INCR", "n"],
	["INCRBY", "n", "5"],
	["DECR", "n"],
	["DECRBY", "n", "3"],
	["GET", "n"],
	["INCRBYFLOAT", "n", "1.5"],
	["INCRBYFLOAT", "n", "-0.5"],
	["SET", "word", "abc"],
	["INCR", "word"],
	["INCRBY", "word", "1"],
	["INCRBYFLOAT", "word", "1"],
	["SET", "big", "9223372036854775807"],
	["INCR", "big"],
	["SET", "float", "1.5"],
	["INCR", "float"],
	["INCRBYFLOAT", "float", "1.5"],
	["INCRBY", "n", "notanumber"],
);
c(
	"integer-shaped strings keep their text",
	["SET", "z", "007"],
	["GET", "z"],
	["INCR", "z"],
	["GET", "z"],
	["SET", "sp", " 1"],
	["INCR", "sp"],
);

// ──────────────────────────────── Expiry ────────────────────────────────────

c(
	"TTL and PERSIST",
	["SET", "k", "v"],
	["TTL", "k"],
	["TTL", "missing"],
	["PTTL", "missing"],
	["EXPIRE", "k", "100"],
	["PERSIST", "k"],
	["PERSIST", "k"],
	["TTL", "k"],
	["EXPIRE", "missing", "100"],
	["PERSIST", "missing"],
);
c(
	"EXPIRE with a past deadline deletes",
	["SET", "k", "v"],
	["EXPIRE", "k", "0"],
	["EXISTS", "k"],
	["SET", "k2", "v"],
	["EXPIRE", "k2", "-1"],
	["EXISTS", "k2"],
	["SET", "k3", "v"],
	["EXPIREAT", "k3", "1"],
	["EXISTS", "k3"],
	["SET", "k4", "v"],
	["PEXPIREAT", "k4", "1"],
	["EXISTS", "k4"],
);

// ───────────────────────────── Keyspace ─────────────────────────────────────

c(
	"DEL, EXISTS, TYPE, RENAME",
	["MSET", "a", "1", "b", "2"],
	["EXISTS", "a", "b", "missing"],
	["EXISTS", "a", "a"],
	["TYPE", "a"],
	["TYPE", "missing"],
	["DEL", "a", "missing"],
	["UNLINK", "b"],
	["RENAME", "missing", "other"],
	["SET", "r1", "v"],
	["RENAME", "r1", "r2"],
	["GET", "r2"],
	["EXISTS", "r1"],
);
c(
	"type errors",
	["LPUSH", "list", "a"],
	["GET", "list"],
	["INCR", "list"],
	["APPEND", "list", "x"],
	["STRLEN", "list"],
	["HGET", "list", "f"],
	["SADD", "list", "m"],
	["ZADD", "list", "1", "m"],
	["SET", "str", "v"],
	["LPUSH", "str", "a"],
	["LRANGE", "str", "0", "-1"],
	["SMEMBERS", "str"],
	["HGETALL", "str"],
	["ZRANGE", "str", "0", "-1"],
	["SCARD", "str"],
	["LLEN", "str"],
);
c(
	"arity",
	["GET"],
	["SET", "k"],
	["MSET", "k"],
	["EXPIRE", "k"],
	["LPUSH", "k"],
	["HSET", "k", "f"],
	["ZADD", "k", "1"],
	["SETRANGE", "k"],
);

// ───────────────────────────────── Hash ─────────────────────────────────────

c(
	"hash basics",
	["HSET", "h", "f1", "v1"],
	["HSET", "h", "f1", "v2"],
	["HSET", "h", "f2", "v2", "f3", "v3"],
	["HGET", "h", "f1"],
	["HGET", "h", "missing"],
	["HGET", "missing", "f"],
	["HLEN", "h"],
	["HLEN", "missing"],
	["HDEL", "h", "f1", "missing"],
	["HDEL", "missing", "f"],
	["HEXISTS", "h", "f2"],
	["HEXISTS", "h", "f1"],
	["HMGET", "h", "f2", "missing"],
	["HMGET", "missing", "f"],
	["HGETALL", "h"],
	["HGETALL", "missing"],
	["HKEYS", "missing"],
	["HVALS", "missing"],
);
c(
	"HSETNX and HINCRBY",
	["HSETNX", "h", "f", "1"],
	["HSETNX", "h", "f", "2"],
	["HGET", "h", "f"],
	["HINCRBY", "h", "n", "5"],
	["HINCRBY", "h", "n", "-2"],
	["HINCRBY", "h", "f", "1"],
	["HSET", "h", "float", "1.5"],
	["HINCRBY", "h", "float", "1"],
	["HINCRBYFLOAT", "h", "n", "0.5"],
	["HMSET", "h2", "a", "1", "b", "2"],
	["HGET", "h2", "b"],
);

// ───────────────────────────────── List ─────────────────────────────────────

c(
	"list push and pop",
	["RPUSH", "l", "a", "b", "c"],
	["LPUSH", "l", "z"],
	["LRANGE", "l", "0", "-1"],
	["LLEN", "l"],
	["LPOP", "l"],
	["RPOP", "l"],
	["LRANGE", "l", "0", "-1"],
	["LPOP", "missing"],
	["RPOP", "missing"],
	["LLEN", "missing"],
	["LRANGE", "missing", "0", "-1"],
	["LPUSHX", "missing", "v"],
	["RPUSHX", "missing", "v"],
	["LPUSHX", "l", "v"],
);
c(
	"list ranges and index",
	["RPUSH", "l", "a", "b", "c", "d", "e"],
	["LRANGE", "l", "1", "3"],
	["LRANGE", "l", "-3", "-1"],
	["LRANGE", "l", "-100", "100"],
	["LRANGE", "l", "3", "1"],
	["LRANGE", "l", "10", "20"],
	["LINDEX", "l", "0"],
	["LINDEX", "l", "-1"],
	["LINDEX", "l", "99"],
	["LINDEX", "missing", "0"],
	["LSET", "l", "0", "A"],
	["LSET", "l", "99", "x"],
	["LSET", "missing", "0", "x"],
	["LRANGE", "l", "0", "-1"],
);
c(
	"LREM, LINSERT, LTRIM, LPOS",
	["RPUSH", "l", "a", "b", "a", "c", "a"],
	["LREM", "l", "2", "a"],
	["LRANGE", "l", "0", "-1"],
	["LREM", "l", "-1", "a"],
	["LREM", "l", "0", "missing"],
	["LINSERT", "l", "BEFORE", "b", "x"],
	["LINSERT", "l", "AFTER", "b", "y"],
	["LINSERT", "l", "BEFORE", "nope", "z"],
	["LINSERT", "missing", "BEFORE", "a", "z"],
	["LRANGE", "l", "0", "-1"],
	["LPOS", "l", "b"],
	["LPOS", "l", "nope"],
	["LTRIM", "l", "0", "1"],
	["LRANGE", "l", "0", "-1"],
	["LTRIM", "l", "5", "10"],
	["EXISTS", "l"],
);
c(
	"LMOVE and RPOPLPUSH",
	["RPUSH", "src", "a", "b", "c"],
	["LMOVE", "src", "dst", "LEFT", "RIGHT"],
	["LMOVE", "src", "dst", "RIGHT", "LEFT"],
	["LRANGE", "src", "0", "-1"],
	["LRANGE", "dst", "0", "-1"],
	["RPOPLPUSH", "src", "dst"],
	["LRANGE", "dst", "0", "-1"],
	["LMOVE", "missing", "dst", "LEFT", "RIGHT"],
	["RPOPLPUSH", "missing", "dst"],
);
c(
	"pop with count",
	["RPUSH", "l", "a", "b", "c"],
	["LPOP", "l", "2"],
	["LPOP", "l", "5"],
	["LPOP", "l", "1"],
	["RPUSH", "l2", "a", "b", "c"],
	["RPOP", "l2", "2"],
	["LPOP", "missing", "2"],
);

// ────────────────────────────────── Set ─────────────────────────────────────

c(
	"set basics",
	["SADD", "s", "a", "b", "c"],
	["SADD", "s", "a"],
	["SCARD", "s"],
	["SCARD", "missing"],
	["SISMEMBER", "s", "a"],
	["SISMEMBER", "s", "nope"],
	["SISMEMBER", "missing", "a"],
	["SMISMEMBER", "s", "a", "nope"],
	["SREM", "s", "a", "nope"],
	["SREM", "missing", "a"],
	["SMEMBERS", "s"],
	["SMEMBERS", "missing"],
);
c(
	"set algebra",
	["SADD", "s1", "a", "b", "c"],
	["SADD", "s2", "b", "c", "d"],
	["SUNION", "s1", "s2"],
	["SINTER", "s1", "s2"],
	["SDIFF", "s1", "s2"],
	["SDIFF", "s2", "s1"],
	["SUNION", "s1", "missing"],
	["SINTER", "s1", "missing"],
	["SDIFF", "missing", "s1"],
	["SUNIONSTORE", "d1", "s1", "s2"],
	["SCARD", "d1"],
	["SINTERSTORE", "d2", "s1", "s2"],
	["SCARD", "d2"],
	["SDIFFSTORE", "d3", "s1", "s2"],
	["SCARD", "d3"],
	["SINTERSTORE", "d4", "s1", "missing"],
	["EXISTS", "d4"],
);
c(
	"SMOVE",
	["SADD", "s1", "a", "b"],
	["SADD", "s2", "c"],
	["SMOVE", "s1", "s2", "a"],
	["SMOVE", "s1", "s2", "nope"],
	["SMOVE", "missing", "s2", "a"],
	["SCARD", "s1"],
	["SCARD", "s2"],
	["SMEMBERS", "s2"],
	["SMOVE", "s2", "s2", "c"],
	["SMEMBERS", "s2"],
);

// ─────────────────────────── Order and encodings ────────────────────────────
//
// A small hash or set is a listpack (or an intset, for integers) until it
// outgrows Redis's thresholds, and a hash table after, for good. Both the
// order of the elements and OBJECT ENCODING show which.

const many = (n: number, f: (i: number) => string[]) =>
	Array.from({ length: n }, (_, i) => f(i)).flat();

c(
	"hash order across deletes and updates",
	["HSET", "h", "c", "1", "a", "2", "b", "3"],
	["HDEL", "h", "a"],
	["HSET", "h", "d", "4"],
	["HSET", "h", "c", "9"],
	["HGETALL", "h"],
	["HKEYS", "h"],
	["HVALS", "h"],
	["OBJECT", "ENCODING", "h"],
	["HSCAN", "h", "0", "COUNT", "1"],
	["HRANDFIELD", "h", "10", "WITHVALUES"],
	["HSET", "n", "x", "1", "y", "2", "x", "3"],
	["HGETALL", "n"],
);
c(
	"a hash converted to a hashtable stays one",
	["HSET", "h129", ...many(129, (i) => [`f${i}`, "v"])],
	["OBJECT", "ENCODING", "h129"],
	["HSET", "big", ...many(513, (i) => [`f${i}`, "v"])],
	["OBJECT", "ENCODING", "big"],
	["HDEL", "big", ...many(510, (i) => [`f${i}`])],
	["OBJECT", "ENCODING", "big"],
	anyOrder(["HGETALL", "big"]),
	["HSET", "long", "a", "1", "b", "x".repeat(65)],
	["HDEL", "long", "b"],
	["OBJECT", "ENCODING", "long"],
	["HINCRBY", "inc", "f".repeat(65), "1"],
	["OBJECT", "ENCODING", "inc"],
	["COPY", "big", "big2"],
	["OBJECT", "ENCODING", "big2"],
	["RENAME", "big2", "big3"],
	["OBJECT", "ENCODING", "big3"],
);
c(
	"set order through intset and listpack",
	["SADD", "s", "5", "-3", "100", "2"],
	["SMEMBERS", "s"],
	["OBJECT", "ENCODING", "s"],
	["SADD", "s", "x"],
	["SADD", "s", "1"],
	["SMEMBERS", "s"],
	["OBJECT", "ENCODING", "s"],
	["SREM", "s", "x"],
	["SMEMBERS", "s"],
	["OBJECT", "ENCODING", "s"],
	["SSCAN", "s", "0", "COUNT", "1"],
	["SADD", "l", "c", "a", "b", "d"],
	["SREM", "l", "a"],
	["SADD", "l", "e"],
	["SMEMBERS", "l"],
	["OBJECT", "ENCODING", "l"],
	["SADD", "q", "a", "3", "1"],
	["SREM", "q", "a"],
	["SMEMBERS", "q"],
	["SUNION", "q"],
	["SDIFF", "q", "missing"],
	["SADD", "odd", "007", "-0", "+1"],
	["OBJECT", "ENCODING", "odd"],
	["SADD", "edge", "9223372036854775807", "-9223372036854775808"],
	["SMEMBERS", "edge"],
	["SADD", "sm1", "a", "5"],
	["SADD", "sm2", "9", "1"],
	["SMOVE", "sm1", "sm2", "a"],
	["SMEMBERS", "sm2"],
	["OBJECT", "ENCODING", "sm2"],
	["SORT", "sm2", "BY", "nosort"],
);
c(
	"set operations build their results as Redis does",
	["SADD", "A", "c", "a", "b", "3", "1"],
	["SADD", "B", "b", "c", "z"],
	["SADD", "I", "9", "3", "1"],
	["SADD", "J", "1", "3", "7"],
	["SINTER", "A", "B"],
	["SINTER", "B", "A"],
	["SUNION", "A", "B"],
	["SUNION", "B", "A"],
	["SDIFF", "A", "B"],
	["SINTER", "I", "J"],
	["SUNION", "I", "J"],
	["SUNION", "I", "A"],
	["SDIFF", "A", "I"],
	["SINTERSTORE", "D1", "A", "B"],
	["OBJECT", "ENCODING", "D1"],
	["SMEMBERS", "D1"],
	["SUNIONSTORE", "D2", "I", "J"],
	["OBJECT", "ENCODING", "D2"],
	["SMEMBERS", "D2"],
	["SUNIONSTORE", "D3", "A", "B"],
	["OBJECT", "ENCODING", "D3"],
	["SMEMBERS", "D3"],
	["SDIFFSTORE", "D4", "A", "B"],
	["OBJECT", "ENCODING", "D4"],
	["SMEMBERS", "D4"],
	["SADD", "li", "a", "30", "10", "20"],
	["SREM", "li", "a"],
	["SINTERSTORE", "lo", "li", "li"],
	["OBJECT", "ENCODING", "lo"],
	["SMEMBERS", "lo"],
);
c(
	"SORT makes a sorted set a skiplist, and it stays one",
	["ZADD", "zs", "3", "c", "1", "a", "2", "b"],
	["OBJECT", "ENCODING", "zs"],
	["SORT", "zs", "ALPHA"],
	["OBJECT", "ENCODING", "zs"],
	["ZRANGE", "zs", "0", "-1", "WITHSCORES"],
	["ZADD", "zr", "1", "x"],
	["SORT_RO", "zr", "BY", "nosort"],
	["OBJECT", "ENCODING", "zr"],
	["ZREM", "zr", "x"],
	["ZADD", "zr", "1", "y"],
	["OBJECT", "ENCODING", "zr"],
);
c(
	"a set converted to a hashtable stays one",
	["SADD", "big", ...many(200, (i) => [`m${i}`])],
	["OBJECT", "ENCODING", "big"],
	["SREM", "big", ...many(197, (i) => [`m${i}`])],
	["OBJECT", "ENCODING", "big"],
	anyOrder(["SMEMBERS", "big"]),
	["SADD", "ints", ...many(512, (i) => [String(i + 1)])],
	["OBJECT", "ENCODING", "ints"],
	["SADD", "ints", "513"],
	["OBJECT", "ENCODING", "ints"],
	["SADD", "dup", ...many(200, () => ["a"])],
	["OBJECT", "ENCODING", "dup"],
	["SADD", "long", "a", "x".repeat(65)],
	["SREM", "long", "x".repeat(65)],
	["OBJECT", "ENCODING", "long"],
);
c(
	"sorted set and list encodings",
	["ZADD", "z", ...many(129, (i) => [String(i), `m${i}`])],
	["OBJECT", "ENCODING", "z"],
	["ZREMRANGEBYRANK", "z", "0", "100"],
	["OBJECT", "ENCODING", "z"],
	["ZADD", "zl", "1", "a", "2", "x".repeat(65)],
	["ZREM", "zl", "x".repeat(65)],
	["OBJECT", "ENCODING", "zl"],
	["ZADD", "up", ...many(100, (i) => [String(i), `m${i}`])],
	["ZADD", "up", ...many(50, (i) => [String(i + 1000), `m${i}`])],
	["OBJECT", "ENCODING", "up"],
	["ZADD", "small", "2", "b", "1", "a", "3", "c"],
	["ZSCAN", "small", "0", "COUNT", "1"],
	["ZRANDMEMBER", "small", "5", "WITHSCORES"],
	["RPUSH", "list", ...many(200, (i) => [`a${i}`])],
	["OBJECT", "ENCODING", "list"],
	["RPUSH", "list2", ...many(90, () => ["x".repeat(100)])],
	["OBJECT", "ENCODING", "list2"],
);

// ─────────────────────────────── Sorted set ─────────────────────────────────

c(
	"zset basics",
	["ZADD", "z", "1", "a", "2", "b", "3", "c"],
	["ZADD", "z", "9", "a"],
	["ZCARD", "z"],
	["ZCARD", "missing"],
	["ZSCORE", "z", "b"],
	["ZSCORE", "z", "nope"],
	["ZSCORE", "missing", "b"],
	["ZMSCORE", "z", "b", "nope"],
	["ZRANGE", "z", "0", "-1"],
	["ZRANGE", "z", "0", "-1", "WITHSCORES"],
	["ZRANGE", "missing", "0", "-1"],
	["ZREVRANGE", "z", "0", "-1"],
	["ZRANK", "z", "b"],
	["ZRANK", "z", "nope"],
	["ZREVRANK", "z", "b"],
	["ZREM", "z", "b", "nope"],
	["ZREM", "missing", "b"],
);
c(
	"ZADD flags",
	["ZADD", "z", "1", "a"],
	["ZADD", "z", "NX", "5", "a"],
	["ZSCORE", "z", "a"],
	["ZADD", "z", "XX", "5", "a"],
	["ZADD", "z", "XX", "1", "fresh"],
	["ZADD", "z", "GT", "1", "a"],
	["ZADD", "z", "GT", "9", "a"],
	["ZADD", "z", "LT", "10", "a"],
	["ZADD", "z", "CH", "1", "a", "2", "new"],
	["ZADD", "z", "INCR", "5", "a"],
	["ZADD", "z", "NX", "INCR", "5", "a"],
	["ZADD", "z", "XX", "INCR", "5", "absent"],
	["ZADD", "z", "NX", "XX", "1", "a"],
	["ZADD", "z", "GT", "LT", "1", "a"],
	["ZADD", "z", "notanumber", "a"],
);
c(
	"zset scores at the edges",
	["ZADD", "z", "inf", "a", "-inf", "b", "1.5", "c"],
	["ZSCORE", "z", "a"],
	["ZSCORE", "z", "b"],
	["ZSCORE", "z", "c"],
	["ZINCRBY", "z", "1", "c"],
	["ZINCRBY", "z", "-inf", "a"],
	["ZINCRBY", "z", "1", "fresh"],
	["ZRANGE", "z", "0", "-1", "WITHSCORES"],
	["ZADD", "z", "1e400", "huge"],
);
c(
	"ZRANGEBYSCORE and ZCOUNT",
	["ZADD", "z", "1", "a", "2", "b", "3", "c"],
	["ZRANGEBYSCORE", "z", "1", "2"],
	["ZRANGEBYSCORE", "z", "(1", "2"],
	["ZRANGEBYSCORE", "z", "-inf", "+inf"],
	["ZRANGEBYSCORE", "z", "+inf", "-inf"],
	["ZRANGEBYSCORE", "z", "1", "3", "LIMIT", "1", "1"],
	["ZRANGEBYSCORE", "z", "1", "3", "WITHSCORES"],
	["ZRANGEBYSCORE", "z", "bad", "3"],
	["ZCOUNT", "z", "1", "2"],
	["ZCOUNT", "z", "(1", "+inf"],
	["ZCOUNT", "missing", "1", "2"],
	["ZREVRANGEBYSCORE", "z", "3", "1"],
);
c(
	"ZRANGEBYLEX",
	["ZADD", "z", "0", "a", "0", "b", "0", "c"],
	["ZRANGEBYLEX", "z", "-", "+"],
	["ZRANGEBYLEX", "z", "[a", "[b"],
	["ZRANGEBYLEX", "z", "(a", "+"],
	["ZRANGEBYLEX", "z", "+", "-"],
	["ZRANGEBYLEX", "z", "a", "b"],
	["ZLEXCOUNT", "z", "-", "+"],
	["ZREVRANGEBYLEX", "z", "+", "-"],
);
c(
	"ZPOPMIN and ZPOPMAX",
	["ZADD", "z", "1", "a", "2", "b", "3", "c"],
	["ZPOPMIN", "z"],
	["ZPOPMAX", "z"],
	["ZPOPMIN", "z", "5"],
	["ZPOPMIN", "z"],
	["ZPOPMIN", "missing"],
	["ZPOPMAX", "missing"],
	["ZADD", "tie", "1", "b", "1", "a"],
	["ZPOPMIN", "tie"],
	["ZPOPMAX", "tie"],
);
c(
	"zset range removal",
	["ZADD", "z", "1", "a", "2", "b", "3", "c", "4", "d"],
	["ZREMRANGEBYRANK", "z", "0", "0"],
	["ZRANGE", "z", "0", "-1"],
	["ZREMRANGEBYSCORE", "z", "3", "3"],
	["ZRANGE", "z", "0", "-1"],
	["ZREMRANGEBYRANK", "missing", "0", "0"],
	["ZADD", "lex", "0", "a", "0", "b"],
	["ZREMRANGEBYLEX", "lex", "[a", "[a"],
	["ZRANGE", "lex", "0", "-1"],
);
c(
	"zset store commands",
	["ZADD", "z1", "1", "a", "2", "b"],
	["ZADD", "z2", "3", "b", "4", "c"],
	["ZUNIONSTORE", "u", "2", "z1", "z2"],
	["ZRANGE", "u", "0", "-1", "WITHSCORES"],
	["ZINTERSTORE", "i", "2", "z1", "z2"],
	["ZRANGE", "i", "0", "-1", "WITHSCORES"],
	["ZDIFFSTORE", "d", "2", "z1", "z2"],
	["ZRANGE", "d", "0", "-1", "WITHSCORES"],
	["ZUNIONSTORE", "w", "2", "z1", "z2", "WEIGHTS", "2", "3"],
	["ZRANGE", "w", "0", "-1", "WITHSCORES"],
	["ZUNIONSTORE", "m", "2", "z1", "z2", "AGGREGATE", "MIN"],
	["ZRANGE", "m", "0", "-1", "WITHSCORES"],
	["ZUNION", "2", "z1", "z2"],
	["ZINTER", "2", "z1", "z2"],
	["ZDIFF", "2", "z1", "z2"],
);

// ─────────────────────────── Server and connection ──────────────────────────

c("PING and ECHO", ["PING"], ["PING", "hello"], ["ECHO", "hi"], ["ECHO"]);
c("unknown command", ["NOSUCHCOMMAND"], ["NOSUCHCOMMAND", "arg"]);

// ───────────────────── Corner cases the community trips on ──────────────────

c(
	"an empty collection does not exist",
	["SADD", "s", "m"],
	["SREM", "s", "m"],
	["EXISTS", "s"],
	["TYPE", "s"],
	["RPUSH", "l", "v"],
	["LPOP", "l"],
	["EXISTS", "l"],
	["HSET", "h", "f", "v"],
	["HDEL", "h", "f"],
	["EXISTS", "h"],
	["ZADD", "z", "1", "m"],
	["ZREM", "z", "m"],
	["EXISTS", "z"],
	["RPUSH", "l2", "a", "b"],
	["LTRIM", "l2", "5", "10"],
	["EXISTS", "l2"],
	["ZADD", "z2", "1", "a"],
	["ZREMRANGEBYRANK", "z2", "0", "-1"],
	["EXISTS", "z2"],
);
c(
	"a store command with an empty result deletes its destination",
	["SADD", "dst", "leftover"],
	["SADD", "s1", "a"],
	["SADD", "s2", "b"],
	["SINTERSTORE", "dst", "s1", "s2"],
	["EXISTS", "dst"],
	["ZADD", "zdst", "1", "leftover"],
	["ZADD", "z1", "1", "a"],
	["ZADD", "z2", "1", "b"],
	["ZINTERSTORE", "zdst", "2", "z1", "z2"],
	["EXISTS", "zdst"],
);
c(
	"duplicate arguments in one command",
	["SADD", "s", "a", "a", "b"],
	["SCARD", "s"],
	["ZADD", "z", "1", "a", "2", "a"],
	["ZSCORE", "z", "a"],
	["HSET", "h", "f", "v1", "f", "v2"],
	["HGET", "h", "f"],
	["MSET", "k", "v1", "k", "v2"],
	["GET", "k"],
	["DEL", "k", "k"],
	["SREM", "s", "a", "a"],
	["SCARD", "s"],
);
c(
	"source and destination are the same key",
	["SET", "k", "v"],
	["RENAME", "k", "k"],
	["GET", "k"],
	["SADD", "s", "m"],
	["SMOVE", "s", "s", "m"],
	["SCARD", "s"],
	["RPUSH", "l", "a", "b", "c"],
	["LMOVE", "l", "l", "LEFT", "RIGHT"],
	["LRANGE", "l", "0", "-1"],
	["LMOVE", "l", "l", "RIGHT", "LEFT"],
	["LRANGE", "l", "0", "-1"],
	["ZADD", "z", "1", "a"],
	["ZUNIONSTORE", "z", "1", "z"],
	["ZRANGE", "z", "0", "-1", "WITHSCORES"],
);
c(
	"how a score is printed back",
	["ZADD", "z", "1.0", "a"],
	["ZSCORE", "z", "a"],
	["ZADD", "z", "3.0e3", "b"],
	["ZSCORE", "z", "b"],
	["ZADD", "z", "-0", "c"],
	["ZSCORE", "z", "c"],
	["ZADD", "z", "0.1", "d"],
	["ZINCRBY", "z", "0.2", "d"],
	["ZADD", "z", "3.0000000000000002", "e"],
	["ZSCORE", "z", "e"],
	["ZADD", "z", "17179869184", "f"],
	["ZSCORE", "z", "f"],
	["ZADD", "z", "nan", "bad"],
);
c(
	"how a float counter is printed back",
	["SET", "n", "10.5"],
	["INCRBYFLOAT", "n", "0.1"],
	["SET", "n2", "3"],
	["INCRBYFLOAT", "n2", "1.000000000000000005"],
	["SET", "n3", "5.0e3"],
	["INCRBYFLOAT", "n3", "200"],
	["SET", "n4", "1"],
	["INCRBYFLOAT", "n4", "-1"],
	["INCRBYFLOAT", "n4", "inf"],
	["INCRBYFLOAT", "n4", "nan"],
);
c(
	"what counts as an integer",
	["SET", "a", ""],
	["INCR", "a"],
	["SET", "b", " 1"],
	["INCR", "b"],
	["SET", "c", "1 "],
	["INCR", "c"],
	["SET", "d", "+1"],
	["INCR", "d"],
	["SET", "e", "1e2"],
	["INCR", "e"],
	["SET", "f", "0x10"],
	["INCR", "f"],
	["SET", "n", "-0"],
	["INCR", "n"],
	["SET", "big", "99999999999999999999999999"],
	["INCR", "big"],
);
c(
	"the expiry an operation keeps or clears",
	["SET", "k", "v", "EX", "100"],
	["APPEND", "k", "x"],
	["TTL", "k"],
	["SET", "n", "1", "EX", "100"],
	["INCR", "n"],
	["TTL", "n"],
	["SET", "g", "v", "EX", "100"],
	["GETSET", "g", "v2"],
	["TTL", "g"],
	["SET", "o", "v", "EX", "100"],
	["SET", "o", "v2"],
	["TTL", "o"],
	["RPUSH", "l", "a"],
	["EXPIRE", "l", "100"],
	["RPUSH", "l", "b"],
	["TTL", "l"],
	["SET", "r", "v", "EX", "100"],
	["RENAME", "r", "r2"],
	["TTL", "r2"],
);
c(
	"expiry arguments that make no sense",
	["SETEX", "k", "0", "v"],
	["SETEX", "k", "-1", "v"],
	["PSETEX", "k", "0", "v"],
	["EXISTS", "k"],
	["SET", "k", "v"],
	["EXPIRE", "k", "9999999999999999"],
	["PEXPIRE", "k", "99999999999999999999"],
	["EXPIRE", "k", "notanumber"],
	["SET", "past", "v", "EXAT", "1"],
	["EXISTS", "past"],
	["TTL", "k"],
);
c(
	"LPOS options",
	["RPUSH", "l", "a", "b", "c", "b", "a"],
	["LPOS", "l", "b"],
	["LPOS", "l", "b", "RANK", "2"],
	["LPOS", "l", "b", "RANK", "-1"],
	["LPOS", "l", "b", "RANK", "0"],
	["LPOS", "l", "b", "COUNT", "0"],
	["LPOS", "l", "b", "COUNT", "1"],
	["LPOS", "l", "nope", "COUNT", "0"],
	["LPOS", "missing", "b"],
);
c(
	"counts that are zero or negative",
	["SADD", "s", "a", "b", "c"],
	["SPOP", "s", "0"],
	["SPOP", "s", "-1"],
	["SRANDMEMBER", "s", "0"],
	["SCARD", "s"],
	["RPUSH", "l", "a", "b"],
	["LPOP", "l", "0"],
	["LPOP", "l", "-1"],
	["ZADD", "z", "1", "a"],
	["ZPOPMIN", "z", "0"],
	["ZPOPMIN", "z", "-1"],
	["ZRANDMEMBER", "z", "0"],
);
c(
	"commands and keywords are case-insensitive",
	["set", "k", "v"],
	["GeT", "k"],
	["set", "k2", "v", "ex", "100"],
	["ttl", "k2"],
	["set", "k2", "v2", "Nx"],
	["zadd", "z", "ch", "1", "m"],
	["zrange", "z", "0", "-1", "withscores"],
);
c(
	"KEYS patterns",
	["MSET", "ka", "1", "kb", "2", "kc", "3", "kz", "4"],
	["KEYS", "k?"],
	["KEYS", "k[a-c]"],
	["KEYS", "k[^a]"],
	["KEYS", "ka*"],
	["KEYS", "*"],
	["KEYS", "nomatch*"],
);
c(
	"ranges past the ends",
	["RPUSH", "l", "a", "b", "c"],
	["LRANGE", "l", "-100", "-1"],
	["LRANGE", "l", "0", "100"],
	["LRANGE", "l", "-1", "-100"],
	["LINDEX", "l", "-100"],
	["ZADD", "z", "1", "a", "2", "b"],
	["ZRANGE", "z", "-100", "100"],
	["ZRANGE", "z", "5", "10"],
	["ZREMRANGEBYRANK", "z", "-100", "-100"],
	["ZRANGE", "z", "0", "-1"],
);
c(
	"lexical ranges",
	["ZADD", "z", "0", "a", "0", "b", "0", "c"],
	["ZRANGEBYLEX", "z", "[", "+"],
	["ZRANGEBYLEX", "z", "(", "+"],
	["ZRANGEBYLEX", "z", "-", "-"],
	["ZRANGEBYLEX", "z", "+", "+"],
	["ZRANGEBYLEX", "z", "[c", "[a"],
	["ZRANGEBYLEX", "z", "-", "+", "LIMIT", "1", "1"],
	["ZLEXCOUNT", "z", "[a", "(c"],
);
c(
	"ZADD flag combinations",
	["ZADD", "z", "GT", "NX", "1", "a"],
	["ZADD", "z", "LT", "NX", "1", "a"],
	["ZADD", "z", "CH", "INCR", "1", "a"],
	["ZADD", "z", "INCR", "1", "a", "2", "b"],
	["ZADD", "z", "1", "a", "notanumber", "b"],
	["ZSCORE", "z", "a"],
	["ZSCORE", "z", "b"],
);
c(
	"an empty key name is a key",
	["SET", "", "v"],
	["GET", ""],
	["EXISTS", ""],
	["STRLEN", ""],
	["SET", "empty", ""],
	["GET", "empty"],
	["STRLEN", "empty"],
	["APPEND", "empty", ""],
	["EXISTS", "empty"],
	["DEL", ""],
);
c(
	"transactions",
	["MULTI"],
	["SET", "k", "v"],
	["INCR", "k"],
	["GET", "k"],
	["EXEC"],
	["GET", "k"],
	["MULTI"],
	["NOSUCHCOMMAND"],
	["EXEC"],
	["EXEC"],
	["DISCARD"],
	["MULTI"],
	["MULTI"],
	["DISCARD"],
);
c("SELECT out of range", ["SELECT", "99"], ["SELECT", "-1"], ["SELECT", "abc"]);

// ─────────────────── Patterns people actually deploy ────────────────────────

c(
	"rate limiter: INCR then EXPIRE on the first hit",
	["INCR", "rate:user1"],
	["EXPIRE", "rate:user1", "60"],
	["INCR", "rate:user1"],
	["TTL", "rate:user1"],
	["GET", "rate:user1"],
	["INCRBY", "rate:user1", "10"],
	["GET", "rate:user1"],
);
c(
	"session store: SET with a TTL, read, refresh",
	["SET", "sess:abc", "user=1", "EX", "3600"],
	["GET", "sess:abc"],
	["EXPIRE", "sess:abc", "7200"],
	["PERSIST", "sess:abc"],
	["TTL", "sess:abc"],
	["SET", "sess:abc", "user=2", "KEEPTTL"],
	["GET", "sess:abc"],
	["DEL", "sess:abc"],
	["GET", "sess:abc"],
);
c(
	"distributed lock: SET NX PX, then release",
	["SET", "lock:job", "token1", "NX", "PX", "30000"],
	["SET", "lock:job", "token2", "NX", "PX", "30000"],
	["GET", "lock:job"],
	["DEL", "lock:job"],
	["SET", "lock:job", "token2", "NX", "PX", "30000"],
	["GET", "lock:job"],
	["SET", "lock:job", "token3", "XX", "PX", "60000"],
	["GET", "lock:job"],
);
c(
	"leaderboard",
	["ZADD", "board", "10", "alice", "30", "bob", "20", "carol"],
	["ZINCRBY", "board", "5", "alice"],
	["ZREVRANGE", "board", "0", "2", "WITHSCORES"],
	["ZREVRANK", "board", "bob"],
	["ZRANK", "board", "bob"],
	["ZSCORE", "board", "alice"],
	["ZCOUNT", "board", "15", "+inf"],
	["ZRANGEBYSCORE", "board", "-inf", "+inf", "LIMIT", "0", "2"],
	["ZREVRANGEBYSCORE", "board", "+inf", "-inf", "LIMIT", "0", "1"],
	["ZCARD", "board"],
	["ZREM", "board", "carol"],
	["ZCARD", "board"],
);
c(
	"work queue: LPUSH producer, RPOP consumer",
	["LPUSH", "queue", "job1"],
	["LPUSH", "queue", "job2", "job3"],
	["LLEN", "queue"],
	["RPOP", "queue"],
	["RPOP", "queue", "2"],
	["RPOP", "queue"],
	["EXISTS", "queue"],
	["LPUSHX", "queue", "job4"],
	["EXISTS", "queue"],
);
c(
	"deduplication and membership",
	["SADD", "seen", "id1"],
	["SADD", "seen", "id1"],
	["SADD", "seen", "id2", "id3"],
	["SCARD", "seen"],
	["SISMEMBER", "seen", "id1"],
	["SMISMEMBER", "seen", "id1", "id9"],
	["SREM", "seen", "id1"],
	["SISMEMBER", "seen", "id1"],
);
c(
	"cache aside",
	["GET", "cache:1"],
	["SET", "cache:1", "value", "EX", "300"],
	["GET", "cache:1"],
	["TTL", "cache:1"],
	["SET", "cache:1", "value2", "XX", "EX", "600"],
	["GET", "cache:1"],
	["DEL", "cache:1"],
	["GET", "cache:1"],
	["SET", "cache:2", "v", "NX", "EX", "300"],
	["SET", "cache:2", "v2", "NX", "EX", "300"],
	["GET", "cache:2"],
);
c(
	"tag intersection with a stored result",
	["SADD", "tag:red", "a", "b", "c"],
	["SADD", "tag:big", "b", "c", "d"],
	["SINTERSTORE", "tag:result", "tag:red", "tag:big"],
	["SMEMBERS", "tag:result"],
	["EXPIRE", "tag:result", "60"],
	["TTL", "tag:result"],
	["SUNIONSTORE", "tag:result", "tag:red", "tag:big"],
	["SCARD", "tag:result"],
	["TTL", "tag:result"],
	["SDIFFSTORE", "tag:only", "tag:red", "tag:big"],
	["SMEMBERS", "tag:only"],
);
c(
	"a hash as an object",
	["HSET", "user:1", "name", "ada", "age", "36"],
	["HGET", "user:1", "name"],
	["HGETALL", "user:1"],
	["HINCRBY", "user:1", "age", "1"],
	["HGET", "user:1", "age"],
	["HLEN", "user:1"],
	["HDEL", "user:1", "age"],
	["HEXISTS", "user:1", "age"],
	["HKEYS", "user:1"],
	["HMGET", "user:1", "name", "age"],
	["HSETNX", "user:1", "name", "grace"],
	["HGET", "user:1", "name"],
);
c(
	"a sorted set as a time index",
	["ZADD", "events", "1000", "e1", "2000", "e2", "3000", "e3"],
	["ZRANGEBYSCORE", "events", "1500", "3000"],
	["ZRANGEBYSCORE", "events", "(1000", "+inf"],
	["ZREMRANGEBYSCORE", "events", "-inf", "1500"],
	["ZRANGE", "events", "0", "-1", "WITHSCORES"],
	["ZCOUNT", "events", "-inf", "+inf"],
);

// ─────────────────────────────── Tricky ─────────────────────────────────────

c(
	"counters at their limits",
	["SET", "hi", "9223372036854775807"],
	["INCR", "hi"],
	["GET", "hi"],
	["SET", "lo", "-9223372036854775808"],
	["DECR", "lo"],
	["GET", "lo"],
	["SET", "n", "10"],
	["INCRBY", "n", "9223372036854775807"],
	["DECRBY", "n", "-9223372036854775808"],
	["GET", "n"],
);
c(
	"overwriting across types",
	["SADD", "k", "m"],
	["DEL", "k"],
	["SET", "k", "v"],
	["GET", "k"],
	["SADD", "s1", "a"],
	["SADD", "s2", "b"],
	["SET", "dst", "iamastring"],
	["SINTERSTORE", "dst", "s1", "s1"],
	["TYPE", "dst"],
	["SMEMBERS", "dst"],
);
c(
	"RENAME onto an existing key",
	["SET", "src", "one", "EX", "100"],
	["SET", "dst", "two"],
	["RENAME", "src", "dst"],
	["GET", "dst"],
	["TTL", "dst"],
	["EXISTS", "src"],
	["RENAME", "src", "dst"],
);
c(
	"append and read back a long value",
	["SET", "k", "0123456789"],
	["APPEND", "k", "0123456789"],
	["STRLEN", "k"],
	["GET", "k"],
	["APPEND", "fresh", "start"],
	["GET", "fresh"],
	["STRLEN", "fresh"],
);
c(
	"a member that is itself a number",
	["ZADD", "z", "1", "10", "2", "9"],
	["ZRANGE", "z", "0", "-1"],
	["ZSCORE", "z", "10"],
	["SADD", "s", "10", "9"],
	["SMEMBERS", "s"],
	["HSET", "h", "1", "one"],
	["HGET", "h", "1"],
	["HKEYS", "h"],
);
c(
	"commands Redis has that pg_redis does not",
	["SETRANGE", "k", "0", "hello"],
	["GETRANGE", "k", "0", "-1"],
	["RENAMENX", "k", "k2"],
	["HRANDFIELD", "h"],
	["GETEX", "k"],
	["COPY", "k", "k3"],
	["SINTERCARD", "2", "s1", "s2"],
	["OBJECT", "ENCODING", "k"],
	["SETBIT", "b", "0", "1"],
	["BITCOUNT", "b"],
	["FLUSHDB"],
);
// The access clock: what OBJECT reports of a key under each kind of policy,
// and the errors for the field the policy does not keep. maxmemory 0 first,
// as the reference runs: Redis shares small integers then whatever the
// policy, and pg_redis otherwise reports the arena's limit.
c(
	"OBJECT IDLETIME, FREQ and REFCOUNT",
	["CONFIG", "SET", "maxmemory", "0"],
	["SET", "k", "v"],
	["OBJECT", "IDLETIME", "k"],
	["OBJECT", "FREQ", "k"],
	["OBJECT", "REFCOUNT", "k"],
	["SET", "n", "100"],
	["OBJECT", "REFCOUNT", "n"],
	["SET", "big", "100000"],
	["OBJECT", "REFCOUNT", "big"],
	["RPUSH", "l", "a"],
	["OBJECT", "REFCOUNT", "l"],
	["OBJECT", "IDLETIME", "missing"],
	["OBJECT", "FREQ", "missing"],
	["OBJECT", "REFCOUNT", "missing"],
	["OBJECT", "IDLETIME"],
	["OBJECT", "IDLETIME", "k", "extra"],
	["CONFIG", "SET", "maxmemory-policy", "allkeys-lfu"],
	// Every access counts at factor 0, so the counter is the same on both.
	["CONFIG", "SET", "lfu-log-factor", "0"],
	["OBJECT", "IDLETIME", "k"],
	["SET", "f", "v"],
	["OBJECT", "FREQ", "f"],
	["GET", "f"],
	["OBJECT", "FREQ", "f"],
	["OBJECT", "REFCOUNT", "n"],
	["GET", "f"],
	["GET", "f"],
	["OBJECT", "FREQ", "f"],
	["CONFIG", "SET", "lfu-log-factor", "10"],
	["CONFIG", "SET", "maxmemory-policy", "allkeys-lru"],
	["OBJECT", "FREQ", "f"],
	["CLIENT", "NO-TOUCH", "ON"],
	["GET", "f"],
	["TOUCH", "f"],
	["CLIENT", "NO-TOUCH", "OFF"],
	["OBJECT", "IDLETIME", "f"],
	["CONFIG", "SET", "maxmemory-policy", "noeviction"],
	["CONFIG", "SET", "maxmemory-policy", "lru"],
	["CONFIG", "GET", "maxmemory-policy"],
	["CONFIG", "GET", "maxmemory-samples"],
	["CONFIG", "GET", "lfu-log-factor"],
	["CONFIG", "GET", "lfu-decay-time"],
);
c(
	"RESTORE IDLETIME and FREQ options",
	["RESTORE", "x", "0", "payload", "FREQ", "300"],
	["RESTORE", "x", "0", "payload", "FREQ", "-1"],
	["RESTORE", "x", "0", "payload", "IDLETIME", "-1"],
	["RESTORE", "x", "0", "payload", "IDLETIME", "1", "FREQ", "1"],
	["RESTORE", "x", "0", "payload", "FREQ", "1", "IDLETIME", "1"],
	["RESTORE", "x", "0", "payload", "IDLETIME"],
	["RESTORE", "x", "0", "payload", "IDLETIME", "abc"],
);
c(
	"TOUCH counts like EXISTS",
	["SET", "k", "v"],
	["RPUSH", "l", "a"],
	["TOUCH", "k", "l"],
	["TOUCH", "k", "k"],
	["TOUCH", "missing"],
	["TOUCH"],
);
c(
	"HSTRLEN",
	["HSET", "h", "f", "hello"],
	["HSTRLEN", "h", "f"],
	["HSTRLEN", "h", "nope"],
	["HSTRLEN", "missing", "f"],
	["SET", "k", "v"],
	["HSTRLEN", "k", "f"],
);
c(
	"ZINTERCARD",
	["ZADD", "za", "1", "m1", "2", "m2", "3", "m3"],
	["ZADD", "zb", "1", "m2", "2", "m3", "3", "m4"],
	["ZINTERCARD", "2", "za", "zb"],
	["ZINTERCARD", "2", "za", "zb", "LIMIT", "1"],
	["ZINTERCARD", "2", "za", "zb", "LIMIT", "0"],
	["ZINTERCARD", "2", "za", "missing"],
	["ZINTERCARD", "0"],
	["ZINTERCARD", "0", "za"],
	["ZINTERCARD", "-1", "za"],
	["ZINTERCARD", "x", "za"],
	["SINTERCARD", "0"],
	["SINTERCARD", "0", "za"],
	["SINTERCARD", "x", "za"],
	["ZINTERCARD", "1", "za", "LIMIT", "-1"],
	["SET", "s", "v"],
	["ZINTERCARD", "1", "s"],
);
c(
	"TIME is two parts, and takes no arguments",
	["TIME"],
	["TIME", "x"],
);
c(
	"DUMP and RESTORE refusals",
	["SET", "k", "v"],
	["DUMP", "k"],
	["DUMP", "missing"],
	["RESTORE", "fresh", "0", "garbage"],
	["RESTORE", "k", "0", "garbage"],
	["RESTORE", "fresh", "-1", "garbage"],
	["RESTORE", "fresh", "notanumber", "garbage"],
	["EXISTS", "fresh"],
);

// ──────────────────── Commands built from other commands ────────────────────
// composite.rs: one implementation for both halves, so these are the cases
// that show it reaches each backend the same way.

c(
	"LCS",
	["SET", "a", "ohmytext"],
	["SET", "b", "mynewtext"],
	["LCS", "a", "b"],
	["LCS", "a", "b", "LEN"],
	["LCS", "a", "b", "IDX"],
	["LCS", "a", "b", "IDX", "MINMATCHLEN", "4", "WITHMATCHLEN"],
	["LCS", "a", "missing"],
	["LCS", "a", "b", "LEN", "IDX"],
	["RPUSH", "l", "x"],
	["LCS", "a", "l"],
);
c(
	"BITOP and BITPOS",
	["SET", "a", "\xff\xf0"],
	["SET", "b", "\x0f"],
	["BITOP", "AND", "d", "a", "b"],
	["GET", "d"],
	["BITOP", "OR", "d", "a", "b", "missing"],
	["BITOP", "XOR", "d", "a", "b"],
	["BITOP", "NOT", "d", "a"],
	["GET", "d"],
	["BITOP", "NOT", "d", "a", "b"],
	["BITOP", "NAND", "d", "a"],
	["BITOP", "AND", "empty", "missing"],
	["EXISTS", "empty"],
	["SET", "p", "\x00\xff\xf0"],
	["BITPOS", "p", "1"],
	["BITPOS", "p", "0"],
	["BITPOS", "p", "1", "2"],
	["BITPOS", "p", "1", "2", "-1", "BYTE"],
	["BITPOS", "p", "1", "7", "15", "BIT"],
	["BITPOS", "p", "0", "1", "1"],
	["BITPOS", "missing", "0"],
	["BITPOS", "missing", "1"],
	["BITPOS", "p", "2"],
);
c(
	"BITFIELD",
	["BITFIELD", "bf", "SET", "u8", "0", "255", "GET", "u8", "0", "GET", "i8", "0"],
	["BITFIELD", "bf", "INCRBY", "u2", "100", "1", "OVERFLOW", "SAT", "INCRBY", "u2", "102", "1"],
	["BITFIELD", "bf", "OVERFLOW", "FAIL", "INCRBY", "i8", "#3", "200"],
	["BITFIELD", "bf", "SET", "i16", "#1", "-300", "GET", "i16", "#1"],
	["GET", "bf"],
	["BITFIELD_RO", "bf", "GET", "u4", "4"],
	["BITFIELD_RO", "bf", "SET", "u4", "4", "1"],
	["BITFIELD", "bf", "GET", "u64", "0"],
	["SET", "ttl", "x", "EX", "100"],
	["BITFIELD", "ttl", "SET", "u8", "8", "65"],
	["TTL", "ttl"],
);
c(
	"ZRANGESTORE, LMPOP, ZMPOP",
	["ZADD", "z", "1", "a", "2", "b", "3", "c"],
	["ZRANGESTORE", "dst", "z", "0", "1"],
	["ZRANGE", "dst", "0", "-1", "WITHSCORES"],
	["ZRANGESTORE", "dst", "z", "(1", "+inf", "BYSCORE", "LIMIT", "0", "1"],
	["ZRANGE", "dst", "0", "-1"],
	["ZRANGESTORE", "dst", "missing", "0", "-1"],
	["EXISTS", "dst"],
	["RPUSH", "l2", "x", "y", "z"],
	["LMPOP", "2", "l1", "l2", "LEFT"],
	["LMPOP", "2", "l1", "l2", "RIGHT", "COUNT", "5"],
	["LMPOP", "1", "l2", "LEFT"],
	["LMPOP", "0", "l2", "LEFT"],
	["ZMPOP", "1", "z", "MIN", "COUNT", "2"],
	["ZMPOP", "1", "z", "MAX"],
	["ZMPOP", "1", "z", "MAX"],
);
c(
	"MOVE",
	["SET", "mk", "v", "EX", "100"],
	["MOVE", "mk", "3"],
	["EXISTS", "mk"],
	["MOVE", "mk", "3"],
	["SET", "mk", "again"],
	["MOVE", "mk", "3"],
	["GET", "mk"],
	["MOVE", "mk", "99"],
);
c(
	"SORT",
	["RPUSH", "nums", "3", "1", "2", "10"],
	["SORT", "nums"],
	["SORT", "nums", "DESC", "LIMIT", "1", "2"],
	["SORT", "nums", "ALPHA"],
	["SET", "w_1", "30"],
	["SET", "w_2", "20"],
	["SET", "w_3", "10"],
	["SORT", "nums", "BY", "w_*"],
	["SORT", "nums", "BY", "nosort", "GET", "#", "GET", "w_*"],
	["HSET", "h_1", "f", "b"],
	["HSET", "h_2", "f", "a"],
	["SORT", "nums", "BY", "h_*->f", "ALPHA", "GET", "h_*->f"],
	["SORT", "nums", "STORE", "sorted"],
	["LRANGE", "sorted", "0", "-1"],
	["SORT_RO", "nums", "STORE", "x"],
	["RPUSH", "words", "b", "a"],
	["SORT", "words"],
	["SET", "str", "x"],
	["SORT", "str"],
);
c(
	"HSCAN, SSCAN, ZSCAN",
	["HSET", "h", "foo", "1", "bar", "2"],
	["HSCAN", "h", "0", "MATCH", "f*"],
	["SADD", "s", "foo"],
	["SSCAN", "s", "0"],
	["ZADD", "z", "1.5", "foo"],
	["ZSCAN", "z", "0", "COUNT", "100"],
	["SSCAN", "missing", "0"],
	["SSCAN", "s", "notacursor"],
	["SSCAN", "h", "0"],
);
c(
	"HyperLogLog",
	["PFADD", "hll", "foo", "bar", "zap"],
	["PFADD", "hll", "zap"],
	["PFCOUNT", "hll"],
	["GET", "hll"],
	["PFADD", "hll2", "a", "b", "c", "foo"],
	["PFCOUNT", "hll", "hll2"],
	["PFMERGE", "merged", "hll", "hll2"],
	["PFCOUNT", "merged"],
	["GET", "merged"],
	["PFADD", "empty"],
	["GET", "empty"],
	["PFDEBUG", "ENCODING", "hll"],
	["PFDEBUG", "DECODE", "hll"],
	["PFDEBUG", "TODENSE", "hll"],
	["PFDEBUG", "ENCODING", "hll"],
	["PFCOUNT", "hll"],
	["SET", "notahll", "x"],
	["PFCOUNT", "notahll"],
	["PFADD", "notahll", "x"],
	["RPUSH", "alist", "x"],
	["PFCOUNT", "alist"],
);

c(
	"GEO",
	["GEOADD", "Sicily", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania"],
	["GEOADD", "Sicily", "NX", "CH", "13.0", "38.0", "Palermo", "12.758489", "38.788135", "edge1"],
	["GEOADD", "Sicily", "200", "100", "bad"],
	["GEOADD", "Sicily", "NX", "XX", "1", "1", "x"],
	["GEODIST", "Sicily", "Palermo", "Catania"],
	["GEODIST", "Sicily", "Palermo", "Catania", "km"],
	["GEODIST", "Sicily", "Palermo", "missing"],
	["GEODIST", "Sicily", "Palermo", "Catania", "parsecs"],
	["GEOHASH", "Sicily", "Palermo", "Catania", "missing"],
	["GEOPOS", "Sicily", "Palermo", "missing"],
	["GEORADIUS", "Sicily", "15", "37", "200", "km"],
	["GEORADIUS", "Sicily", "15", "37", "200", "km", "WITHDIST", "WITHCOORD", "WITHHASH", "ASC"],
	["GEORADIUS", "Sicily", "15", "37", "200", "km", "COUNT", "1"],
	["GEORADIUSBYMEMBER", "Sicily", "Palermo", "200", "km", "DESC"],
	["GEORADIUSBYMEMBER", "Sicily", "missing", "200", "km"],
	["GEOSEARCH", "Sicily", "FROMLONLAT", "15", "37", "BYBOX", "400", "400", "km", "ASC", "WITHDIST"],
	["GEOSEARCH", "Sicily", "FROMMEMBER", "Palermo", "BYRADIUS", "100", "km"],
	["GEOSEARCH", "Sicily", "BYRADIUS", "100", "km"],
	["GEOSEARCH", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ANY"],
	["GEOSEARCHSTORE", "dst", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "STOREDIST"],
	["ZRANGE", "dst", "0", "-1", "WITHSCORES"],
	["GEORADIUS", "Sicily", "15", "37", "200", "km", "STORE", "dst2"],
	["ZRANGE", "dst2", "0", "-1", "WITHSCORES"],
	["GEOSEARCH", "missing", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km"],
	["SET", "notgeo", "x"],
	["GEOPOS", "notgeo", "a"],
);

// ──────────────────────── Scripting and functions ───────────────────────────
// FLUSHALL leaves scripts and libraries alone, so every case clears both.

c(
	"EVAL converts replies both ways",
	["SCRIPT", "FLUSH"],
	["EVAL", "return 'hello'", "0"],
	["EVAL", "return 100.5", "0"],
	["EVAL", "return {1,2,3,'ciao',{1,2}}", "0"],
	["EVAL", "return {ok='fine'}", "0"],
	["EVAL", "return {err='ERR this is an error'}", "0"],
	["EVAL", "return redis.error_reply('MY_CODE custom msg')", "0"],
	["EVAL", "return redis.status_reply('MY_OK')", "0"],
	["EVAL", "return true", "0"],
	["EVAL", "return false", "0"],
	["EVAL", "return nil", "0"],
	["EVAL", "return {KEYS[1], KEYS[2], ARGV[1]}", "2", "a", "b", "c"],
	["SET", "k", "v"],
	["EVAL", "return redis.call('get', KEYS[1])", "1", "k"],
	["EVAL", "local t = redis.call('set', 'x', 'y'); return t['ok']", "0"],
	["EVAL", "return redis.pcall('incr', KEYS[1])['err']", "1", "k"],
	["RPUSH", "l", "a", "b", "c"],
	["EVAL", "local r = redis.call('lrange', KEYS[1], 0, -1); return {#r, r[1]}", "1", "l"],
	["EVAL", "return redis.call('get', 'missing') == false", "0"],
);
c(
	"EVAL errors carry the script and the line",
	["SCRIPT", "FLUSH"],
	["SET", "k", "v"],
	["EVAL", "return redis.call('incr', KEYS[1])", "1", "k"],
	["EVAL", "\nreturn redis.call('incr', KEYS[1])", "1", "k"],
	["EVAL", "return redis.call()", "0"],
	["EVAL", "return redis.call('nosuchcommand')", "0"],
	["EVAL", "return redis.call('get', 'a', 'b')", "0"],
	["EVAL", "return redis.call('ping', {})", "0"],
	["EVAL", "return redis.call('cluster', 'info')", "0"],
	["EVAL", "return a", "0"],
	["EVAL", "a = 10", "0"],
	["EVAL", "error('boom')", "0"],
	["EVAL", "error({err='CUSTOM failure'})", "0"],
	["EVAL", "return (", "0"],
	["EVAL", "return 1", "2", "a"],
	["EVAL", "return 1", "-1"],
	["EVAL", "return 1", "x"],
	["EVAL_RO", "return redis.call('set', 'x', 'y')", "0"],
	["EVAL_RO", "#!lua\nreturn 1", "0"],
	["EVAL_RO", "#!lua flags=no-writes\nreturn 1", "0"],
	["EVAL", "#!lua flags=bogus\nreturn 1", "0"],
	["EVAL", "#!python\nreturn 1", "0"],
);
c(
	"Script cache",
	["SCRIPT", "FLUSH"],
	["SCRIPT", "LOAD", "return 'cached'"],
	["EVALSHA", "dbc1a9c3d3d42f2a4cbd6b3ef87e74e08a68dedf", "0"],
	["SCRIPT", "EXISTS", "dbc1a9c3d3d42f2a4cbd6b3ef87e74e08a68dedf", "ffffffffffffffffffffffffffffffffffffffff"],
	["EVALSHA", "DBC1A9C3D3D42F2A4CBD6B3EF87E74E08A68DEDF", "0"],
	["EVALSHA_RO", "dbc1a9c3d3d42f2a4cbd6b3ef87e74e08a68dedf", "0"],
	["EVALSHA", "ffffffffffffffffffffffffffffffffffffffff", "0"],
	["EVALSHA", "notasha", "0"],
	["SCRIPT", "LOAD", "return ("],
	["SCRIPT", "FLUSH", "BOGUS"],
	["SCRIPT", "FLUSH"],
	["SCRIPT", "EXISTS", "dbc1a9c3d3d42f2a4cbd6b3ef87e74e08a68dedf"],
);
c(
	"Lua libraries",
	["SCRIPT", "FLUSH"],
	["EVAL", "return cjson.encode({1, 2, 'three'})", "0"],
	["EVAL", "return cjson.decode('{\"a\": [1, 2]}').a[2]", "0"],
	["EVAL", "return table.concat(cjson.decode('[0.0, -5e3, -1, 0.3e-3, 1023.2, 0e10]'), ' ')", "0"],
	["EVAL", "local e = cmsgpack.pack({1, 'a', 0.1}) return #e", "0"],
	["EVAL", "return cmsgpack.unpack(cmsgpack.pack('round trip'))", "0"],
	["EVAL", "return bit.bxor(0xff, 0x0f)", "0"],
	["EVAL", "return struct.unpack('>I2', struct.pack('>I2', 258))", "0"],
	["EVAL", "return redis.sha1hex('Pizza & Mandolino')", "0"],
	["EVAL", "math.randomseed(10); return tostring(math.random())", "0"],
	["EVAL", "return loadstring(string.dump(function() return 1 end))", "0"],
	["EVAL", "cjson.encode = nil", "0"],
	["EVAL", "print('x')", "0"],
);
c(
	"Functions",
	["FUNCTION", "FLUSH"],
	["FUNCTION", "LOAD", "#!lua name=lib\nredis.register_function('echo', function(keys, args) return args[1] end)\nredis.register_function{function_name='ro', callback=function() return 1 end, flags={'no-writes'}, description='read only'}"],
	["FCALL", "echo", "0", "hi"],
	["FCALL", "ECHO", "0", "case"],
	["FCALL_RO", "ro", "0"],
	["FCALL_RO", "echo", "0"],
	["FCALL", "missing", "0"],
	["FCALL", "echo", "x"],
	["FCALL", "echo", "5"],
	["FUNCTION", "LIST"],
	["FUNCTION", "LIST", "WITHCODE", "LIBRARYNAME", "l*"],
	["FUNCTION", "LIST", "LIBRARYNAME"],
	["FUNCTION", "LOAD", "#!lua name=lib\nredis.register_function('echo', function() end)"],
	["FUNCTION", "LOAD", "#!lua name=other\nredis.register_function('echo', function() end)"],
	["FUNCTION", "LOAD", "#!lua name=empty\nlocal x = 1"],
	["FUNCTION", "LOAD", "#!lua name=globals\nlocal x = string.len('a')"],
	["FUNCTION", "LOAD", "#!lua name=bad-name\nredis.register_function('f', function() end)"],
	["FUNCTION", "LOAD", "#!lua\nredis.register_function('f', function() end)"],
	["FUNCTION", "LOAD", "no shebang"],
	["FUNCTION", "LOAD", "#!lua name=x foo=bar\n"],
	["FUNCTION", "LOAD", "#!lua name=syntax\nredis.register_function("],
	["FUNCTION", "LOAD", "#!lua name=args\nredis.register_function('f')"],
	["FUNCTION", "LOAD", "#!lua name=flags\nredis.register_function{function_name='f', callback=function() end, flags={'bogus'}}"],
	["FUNCTION", "DELETE", "missing"],
	["FUNCTION", "DELETE", "lib"],
	["FCALL", "echo", "0", "gone"],
	["FUNCTION", "RESTORE", "bogus"],
	["FUNCTION", "RESTORE", "x", "SOMETIMES"],
	["FUNCTION", "FLUSH", "BOGUS"],
	["FUNCTION", "FLUSH"],
);
c(
	"Sharded pub/sub, outside subscribe mode",
	["SPUBLISH", "chan", "msg"],
	["SPUBLISH", "chan"],
	["PUBSUB", "SHARDCHANNELS"],
	["PUBSUB", "SHARDCHANNELS", "c*"],
	["PUBSUB", "SHARDNUMSUB", "chan", "other"],
	["PUBSUB", "SHARDNUMSUB"],
	["SUNSUBSCRIBE", "chan"],
	["SUNSUBSCRIBE"],
	["SSUBSCRIBE"],
);
c(
	"Sorted-set arithmetic over plain sets",
	["ZADD", "z", "1", "a", "2", "b"],
	["SADD", "s", "b", "c"],
	["ZUNIONSTORE", "u", "2", "z", "s", "WEIGHTS", "2", "3"],
	["ZRANGE", "u", "0", "-1", "WITHSCORES"],
	["ZINTERSTORE", "i", "2", "z", "s", "AGGREGATE", "MAX"],
	["ZRANGE", "i", "0", "-1", "WITHSCORES"],
	["ZDIFFSTORE", "d", "2", "z", "s"],
	["ZRANGE", "d", "0", "-1", "WITHSCORES"],
	["ZUNION", "2", "z", "s", "WITHSCORES"],
	["ZINTER", "2", "s", "z", "WITHSCORES"],
	["ZDIFF", "2", "s", "z", "WITHSCORES"],
	["ZINTERCARD", "2", "z", "s"],
	["ZADD", "inf", "inf", "x", "-inf", "y"],
	["ZUNIONSTORE", "n", "2", "inf", "inf", "WEIGHTS", "1", "-1"],
	["ZRANGE", "n", "0", "-1", "WITHSCORES"],
	["ZUNIONSTORE", "w", "2", "z", "s", "WITHSCORES"],
	["ZDIFFSTORE", "w", "1", "z", "WEIGHTS", "2"],
	["ZINTERCARD", "3", "z"],
	["ZINTERCARD", "1", "z", "LIMIT", "x"],
	["ZUNION", "0", "z"],
	["ZUNIONSTORE", "e", "1", "missing"],
	["EXISTS", "e"],
	["SET", "str", "x"],
	["ZUNION", "2", "z", "str"],
);

// ────────────────────────────────── Runner ──────────────────────────────────

type Difference = {
	half: string;
	case: string;
	/** Position in the case, so a command repeated in one case stays distinct. */
	at: number;
	cmd: string;
	kind: string;
	pg_redis: string;
	redis: string;
	/**
	 * Why it is accepted. An entry with a note survives `--update-baseline`
	 * even when it does not differ today: some differences belong to one
	 * architecture's Redis build, and the baseline must hold both.
	 */
	note?: string;
};

// ACL: users, their descriptions, refusals and DRYRUN. Each case puts the
// connection back on the default user and deletes what it made.
c(
	"ACL users described",
	["ACL", "DELUSER", "par-a", "par-b"],
	["ACL", "SETUSER", "par-a", "on", ">pw", "~app:*", "%R~ro:*", "%W~wo:*", "&ch:*", "+@all", "-@dangerous", "-client|kill", "+select|0"],
	["ACL", "SETUSER", "par-a", "(+get ~sel:*)", "(-@all +set resetchannels &x)"],
	["ACL", "GETUSER", "par-a"],
	["ACL", "SETUSER", "par-b", "reset", "+@hash", "-hdel", "+@hash", "allkeys"],
	["ACL", "LIST"],
	["ACL", "USERS"],
	["ACL", "GETUSER", "nobody"],
	["ACL", "DELUSER", "par-a", "par-b", "nobody"],
	["ACL", "DELUSER", "default"],
);
c(
	"ACL SETUSER errors",
	["ACL", "SETUSER", "par-e", "+nosuch"],
	["ACL", "SETUSER", "par-e", "+config|get|x"],
	["ACL", "SETUSER", "par-e", "+get|key1|key2"],
	["ACL", "SETUSER", "par-e", "(+get", "~a"],
	["ACL", "SETUSER", "par-e", "(nonsense)"],
	["ACL", "SETUSER", "par-e", "<nopass"],
	["ACL", "SETUSER", "par-e", "#abc"],
	["ACL", "SETUSER", "par-e", "~*", "~a"],
	["ACL", "SETUSER", "par e"],
	["ACL", "GETUSER", "par-e"],
	["ACL", "DELUSER", "par-e"],
);
c(
	"ACL DRYRUN",
	["ACL", "SETUSER", "par-d", "+@all", "%R~read*", "%W~write*", "%RW~rw*", "resetchannels", "&chan"],
	["ACL", "DRYRUN", "par-d", "GET", "read"],
	["ACL", "DRYRUN", "par-d", "GET", "write"],
	["ACL", "DRYRUN", "par-d", "SET", "write", "v", "GET"],
	["ACL", "DRYRUN", "par-d", "COPY", "read", "write"],
	["ACL", "DRYRUN", "par-d", "EVAL", "", "1", "read"],
	["ACL", "DRYRUN", "par-d", "SORT", "read", "STORE", "read"],
	["ACL", "DRYRUN", "par-d", "PUBLISH", "chan", "m"],
	["ACL", "DRYRUN", "par-d", "PUBLISH", "other", "m"],
	["ACL", "DRYRUN", "par-d", "SET", "v"],
	["ACL", "DRYRUN", "par-d", "NOSUCH"],
	["ACL", "DRYRUN", "nobody", "GET", "k"],
	["ACL", "DELUSER", "par-d"],
);
c(
	"ACL refusals as another user",
	["ACL", "SETUSER", "par-u", "on", ">pw", "~k:*", "+get", "+set", "+multi", "+exec", "+acl|whoami", "+auth"],
	["AUTH", "par-u", "wrong"],
	["AUTH", "par-u", "pw"],
	["ACL", "WHOAMI"],
	["SET", "k:1", "v"],
	["GET", "other"],
	["DEL", "k:1"],
	["PUBLISH", "c", "m"],
	["MULTI"],
	["GET", "nope"],
	["EXEC"],
	["AUTH", "default", "testpass"],
	["ACL", "DELUSER", "par-u"],
	["AUTH", "a", "b", "c"],
	["ACL", "WHOAMI", "extra"],
	["ACL", "CAT", "nosuch"],
	["ACL", "CAT", "a", "b"],
	["ACL", "GENPASS", "0"],
	["ACL", "LOG", "nope"],
);

// The Valkey run's cases replace all of the above: see `parity-valkey.ts`.
if (VALKEY) {
	cases.length = 0;
	valkeyCases(c, { anyOrder, clocked });
}

const REPLY_TIMEOUT_MS = Number(process.env.PARITY_TIMEOUT_MS ?? 5000);

/**
 * A connection that survives the server dropping it: a command that kills the
 * server never replies, so `NO REPLY` is recorded and the connection remade.
 */
class Server {
	private client!: RawRedis;
	constructor(
		private readonly opts: { host: string; port: number; password: string },
		private readonly select?: string,
	) {}

	async connect() {
		this.client = await new RawRedis().connect(this.opts);
		if (this.select) await this.client.send("SELECT", this.select);
		return this;
	}

	/** The reply, or null when none arrived before `REPLY_TIMEOUT_MS`. */
	async send(...cmd: Array<string | Buffer>): Promise<Buffer | null> {
		let timer: ReturnType<typeof setTimeout> | undefined;
		const timeout = new Promise<null>((resolve) => {
			timer = setTimeout(() => resolve(null), REPLY_TIMEOUT_MS);
		});
		try {
			const reply = await Promise.race([this.client.send(...cmd), timeout]);
			if (reply === null) {
				try {
					this.client.close();
				} catch {}
				await this.connect();
			}
			return reply;
		} finally {
			clearTimeout(timer);
		}
	}
}

async function runCase(server: Server, kase: Case): Promise<string[]> {
	// The whole database, not the tokens this file happens to mention. Deleting
	// a derived key list meant anything another suite had written was still
	// there, and `KEYS *` reported it as a difference on work that was fine.
	await server.send("FLUSHDB");
	const out: string[] = [];
	for (const cmd of kase.cmds) {
		if (process.env.PARITY_TRACE) console.error(`  > ${cmd.join(" ")}`);
		const reply = await server.send(...cmd);
		out.push(
			reply === null ? "NO REPLY — connection dropped" : normalize(cmd, reply),
		);
	}
	return out;
}

/**
 * Every keyspace event a server publishes, heard on a connection of its own
 * and kept as "event key", in order. Only for `--valkey`, whose `@EVENTS`
 * steps read them.
 */
class Events {
	private sub!: RawRedis;
	private heard: string[] = [];
	constructor(private readonly opts: { host: string; port: number; password: string }) {}

	async connect() {
		this.sub = await new RawRedis().connect(this.opts);
		await this.sub.send("PSUBSCRIBE", "__keyevent@*__:*");
		void this.pump();
		return this;
	}

	private async pump() {
		while (!this.sub.closed) {
			const m = await this.sub.next();
			if (m.length === 0) return;
			const [node] = readNode(m, 0);
			if (Array.isArray(node) && node[0] === "$pmessage") {
				const event = String(node[2]).split("__:")[1];
				this.heard.push(`${event} ${String(node[3]).slice(1)}`);
			}
		}
	}

	/** What was heard since the last call, once the server has had time to
	 * publish what its last command raised. Grouped by key, each key's
	 * events in the order they came: the expiry cycle visits keys in an
	 * order of its own. */
	async take(): Promise<string> {
		await Bun.sleep(300);
		const heard = this.heard.splice(0);
		const key = (e: string) => e.slice(e.indexOf(" ") + 1);
		const sorted = heard
			.map((e, i) => [e, i] as const)
			.sort(([a, i], [b, j]) => (key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : i - j))
			.map(([e]) => e);
		return sorted.join(" | ") || "(none)";
	}
}

/** What every Valkey-run case starts from. */
const VALKEY_RESET: Cmd[] = [
	["CONFIG", "SET", "notify-keyspace-events", ""],
	["DEBUG", "SET-ACTIVE-EXPIRE", "1"],
	["CONFIG", "SET", "maxmemory", "0"],
	["FLUSHDB"],
	["CONFIG", "RESETSTAT"],
];

/**
 * A case on both servers a step at a time, for `--valkey`: `@SLEEP` waits on
 * both at once, and `@PEER-DUMP` needs the other server's last `DUMP`.
 */
async function runCaseLockstep(
	servers: [Server, Server],
	events: [Events, Events],
	kase: Case,
): Promise<[string[], string[]]> {
	for (const cmd of VALKEY_RESET) {
		for (const s of servers) await s.send(...cmd);
	}
	await Promise.all(events.map((e) => e.take()));
	const out: [string[], string[]] = [[], []];
	const dumps: [Buffer, Buffer] = [Buffer.alloc(0), Buffer.alloc(0)];
	for (const cmd of kase.cmds) {
		if (process.env.PARITY_TRACE) console.error(`  > ${cmd.join(" ").slice(0, 200)}`);
		if (cmd[0] === "@SLEEP") {
			await Bun.sleep(Number(cmd[1]));
			for (const o of out) o.push("slept");
			continue;
		}
		if (cmd[0] === "@EVENTS") {
			const heard = await Promise.all(events.map((e) => e.take()));
			out[0].push(heard[0]);
			out[1].push(heard[1]);
			continue;
		}
		for (const i of [0, 1] as const) {
			const args = cmd.map((a) => (a === "@PEER-DUMP" ? dumps[1 - i] : a));
			const reply = await servers[i].send(...args);
			if (reply !== null && cmd[0].toUpperCase() === "DUMP" && reply[0] === 0x24) {
				const at = reply.indexOf("\r\n") + 2;
				dumps[i] = reply.length > at ? Buffer.from(reply.subarray(at, reply.length - 2)) : Buffer.alloc(0);
			}
			out[i].push(reply === null ? "NO REPLY — connection dropped" : normalize(cmd, reply));
		}
	}
	return out;
}

async function compareHalf(
	half: string,
	pg: Server,
	redis: Server,
	events?: [Events, Events],
): Promise<Difference[]> {
	const found: Difference[] = [];
	for (const kase of cases) {
		if (process.env.PARITY_TRACE) console.error(`[${half}] ${kase.name}`);
		const [mine, theirs] = events
			? await runCaseLockstep([pg, redis], events, kase)
			: [await runCase(pg, kase), await runCase(redis, kase)];
		for (const [i, cmd] of kase.cmds.entries()) {
			const kind = classify(mine[i], theirs[i]);
			if (kind) {
				found.push({
					half,
					case: kase.name,
					at: i,
					cmd: cmd.join(" "),
					kind,
					pg_redis: mine[i],
					redis: theirs[i],
				});
			}
		}
	}
	return found;
}

const pgOpts = { host: PG_HOST, port: PG_PORT, password: PG_PASSWORD };
const redisOpts = {
	host: REDIS_HOST,
	port: REDIS_PORT,
	password: REDIS_PASSWORD,
};
const reference = await new Server(redisOpts).connect();
// The Valkey run listens for keyspace events on both servers.
const events: [Events, Events] | undefined = VALKEY
	? [await new Events(pgOpts).connect(), await new Events(redisOpts).connect()]
	: undefined;

const differences: Difference[] = [];
for (const half of ["cache", "durable"]) {
	const pg = await new Server(pgOpts, half).connect();
	differences.push(...(await compareHalf(half, pg, reference, events)));
}

const key = (d: Difference) => `${d.half} | ${d.case} | ${d.at} | ${d.cmd}`;
const commands = cases.reduce((n, k) => n + k.cmds.length, 0) * 2;

const recorded = async (): Promise<Difference[]> => {
	try {
		return await Bun.file(BASELINE).json();
	} catch {
		return [];
	}
};

if (updating) {
	const before = new Map((await recorded()).map((d) => [key(d), d]));
	const today = new Set(differences.map(key));
	const baseline = [
		...differences.map((d) => ({ ...d, note: before.get(key(d))?.note })),
		...[...before.values()].filter((d) => d.note && !today.has(key(d))),
	];
	await Bun.write(BASELINE, `${JSON.stringify(baseline, null, "\t")}\n`);
	console.log(
		`recorded ${baseline.length} differences over ${commands} replies`,
	);
	process.exit(0);
}

const known = new Map((await recorded()).map((d) => [key(d), d]));
if (known.size === 0) {
	console.error(`no baseline at ${BASELINE}; run with --update-baseline`);
}

const fresh = differences.filter((d) => !known.has(key(d)));
const seen = new Set(differences.map(key));
// A noted entry missing today is the other architecture's, not a fix.
const fixed = [...known.values()].filter(
	(d) => !d.note && !seen.has(key(d)),
);

const show = (title: string, ds: Difference[]) => {
	if (ds.length === 0) return;
	console.log(`\n${title}`);
	for (const d of ds) {
		console.log(`  [${d.half}] ${d.case} — ${d.cmd}   (${d.kind})`);
		console.log(`      pg_redis: ${d.pg_redis}`);
		console.log(`      redis:    ${d.redis}`);
	}
};

console.log(
	`${commands} replies compared, ${differences.length} differ ` +
		`(${known.size} known)`,
);
show("NEW differences:", fresh);
show("No longer differing — update the baseline:", fixed);
process.exit(fresh.length > 0 ? 1 : 0);
