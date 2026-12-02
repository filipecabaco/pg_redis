# Rails end to end: Rails.cache on the Redis cache store, Kredis's types, and
# Action Cable across two server processes on the Redis adapter. Every check
# prints a line; any failure exits 1.
require_relative "app"
require_relative "ws_client"
require "net/http"
require "timeout"

$failures = 0
$servers = {}

def check(name, ok, detail = nil)
  puts "#{ok ? "ok  " : "FAIL"} #{name}#{detail.nil? ? "" : " (#{detail.inspect})"}"
  $failures += 1 unless ok
  ok
end

def section(name)
  puts "\n-- #{name}"
end

def wait_until(timeout = 10)
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
  loop do
    value = yield
    return value if value
    return nil if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
    sleep 0.05
  end
end

# A plain connection to look underneath the frameworks.
R = Redis.new(url: ENV.fetch("REDIS_URL"))

at_exit { $servers.each_value { |pid| Process.kill("KILL", pid) rescue nil } }

check("database starts empty", R.dbsize == 0)

# ---------------------------------------------------------------------------
section "Rails.cache (RedisCacheStore, namespace e2e-cache)"
cache = Rails.cache
check("Rails.cache is a RedisCacheStore", cache.is_a?(ActiveSupport::Cache::RedisCacheStore))

cache.write("greeting", "hello")
check("write/read a string", cache.read("greeting") == "hello")
check("keys are namespaced", R.exists?("e2e-cache:greeting"))
cache.write("profile", {name: "Ada", langs: %w[en fr]})
check("write/read a structured value", cache.read("profile") == {name: "Ada", langs: %w[en fr]})
check("exist? on a present and a missing key", cache.exist?("greeting") && !cache.exist?("nope"))

calls = 0
v1 = cache.fetch("computed") { calls += 1; "expensive" }
v2 = cache.fetch("computed") { calls += 1; "again" }
check("fetch runs the block on a miss only", v1 == "expensive" && v2 == "expensive" && calls == 1)
check("fetch(force: true) recomputes", cache.fetch("computed", force: true) { "fresh" } == "fresh")

cache.write("short", "lived", expires_in: 1.second)
pttl = R.pttl("e2e-cache:short")
check("expires_in sets the key's TTL", pttl > 0 && pttl <= 1000, pttl)
check("readable before it expires", cache.read("short") == "lived")
sleep 1.2
check("gone after it expires", cache.read("short").nil? && !R.exists?("e2e-cache:short"))

check("write(unless_exist: true) does not overwrite", !cache.write("greeting", "other", unless_exist: true) && cache.read("greeting") == "hello")
check("write(unless_exist: true) writes a new key", cache.write("brand-new", "x", unless_exist: true) && cache.read("brand-new") == "x")

# race_condition_ttl: the first process to find the entry stale serves it to
# everyone else for a little longer while it recomputes.
cache.fetch("hot", expires_in: 1.second, race_condition_ttl: 10.seconds) { "v1" }
ttl = R.pttl("e2e-cache:hot")
check("race_condition_ttl keeps the key past its expiry in Redis", ttl > 60_000, ttl)
sleep 1.2
recomputing = Queue.new
regen = Thread.new do
  cache.fetch("hot", expires_in: 1.second, race_condition_ttl: 10.seconds) do
    recomputing << true
    sleep 1
    "v2"
  end
end
recomputing.pop
during = cache.fetch("hot", expires_in: 1.second, race_condition_ttl: 10.seconds) { "stampede" }
check("while one caller recomputes, the others get the stale value", during == "v1", during)
check("the recomputing caller gets the new value", regen.value == "v2")
check("and the next read sees it", cache.read("hot") == "v2")

cache.write_multi({"m1" => 1, "m2" => 2, "m3" => 3}, expires_in: 1.minute)
check("write_multi writes each with its TTL", R.pttl("e2e-cache:m2").between?(1, 60_000))
check("read_multi reads the present ones", cache.read_multi("m1", "m2", "m3", "m4") == {"m1" => 1, "m2" => 2, "m3" => 3})
missing = []
got = cache.fetch_multi("m1", "m4", "m5") { |k| missing << k; "made-#{k}" }
check("fetch_multi computes only the missing keys", got == {"m1" => 1, "m4" => "made-m4", "m5" => "made-m5"} && missing == %w[m4 m5], got)
check("and stores them", cache.read("m5") == "made-m5")

check("increment a missing counter", cache.increment("hits") == 1)
check("increment by an amount", cache.increment("hits", 5) == 6)
check("decrement", cache.decrement("hits", 2) == 4)
check("read_counter", cache.read_counter("hits") == 4)
cache.increment("visits", 1, expires_in: 10.seconds)
ttl = R.ttl("e2e-cache:visits")
check("increment with expires_in sets a TTL (EXPIRE NX)", ttl.between?(1, 10), ttl)
R.expire("e2e-cache:visits", 100)
cache.increment("visits", 1, expires_in: 10.seconds)
check("a later increment keeps the existing TTL", R.ttl("e2e-cache:visits") > 10)
cache.write("raw", 5, raw: true)
check("increment a raw write", cache.increment("raw") == 6)

big = "lorem ipsum " * 1000
cache.write("big", big)
check("large values are stored compressed", R.strlen("e2e-cache:big") < big.bytesize / 4 && cache.read("big") == big,
  R.strlen("e2e-cache:big"))

cache.write("versioned", "old", version: 1)
check("a versioned entry reads with its version", cache.read("versioned", version: 1) == "old")
check("and misses with another", cache.read("versioned", version: 2).nil?)

other = ActiveSupport::Cache::RedisCacheStore.new(url: ENV.fetch("REDIS_URL"), namespace: "e2e-cache")
cache.with_local_cache do
  cache.read("greeting")
  other.write("greeting", "changed behind its back")
  check("with_local_cache serves repeated reads from memory", cache.read("greeting") == "hello")
end
check("outside it, reads go to Redis", cache.read("greeting") == "changed behind its back")

cache.delete("greeting")
check("delete", !cache.exist?("greeting"))
check("delete_multi", cache.delete_multi(%w[m1 m2 nope]) == 2 && cache.read_multi("m1", "m2").empty?)

100.times { |i| cache.write("session:#{i}", i) }
cache.write("sessions-index", "keep")
cache.delete_matched("session:*")
check("delete_matched removes every match (SCAN + UNLINK)",
  R.scan_each(match: "e2e-cache:session:*").to_a.empty? && cache.read("sessions-index") == "keep")
check("stats returns the server's INFO", cache.stats.key?("redis_version"))

R.set("not-the-cache", "survives")
cache.clear
check("clear with a namespace deletes only the namespace",
  R.scan_each(match: "e2e-cache:*").to_a.empty? && R.get("not-the-cache") == "survives")
bare = ActiveSupport::Cache::RedisCacheStore.new(url: ENV.fetch("REDIS_URL"))
bare.write("bare", 1)
bare.clear
check("clear without a namespace flushes the database", R.dbsize == 0)

# ---------------------------------------------------------------------------
section "Kredis"

counter = Kredis.counter("counter", expires_in: 2.seconds)
3.times { counter.increment }
counter.decrement
check("counter: increment and decrement", counter.value == 2)
check("counter: expires_in sets a TTL on first write", R.ttl("counter").between?(1, 2))
sleep 2.1
check("counter: expired counter reads 0", counter.value == 0)

check("counter with a default", Kredis.counter("with-default", default: 10).value == 10)
check("integer with a default", Kredis.integer("int-default", default: 7).value == 7 && R.get("int-default") == "7")
str = Kredis.string("string", expires_in: 1.second)
str.value = "hi"
check("string with expires_in", str.value == "hi" && R.pttl("string").between?(1, 1000))
str.expire_in(30)
check("scalar expire_in", R.ttl("string").between?(29, 30))
str.expire_at(1.hour.from_now)
check("scalar expire_at (EXPIREAT)", R.ttl("string").between?(3590, 3600))
json = Kredis.json("json")
json.value = {"a" => [1, 2]}
check("json round trip", json.value == {"a" => [1, 2]})
time = Kredis.datetime("datetime")
now = Time.current.change(usec: 0)
time.value = now
check("datetime round trip", time.value == now)
bool = Kredis.boolean("bool")
bool.value = false
check("boolean round trip", bool.value == false && bool.assigned?)
bool.clear
check("scalar clear", !bool.assigned?)

flag = Kredis.flag("flag")
check("flag unmarked", !flag.marked?)
flag.mark(expires_in: 1.second)
check("flag marked with an expiry", flag.marked?)
check("mark(force: false) does not reset it", !flag.mark(force: false) && R.pttl("flag") <= 1000)
sleep 1.1
check("flag expired", !flag.marked?)

list = Kredis.list("list")
list.append(%w[b c])
list.prepend("a")
list << "d"
check("list append/prepend", list.elements == %w[a b c d])
list.remove("b")
check("list remove", list.to_a == %w[a c d] && list.last == "d" && list.last(2) == %w[c d])

ulist = Kredis.unique_list("ulist", limit: 3)
ulist.append(%w[a b c])
ulist.append("a")
check("unique_list moves a re-added element to the end", ulist.elements == %w[b c a])
ulist.append("d")
check("unique_list trims to its limit", ulist.elements == %w[c a d])
ulist.prepend("x")
check("unique_list prepend trims the other end", ulist.elements == %w[x c a])

set = Kredis.set("set", typed: :integer)
set.add(1, 2, 3)
set << 3
check("set add/members/size", set.members.sort == [1, 2, 3] && set.size == 3)
check("set include?", set.include?(2) && !set.include?(9))
set.remove(2)
check("set remove", set.members.sort == [1, 3])
taken = set.take
check("set take (SPOP)", [1, 3].include?(taken) && set.size == 1)
check("set sample", set.sample(1).size == 1)
set.replace(7, 8)
check("set replace", set.members.sort == [7, 8])
other_set = Kredis.set("set2", typed: :integer)
set.move(other_set, 7)
check("set move (SMOVE)", set.members == [8] && other_set.members == [7])

oset = Kredis.ordered_set("oset", limit: 3)
oset.append(%w[a b c])
oset.append("d")
check("ordered_set append keeps the newest up to its limit", oset.elements == %w[b c d])
oset.prepend("z")
check("ordered_set prepend", oset.elements.first == "z" && oset.elements.size == 3)
check("ordered_set include?/remove", oset.include?("z") && (oset.remove("z"); !oset.include?("z")))

hash = Kredis.hash("hash", typed: :integer)
hash.update(a: 1, b: 2)
hash[:c] = 3
check("hash update/[]", hash[:b] == 2 && hash.to_h == {"a" => 1, "b" => 2, "c" => 3})
check("hash values_at/keys/values", hash.values_at(:a, :c) == [1, 3] && hash.keys.sort == %w[a b c] && hash.values.sort == [1, 2, 3])
hash.delete(:a)
check("hash delete", hash.keys.sort == %w[b c])

cycle = Kredis.cycle("cycle", values: %i[one two three])
cycle.next
cycle.next
check("cycle advances", cycle.value == :three)
cycle.next
check("cycle wraps around", cycle.value == :one)

enum = Kredis.enum("enum", values: %w[draft published archived], default: "draft")
check("enum default", enum.draft?)
enum.value = "published"
check("enum set", enum.published?)
enum.value = "bogus"
check("enum ignores values outside its list", enum.published?)
enum.reset
check("enum reset back to its default", enum.draft?)

slots = Kredis.slots("slots", available: 2)
check("slots reserve up to their number", slots.reserve && slots.reserve && !slots.reserve)
slots.release
check("slots release one", slots.available? && slots.taken == 1)
ran = slots.reserve { :work }
check("slots reserve with a block releases after it", ran && slots.taken == 1)
slot = Kredis.slot("slot")
check("slot holds one", slot.reserve && !slot.reserve && (slot.release; slot.reserve))

limiter = Kredis.limiter("limiter", limit: 3, expires_in: 1.second)
3.times { limiter.poke }
check("limiter exceeded after its limit", limiter.exceeded?)
sleep 1.1
check("limiter resets when its window expires", !limiter.exceeded?)

class Person
  include Kredis::Attributes
  kredis_counter :visits
  kredis_flag :vip
  kredis_list :names
  kredis_set :tags, default: ->(_person) { %w[new] }

  def id = 42
end
person = Person.new
person.visits.increment
person.vip.mark
person.names.append("Ada")
check("model attributes live under the model's key",
  R.get("people:42:visits") == "1" && R.exists?("people:42:vip") && R.lrange("people:42:names", 0, -1) == ["Ada"])
check("model attribute default (set when missing, under WATCH)", person.tags.members == ["new"])

# Kredis::Migration copies keys with its own Lua script (SETNX of a GET),
# EVALSHA'd inside MULTI for each batch a SCAN finds.
3.times { |i| R.set("legacy:#{i + 1}:name", "user #{i + 1}") }
R.set("users:3:name", "already migrated")
Kredis::Migration.migrate_all("legacy:*:name") { |_key, id| "users:#{id}:name" }
check("Migration.migrate_all copies each key to its new name",
  R.mget("users:1:name", "users:2:name") == ["user 1", "user 2"])
check("without overwriting a key that already exists", R.get("users:3:name") == "already migrated")
Kredis::Migration.delete_all("legacy:*")
check("Migration.delete_all removes the old keys", R.scan_each(match: "legacy:*").to_a.empty?)

changed = []
watched = Kredis.string("watched", after_change: ->(s) { changed << s.value })
watched.value = "one"
check("after_change callback", changed == ["one"])

# ---------------------------------------------------------------------------
section "Action Cable: two servers, one Redis"

def start_server(name, port)
  pid = Process.spawn({"SERVER_NAME" => name}, "bundle", "exec", "puma", "-p", port.to_s, "-t", "4:4", "-e", "production",
    "config.ru", out: "/tmp/#{name}.log", err: [:child, :out])
  $servers[name] = pid
  up = wait_until(30) { TCPSocket.new("127.0.0.1", port).close || true rescue false }
  check("server #{name} is up on :#{port}", !!up)
  pid
end

def post(port, path, params)
  Net::HTTP.post_form(URI("http://127.0.0.1:#{port}#{path}"), params)
end

def subscriber_clients(pid)
  R.call("CLIENT", "LIST").lines.select { |l| l.include?("name=ActionCable-PID-#{pid} ") && l =~ /cmd=(p?subscribe|unsubscribe)/ }
end

start_server("a", 3001)
start_server("b", 3002)

alice = CableClient.new("ws://127.0.0.1:3001/cable?user=alice")
bob = CableClient.new("ws://127.0.0.1:3002/cable?user=bob")
check("alice connects to server a", alice.receive { |m| m["type"] == "welcome" })
check("bob connects to server b", bob.receive { |m| m["type"] == "welcome" })

confirmed = ->(client, room) { client.receive { |m| m["type"] == "confirm_subscription" && m["identifier"] == client.identifier(room) } }
alice.subscribe("lobby")
bob.subscribe("lobby")
alice.subscribe("recover")
check("subscriptions confirmed on both servers", confirmed.(alice, "lobby") && confirmed.(bob, "lobby") && confirmed.(alice, "recover"))

channels = R.pubsub(:channels, "*")
check("each server subscribed its streams in Redis, with the channel prefix",
  (%w[e2e:room:lobby e2e:room:recover _action_cable_internal] - channels).empty?, channels.sort)
check("and its connections' internal channels", channels.include?("e2e:action_cable/alice") && channels.include?("e2e:action_cable/bob"))
check("one Redis subscriber per server per stream", R.pubsub(:numsub, "e2e:room:lobby") == ["e2e:room:lobby", 2])

post(3002, "/broadcast", room: "lobby", text: "hello from b")
msg = alice.broadcast_on("lobby")
check("a broadcast through server b reaches alice on server a", msg == {"text" => "hello from b", "via" => "b"}, msg)
check("and bob on server b", bob.broadcast_on("lobby") == msg)

alice.perform("lobby", "speak", text: "hi bob")
msg = bob.broadcast_on("lobby")
check("a channel action on server a reaches bob on server b", msg == {"from" => "alice", "text" => "hi bob", "via" => "a"}, msg)
alice.broadcast_on("lobby")

bob.subscribe("other")
confirmed.(bob, "other")
post(3001, "/broadcast", room: "other", text: "only bob")
check("bob gets a room only he joined", bob.broadcast_on("other")&.dig("text") == "only bob")
check("alice gets nothing from it", alice.broadcast_on("other", 0.5).nil?)

bad = CableClient.new("ws://127.0.0.1:3001/cable?user=alice")
bad.receive { |m| m["type"] == "welcome" }
bad.send(:send_json, command: "subscribe", identifier: {channel: "ChatChannel"}.to_json)
check("a subscription the channel rejects", bad.receive { |m| m["type"] == "reject_subscription" })
bad.close
anon = CableClient.new("ws://127.0.0.1:3001/cable")
check("a connection the server rejects", anon.receive { |m| m["type"] == "disconnect" }&.dig("reason") == "unauthorized")

alice.unsubscribe("lobby")
check("unsubscribing the last local listener unsubscribes server a in Redis",
  wait_until(5) { R.pubsub(:numsub, "e2e:room:lobby") == ["e2e:room:lobby", 1] })
post(3002, "/broadcast", room: "lobby", text: "after alice left")
check("bob still gets the room", bob.broadcast_on("lobby")&.dig("text") == "after alice left")
check("alice no longer does", alice.broadcast_on("lobby", 0.5).nil?)

# Recovery: Redis drops server a's subscriber connection; the adapter
# reconnects and subscribes to its streams again.
killed = subscriber_clients($servers["a"])
check("server a's subscriber connection is named after it in CLIENT LIST", killed.size == 1, killed)
killed.each { |l| R.call("CLIENT", "KILL", "ID", l[/\bid=(\d+)/, 1]) }
back = wait_until(10) { subscriber_clients($servers["a"]).any? && R.pubsub(:numsub, "e2e:room:recover") == ["e2e:room:recover", 1] }
check("after CLIENT KILL, server a reconnects and resubscribes", !!back)
post(3002, "/broadcast", room: "recover", text: "after the reconnect")
check("broadcasts reach alice again", alice.broadcast_on("recover")&.dig("text") == "after the reconnect")

post(3002, "/disconnect", user: "alice")
msg = alice.receive { |m| m["type"] == "disconnect" }
check("remote_connections.where(user:).disconnect through server b closes alice on server a",
  msg&.dig("reason") == "remote" && msg["reconnect"] == false, msg)
check("her socket is closed", wait_until(5) { alice.closed? })
check("bob is still connected", (post(3001, "/broadcast", room: "lobby", text: "still here"); bob.broadcast_on("lobby")&.dig("text") == "still here"))
bob.close

%w[a b].each do |name|
  Process.kill("TERM", $servers[name])
  status = Timeout.timeout(15) { Process.wait2($servers.delete(name)).last } rescue nil
  # Puma re-raises the TERM once it has drained (raise_exception_on_sigterm).
  check("server #{name} stops on TERM", status && (status.success? || status.termsig == 15), status)
end

puts
if $failures.zero?
  puts "rails: all checks passed"
else
  %w[a b].each { |n| puts "\n== server #{n}", File.read("/tmp/#{n}.log").lines.last(30).join if File.exist?("/tmp/#{n}.log") }
  puts "rails: #{$failures} check(s) failed"
  exit 1
end
