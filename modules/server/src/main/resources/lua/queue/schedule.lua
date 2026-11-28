-- Record a message to be appended to its key's line once its delay has elapsed.
--
-- KEYS[1] scheduled  zset  member -> when the message falls due (unix millis, the store's clock)
-- KEYS[2] payloads   hash  member -> the mode ('k' or 'r') followed by the message, until it is moved
-- ARGV[1] queue
-- ARGV[2] key
-- ARGV[3] id         the message's id
-- ARGV[4] content    the message without its `sent_at`
-- ARGV[5] stamp      the message's `sent_at` on its own
-- ARGV[6] delay      millis from now
-- ARGV[7] mode       'keep' to keep a message already scheduled under this member, 'replace' to replace it
-- returns            {1, delay} when recorded, {0, remaining millis of the existing schedule} when ignored
--
-- '''The member is the message's identity.''' It names the queue, the key and the id, each length-prefixed so
-- no character of a name can pass for a separator: `<len(queue)>:<queue><len(key)>:<key><id>`. Lua's `#` counts
-- bytes, which is what makes the lengths right for any UTF-8. Built here rather than by the caller, so only
-- Lua ever writes or reads one.
--
-- '''Keep the first, or replace it.''' Under 'keep', a member already in the set is the same message scheduled
-- twice — a retried request — so it is left as it is and the answer says so. Under 'replace', this message takes its
-- place: its content, its due time, and its mode, which is how a caller moves a schedule. An id is not compared with
-- the key's queued messages here: that happens when the message is moved, with the mode it was scheduled with,
-- which is why the mode is stored with it (one byte before the message, read back by move.lua).
--
-- The due time is the store's clock plus the delay, so no caller's or instance's clock is ever compared with it.
-- Both are rounded up to the millisecond — the delay by the caller, the clock here — so a message never falls due
-- before its true due time (S1); a move compares with the clock floored, which can only make it later.
local scheduled, payloads = KEYS[1], KEYS[2]
local queue, key, id, content, stamp, delay, mode = ARGV[1], ARGV[2], ARGV[3], ARGV[4], ARGV[5], tonumber(ARGV[6]), ARGV[7]

-- The message as an enqueue would store it (`<byte length of content>:<content><stamp>`, see enqueue.lua), so that
-- move.lua can compare its content with a queued copy's.
local payload = #content .. ':' .. content .. stamp

local now = redis.call('TIME')
now = tonumber(now[1]) * 1000 + math.ceil(tonumber(now[2]) / 1000)

local member = #queue .. ':' .. queue .. #key .. ':' .. key .. id

local stored = (mode == 'replace' and 'r' or 'k') .. payload

if mode == 'replace' then
  redis.call('ZADD', scheduled, now + delay, member)
  redis.call('HSET', payloads, member, stored)
  return { 1, delay }
end

if redis.call('ZADD', scheduled, 'NX', now + delay, member) == 1 then
  redis.call('HSET', payloads, member, stored)
  return { 1, delay }
end

local due = tonumber(redis.call('ZSCORE', scheduled, member))
return { 0, math.max(due - now, 0) }
