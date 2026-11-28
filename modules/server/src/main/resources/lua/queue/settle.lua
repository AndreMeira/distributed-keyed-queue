-- Settle some of what a claim owns, and decide what happens to its key when nothing is left owed.
--
-- KEYS[1] ready      zset  key -> when it became claimable (unix millis)
-- KEYS[2] claimed    zset  key -> lease deadline
-- KEYS[3] fence      hash  key -> monotonic claim counter
-- KEYS[4] msgs       list  this key's message ids, producer order, until acknowledged
-- KEYS[5] payloads   hash  message id -> the message itself
-- KEYS[6] owned      set   the ids this claim owns and has not settled
-- KEYS[7] attempts   hash  this key's message id -> delivery count
-- KEYS[8] delayed    zset  the partition's: <len(queue)>:<queue><key> -> when that key may be worked again (unix millis)
-- KEYS[9] wake       stream  one entry per key made claimable
-- KEYS[10] sequence  string  the counter that scores `ready`
-- KEYS[11] replaced  set   the ids this claim owns whose content was replaced since it took them (enqueue.lua)
-- ARGV[1] key
-- ARGV[2] token      the token handed out by claim.lua
-- ARGV[3] retryAfter millis; applied when a nack asks to be held back, 0 for immediately
-- ARGV[4] queue      named in the wake entry, because the stream is shared by the whole partition
-- ARGV[5..] id, verdict, id, verdict, ...  verdict is 'ack' | 'nack'
-- returns            1 when applied, 0 when the claim was stale
--
-- The token check is not an optimisation. A missed heartbeat only means the consumer cannot be heard, so the
-- watchdog may already have revoked this claim and given the key to somebody else. Without the guard, a
-- zombie would settle messages the new owner is working.
--
-- '''The token is checked every time and advanced only once.''' A claim may be settled piece by piece, so a
-- token has to stay valid across several calls; what stops a settle applying twice is that settling removes
-- the id from `owned`, and removing it again finds nothing. The counter moves when the claim ENDS, which is
-- what invalidates a zombie still holding it.
local ready, claimed, fence, msgs, payloads, owned, attempts, delayed, wake, sequence, replaced =
  KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5], KEYS[6], KEYS[7], KEYS[8], KEYS[9], KEYS[10], KEYS[11]
local key, token, retryAfter, queue = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3]), ARGV[4]

-- How this key is named in the partition's `delayed`, which every queue of the partition shares (see backoff.lua).
local held = #queue .. ':' .. queue .. key

if tonumber(redis.call('HGET', fence, key) or 0) ~= token then
  return 0
end

for i = 5, #ARGV, 2 do
  local id, verdict = ARGV[i], ARGV[i + 1]

  -- Only what this claim owns, and only once: SREM answers both questions at once. An id it was never given
  -- — another key's, or one it invented — removes nothing and is silently ignored, which is also what makes
  -- a retried settle harmless.
  if redis.call('SREM', owned, id) == 1 then
    if redis.call('SREM', replaced, id) == 1 then
      -- Its content was replaced while this claim held it (D6): what the consumer settles is the old content, so
      -- the message is left as it is, the replacement in its place for the next claim, and a nack asks for no
      -- backoff on its account. Only the ownership goes, so the claim still ends once everything it took is
      -- settled.
    elseif verdict == 'ack' then
      -- Acknowledged means gone: out of the order, and its payload and delivery count with it.
      redis.call('LREM', msgs, 0, id)
      redis.call('HDEL', payloads, id)
      redis.call('HDEL', attempts, id)
    elseif retryAfter > 0 then
      -- A nack leaves the message exactly where it is — still in `msgs`, still in producer order — so there
      -- is nothing to put back and nothing to reorder. All it may ask for is that the KEY waits before
      -- anyone works it again. GT so that several nacks in one claim leave the longest wait standing.
      local now = redis.call('TIME')
      now = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
      redis.call('ZADD', delayed, 'GT', now + retryAfter, held)
    end
  end
end

if redis.call('SCARD', owned) > 0 then
  return 1   -- still owed something; the claim, and its token, live on
end

-- Nothing left owed, so the claim is over. Advancing the fence here and nowhere else is what makes the
-- token good for the whole claim and worthless afterwards.
redis.call('HINCRBY', fence, key, 1)
redis.call('ZREM', claimed, key)
redis.call('DEL', replaced)

if redis.call('LLEN', msgs) == 0 then
  return 1   -- nothing left to work; idle is the absence of the key from every structure
end

-- Scored with a fresh number, not the one it had before: the key has just been served, so it goes behind
-- everything that has been waiting. Held back instead when a nack asked for it — then it is accounted for by `delayed`,
-- a producer will not add it either, and backoff.lua is what puts it back once the wait is over. That is how a
-- failing message backs off without spinning.
if redis.call('ZSCORE', delayed, held) == false then
  redis.call('ZADD', ready, redis.call('INCR', sequence), key)
  redis.call('XADD', wake, 'MAXLEN', '~', 1000, '*', 'kind', 'q', 'name', queue, 'key', key)
end

return 1
