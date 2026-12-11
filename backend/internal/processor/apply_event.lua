-- KEYS: hash, timeline zset, seen set, all IDs set, live IDs set.
-- ARGV: match ID, type, seq, score, minute, event ID, team, reason,
--       JSON timeline member, server timestamp, new status (or empty).
-- Compare decimal strings, not Lua doubles, to preserve int64 ordering.
local function newer(a,b)
 if #a ~= #b then return #a > #b end
 return a > b
end
local function checktype(k,t)
 local kind=redis.call('TYPE',k).ok
 if kind~='none' and kind~=t then error('WRONGTYPE '..k) end
end
checktype(KEYS[1],'hash');checktype(KEYS[2],'zset');checktype(KEYS[3],'set');checktype(KEYS[4],'set');checktype(KEYS[5],'set')
if redis.call('EXISTS',KEYS[1])==0 then return {0,0,0,0,{}} end
if redis.call('HGET',KEYS[1],'_timeline_ready')~='1' then return {3,0,0,0,{}} end
local last=redis.call('HGET',KEYS[1],'last_seq')
local status_seq=redis.call('HGET',KEYS[1],'status_seq')
local status=redis.call('HGET',KEYS[1],'status')
local updated=redis.call('HGET',KEYS[1],'updated_at')
local deadline=redis.call('HGET',KEYS[1],'_expires_at_ms')
local function decimal(s) return s and string.match(s,'^%d+$') and (#s==1 or string.sub(s,1,1)~='0') end
if not decimal(last) or not decimal(status_seq) or not decimal(deadline) or not updated or not status then error('corrupt match metadata') end
if status~='LIVE' and status~='HALF_TIME' and status~='SCHEDULED' and status~='FINISHED' then error('corrupt status') end
if status=='FINISHED' and tonumber(deadline)<=0 then error('missing finished deadline') end
-- Preflight every numeric counter before any writes; Redis Lua does not rollback.
for _,f in ipairs({'yh','rh','ya','ra'}) do
 local v=redis.call('HGET',KEYS[1],f)
 if not decimal(v) or #v>15 then error('invalid card count '..f) end
end
local count=redis.call('HGET',KEYS[1],'_timeline_count')
if not decimal(count) or redis.call('SCARD',KEYS[3])~=tonumber(count) or redis.call('ZCARD',KEYS[2])~=tonumber(count) then return {3,0,0,0,{}} end
local timeline=ARGV[2]~='SCORE_UPDATE'
if timeline and redis.call('SISMEMBER',KEYS[3],ARGV[6])==1 then return {2,0,0,0,redis.call('HGETALL',KEYS[1])} end
local score_new=newer(ARGV[3],last)
local status_new=ARGV[11]~='' and newer(ARGV[3],status_seq)
local card=ARGV[2]=='YELLOW_CARD' or ARGV[2]=='RED_CARD'
local changed=score_new or status_new or card
local t=redis.call('TIME');local now=tonumber(t[1])*1000+math.floor(tonumber(t[2])/1000)
if score_new then redis.call('HSET',KEYS[1],'score',ARGV[4],'minute',ARGV[5],'last_seq',ARGV[3]) end
if status_new then
 if ARGV[11]=='FINISHED' and status~='FINISHED' then deadline=string.format('%.0f',now+86400000) end
 if ARGV[11]~='FINISHED' then deadline='0' end
 status=ARGV[11];redis.call('HSET',KEYS[1],'status',status,'status_seq',ARGV[3],'_expires_at_ms',deadline)
end
if timeline then
 redis.call('SADD',KEYS[3],ARGV[6]);redis.call('ZADD',KEYS[2],0,ARGV[9]);redis.call('HINCRBY',KEYS[1],'_timeline_count',1)
 if card then
  local suffix='h';if ARGV[7]=='away' then suffix='a' end
  if ARGV[2]=='YELLOW_CARD' or ARGV[8]=='SECOND_YELLOW' then redis.call('HINCRBY',KEYS[1],'y'..suffix,1) end
  if ARGV[2]=='RED_CARD' then redis.call('HINCRBY',KEYS[1],'r'..suffix,1) end
 end
end
if (changed or timeline) and ARGV[10]>updated then redis.call('HSET',KEYS[1],'updated_at',ARGV[10]) end
redis.call('SADD',KEYS[4],ARGV[1])
if status=='LIVE' or status=='HALF_TIME' then redis.call('SADD',KEYS[5],ARGV[1]) else redis.call('SREM',KEYS[5],ARGV[1]) end
if status=='FINISHED' then
 for i=1,3 do redis.call('PEXPIREAT',KEYS[i],deadline) end
elseif status_new then
 for i=1,3 do redis.call('PERSIST',KEYS[i]) end
end
local stale=0;if not score_new and not status_new and not timeline then stale=1 end
return {1,stale,timeline and 1 or 0,changed and 1 or 0,redis.call('HGETALL',KEYS[1])}
