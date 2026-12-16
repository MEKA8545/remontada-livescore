package cache

const restoreLua = `
local function newer(a,b)
 if #a ~= #b then return #a > #b end
 return a > b
end
local function checktype(k,t)
 local kind=redis.call('TYPE',k).ok
 if kind~='none' and kind~=t then error('WRONGTYPE '..k) end
end
checktype(KEYS[1],'hash');checktype(KEYS[2],'zset');checktype(KEYS[3],'set');checktype(KEYS[4],'set');checktype(KEYS[5],'set')
local exists=redis.call('EXISTS',KEYS[1])==1
if exists then
 local ready=redis.call('HGET',KEYS[1],'_timeline_ready')
 if ready=='1' then
  local n=tonumber(redis.call('HGET',KEYS[1],'_timeline_count'))
  if n and redis.call('SCARD',KEYS[3])==n and redis.call('ZCARD',KEYS[2])==n then return 0 end
  return 3 -- do not overwrite a potentially newer, damaged state
 end
 if ARGV[15]~='1' then return 0 end
 local last=redis.call('HGET',KEYS[1],'last_seq');local stat=redis.call('HGET',KEYS[1],'status_seq')
 if not last or not stat or newer(last,ARGV[8]) or newer(stat,ARGV[9]) then return 3 end
 for i,f in ipairs({'yh','rh','ya','ra'}) do
  local n=tonumber(redis.call('HGET',KEYS[1],f));if not n or n>tonumber(ARGV[9+i]) then return 3 end
 end
end
-- Refuse orphaned metadata; recovery must be coordinated before removing it.
if not exists and redis.call('EXISTS',KEYS[2],KEYS[3])>0 then return 3 end
local t=redis.call('TIME');local now=tonumber(t[1])*1000+math.floor(tonumber(t[2])/1000)
local deadline=tonumber(ARGV[16])
if ARGV[7]=='FINISHED' and deadline<=now then
 if exists then redis.call('DEL',KEYS[1],KEYS[2],KEYS[3]) end
 redis.call('SADD',KEYS[4],ARGV[1]);redis.call('SREM',KEYS[5],ARGV[1]);return 2
end
redis.call('DEL',KEYS[1],KEYS[2],KEYS[3])
redis.call('HSET',KEYS[1],'home_team',ARGV[2],'away_team',ARGV[3],'start_time',ARGV[4],
 'score',ARGV[5],'minute',ARGV[6],'status',ARGV[7],'last_seq',ARGV[8],'status_seq',ARGV[9],
 'yh',ARGV[10],'rh',ARGV[11],'ya',ARGV[12],'ra',ARGV[13],'updated_at',ARGV[14],
 '_timeline_ready',ARGV[15],'_expires_at_ms',ARGV[16],'_timeline_count',ARGV[17])
for i=1,tonumber(ARGV[17]) do
 local j=18+(i-1)*2
 redis.call('SADD',KEYS[3],ARGV[j]);redis.call('ZADD',KEYS[2],0,ARGV[j+1])
end
redis.call('SADD',KEYS[4],ARGV[1])
if ARGV[7]=='LIVE' or ARGV[7]=='HALF_TIME' then redis.call('SADD',KEYS[5],ARGV[1]) else redis.call('SREM',KEYS[5],ARGV[1]) end
if ARGV[7]=='FINISHED' then for i=1,3 do redis.call('PEXPIREAT',KEYS[i],ARGV[16]) end end
return 1
`
