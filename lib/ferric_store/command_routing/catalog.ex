defmodule FerricStore.CommandRouting.Catalog do
  @moduledoc false

  @control MapSet.new(~w(
    ACL ASKING AUTH BACKPRESSURE BGREWRITEAOF BGSAVE CLIENT CLUSTER COMMAND CONFIG
    DBSIZE DEBUG DISCARD ECHO EVENT EXEC FLUSHALL FLUSHDB GOAWAY HELLO INFO KEYS
    LASTSAVE LATENCY MONITOR MULTI OPTIONS PING PIPELINE PSUBSCRIBE PUBSUB PUBLISH
    PUNSUBSCRIBE QUIT RANDOMKEY READONLY READWRITE RESET ROLE ROUTE ROUTE_BATCH
    SAVE SCAN SELECT SHARDS SHUTDOWN SLAVEOF SLOWLOG SPUBLISH SSUBSCRIBE STARTUP
    SUBSCRIBE SUBSCRIBE_EVENTS SUNSUBSCRIBE TIME UNSUBSCRIBE UNSUBSCRIBE_EVENTS
    UNWATCH WAIT WAITAOF WATCH WINDOW_UPDATE
  ))

  @all_keys MapSet.new(~w(
    DEL EXISTS MGET PFCOUNT PFMERGE SDIFF SDIFFSTORE SINTER SINTERSTORE SUNION
    SUNIONSTORE TOUCH UNLINK WATCH
  ))

  @pair_keys MapSet.new(~w(MSET MSETNX))

  @counted_keys MapSet.new(~w(
    BLMPOP BZMPOP LMPOP SINTERCARD ZDIFF ZINTER ZINTERCARD ZMPOP ZUNION
  ))

  @dest_counted_keys MapSet.new(~w(
    CMS.MERGE TDIGEST.MERGE ZDIFFSTORE ZINTERSTORE ZUNIONSTORE
  ))

  @two_keys MapSet.new(~w(
    BLMOVE COPY GEOSEARCHSTORE LCS LMOVE RENAME RENAMENX RPOPLPUSH SMOVE ZRANGESTORE
  ))

  @blocking_tail_keys MapSet.new(~w(BLPOP BRPOP BZPOPMIN BZPOPMAX))

  @session_only MapSet.new(~w(
    ASKING AUTH CLIENT DISCARD EXEC HELLO MONITOR MULTI PSUBSCRIBE PUNSUBSCRIBE
    QUIT READONLY READWRITE RESET SELECT SSUBSCRIBE SUBSCRIBE SUNSUBSCRIBE
    UNSUBSCRIBE UNWATCH WATCH
  ))

  @pipeline_forbidden MapSet.union(
                        @session_only,
                        MapSet.new(~w(
                          BACKPRESSURE BLMOVE BLMPOP BLPOP BRPOP BRPOPLPUSH BZMPOP BZPOPMAX
                          BZPOPMIN EVENT GOAWAY OPTIONS PIPELINE ROUTE ROUTE_BATCH SHARDS
                          STARTUP SUBSCRIBE_EVENTS UNSUBSCRIBE_EVENTS WAIT WAITAOF WINDOW_UPDATE
                          XREAD XREADGROUP
                        ))
                      )

  @first_key MapSet.new(~w(
    APPEND BF.ADD BF.CARD BF.EXISTS BF.INFO BF.INSERT BF.MADD BF.MEXISTS BF.RESERVE
    BITCOUNT BITFIELD BITFIELD_RO BITPOS CF.ADD CF.ADDNX CF.COUNT CF.DEL CF.EXISTS
    CF.INFO CF.INSERT CF.INSERTNX CF.MEXISTS CF.RESERVE CMS.INCRBY CMS.INFO
    CMS.INITBYDIM CMS.INITBYPROB CMS.QUERY DECR DECRBY EXPIRE EXPIREAT EXPIRETIME
    GEOADD GEODIST GEOHASH GEOPOS GEOSEARCH GET GETBIT GETDEL GETEX GETRANGE GETSET
    HDEL HEXISTS HEXPIRE HEXPIREAT HEXPIRETIME HGET HGETALL HGETDEL HGETEX HINCRBY
    HINCRBYFLOAT HKEYS HLEN HMGET HMSET HPERSIST HPEXPIRE HPEXPIREAT HPEXPIRETIME
    HPTTL HRANDFIELD HSCAN HSET HSETEX HSETNX HSTRLEN HTTL HVALS INCR INCRBY
    INCRBYFLOAT LINDEX LINSERT LLEN LPOP LPOS LPUSH LPUSHX LRANGE LREM LSET LTRIM
    PERSIST PEXPIRE PEXPIREAT PEXPIRETIME PFADD PSETEX PTTL RPOP RPUSH RPUSHX SADD
    SCARD SET SETBIT SETEX SETNX SETRANGE SISMEMBER SMEMBERS SMISMEMBER SORT_RO SPOP
    SRANDMEMBER SREM SSCAN STRLEN TDIGEST.ADD TDIGEST.BYRANK TDIGEST.BYREVRANK
    TDIGEST.CDF TDIGEST.CREATE TDIGEST.INFO TDIGEST.MAX TDIGEST.MIN TDIGEST.QUANTILE
    TDIGEST.RANK TDIGEST.RESET TDIGEST.REVRANK TDIGEST.TRIMMED_MEAN TOPK.ADD
    TOPK.COUNT TOPK.INCRBY TOPK.INFO TOPK.LIST TOPK.QUERY TOPK.RESERVE TTL TYPE
    XACK XADD XAUTOCLAIM XCLAIM XDEL XLEN XPENDING XRANGE XREVRANGE XSETID XTRIM
    ZADD ZCARD ZCOUNT ZINCRBY ZLEXCOUNT ZMSCORE ZPOPMAX ZPOPMIN ZRANDMEMBER ZRANGE
    ZRANGEBYLEX ZRANGEBYSCORE ZRANK ZREM ZREMRANGEBYLEX ZREMRANGEBYRANK
    ZREMRANGEBYSCORE ZREVRANGE ZREVRANGEBYLEX ZREVRANGEBYSCORE ZREVRANK ZSCAN ZSCORE
  ))

  def control?(cmd), do: MapSet.member?(@control, cmd)
  def all_keys?(cmd), do: MapSet.member?(@all_keys, cmd)
  def pair_keys?(cmd), do: MapSet.member?(@pair_keys, cmd)
  def counted_keys?(cmd), do: MapSet.member?(@counted_keys, cmd)
  def dest_counted_keys?(cmd), do: MapSet.member?(@dest_counted_keys, cmd)
  def two_keys?(cmd), do: MapSet.member?(@two_keys, cmd)
  def blocking_tail_keys?(cmd), do: MapSet.member?(@blocking_tail_keys, cmd)
  def first_key?(cmd), do: MapSet.member?(@first_key, cmd)
  def session_only?(cmd), do: MapSet.member?(@session_only, cmd)
  def pipeline_forbidden?(cmd), do: MapSet.member?(@pipeline_forbidden, cmd)

  def sort_keys([]), do: []
  def sort_keys([key | rest]), do: [key | scan_sort_store(rest, [])]

  def stream_keys(args) do
    case Enum.split_while(args, &(normalize_token(&1) != "STREAMS")) do
      {_before, ["STREAMS" | tail]} when tail != [] and rem(length(tail), 2) == 0 ->
        Enum.take(tail, div(length(tail), 2))

      _other ->
        []
    end
  end

  defp scan_sort_store([], acc), do: Enum.reverse(acc)

  defp scan_sort_store([token, value | rest], acc) do
    case normalize_token(token) do
      "STORE" -> scan_sort_store(rest, [value | acc])
      opt when opt in ["BY", "GET"] -> scan_sort_store(rest, acc)
      "LIMIT" -> scan_sort_store(Enum.drop(rest, 1), acc)
      _other -> scan_sort_store([value | rest], acc)
    end
  end

  defp scan_sort_store([_last], acc), do: Enum.reverse(acc)

  defp normalize_token(val) when is_binary(val), do: String.upcase(val)
  defp normalize_token(_val), do: nil
end
