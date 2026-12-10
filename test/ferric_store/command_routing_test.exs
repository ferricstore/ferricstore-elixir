defmodule FerricStore.CommandRoutingTest do
  use ExUnit.Case, async: true

  alias FerricStore.CommandRouting

  test "routes sorted-set algebra commands by their actual keys" do
    assert ["a", "b"] = CommandRouting.route_keys("ZUNION", ["2", "a", "b", "WITHSCORES"])
    assert ["a", "b"] = CommandRouting.route_keys("ZINTER", [2, "a", "b", "AGGREGATE", "MAX"])
    assert ["a", "b"] = CommandRouting.route_keys("ZDIFF", ["2", "a", "b"])
    assert ["a", "b"] = CommandRouting.route_keys("ZINTERCARD", ["2", "a", "b", "LIMIT", "5"])
    assert ["dst", "a", "b"] = CommandRouting.route_keys("ZUNIONSTORE", ["dst", "2", "a", "b"])
    assert ["dst", "a", "b"] = CommandRouting.route_keys("ZINTERSTORE", ["dst", "2", "a", "b"])
    assert ["dst", "a", "b"] = CommandRouting.route_keys("ZDIFFSTORE", ["dst", "2", "a", "b"])
    assert ["dst", "src"] = CommandRouting.route_keys("ZRANGESTORE", ["dst", "src", "0", "10"])
  end

  test "routes sorted-set lex, remrange, and ZMPOP commands" do
    for cmd <-
          ~w(ZRANGEBYLEX ZREVRANGEBYLEX ZLEXCOUNT ZREMRANGEBYRANK ZREMRANGEBYSCORE ZREMRANGEBYLEX) do
      assert ["zkey"] = CommandRouting.route_keys(cmd, ["zkey", "-", "+"])
    end

    assert ["z1", "z2"] =
             CommandRouting.route_keys("ZMPOP", ["2", "z1", "z2", "MIN", "COUNT", "3"])
  end

  test "routes and classifies blocking sorted-set pops BZPOPMIN, BZPOPMAX, and BZMPOP" do
    assert ["z1", "z2"] = CommandRouting.route_keys("BZPOPMIN", ["z1", "z2", "5"])
    assert ["z1", "z2"] = CommandRouting.route_keys("BZPOPMAX", ["z1", "z2", "0"])
    assert ["z1", "z2"] = CommandRouting.route_keys("BZMPOP", ["0", "2", "z1", "z2", "MIN"])

    for cmd <- ~w(BZPOPMIN BZPOPMAX BZMPOP) do
      assert CommandRouting.pipeline_forbidden?(cmd)
    end

    assert CommandRouting.blocks_forever?("BZPOPMIN", ["z1", "0"])
    refute CommandRouting.blocks_forever?("BZPOPMIN", ["z1", "5"])
    assert CommandRouting.blocks_forever?("BZPOPMAX", ["z1", 0])
    assert CommandRouting.blocks_forever?("BZMPOP", ["0", "1", "z1", "MAX"])
    refute CommandRouting.blocks_forever?("BZMPOP", ["2.5", "1", "z1", "MAX"])
  end

  test "routes stream consumer-group commands by stream key" do
    assert ["s1"] = CommandRouting.route_keys("XPENDING", ["s1", "grp"])
    assert ["s1"] = CommandRouting.route_keys("XCLAIM", ["s1", "grp", "c1", "1000", "1-0"])
    assert ["s1"] = CommandRouting.route_keys("XAUTOCLAIM", ["s1", "grp", "c1", "1000", "0-0"])
    assert ["s1"] = CommandRouting.route_keys("XSETID", ["s1", "10-0"])
    assert ["s1"] = CommandRouting.route_keys("XGROUP", ["DESTROY", "s1", "grp"])
    assert ["s1"] = CommandRouting.route_keys("XINFO", ["GROUPS", "s1"])
  end

  test "routes Redis survey commands including SORT STORE option scanning" do
    assert ["k1", "k2", "k3"] = CommandRouting.route_keys("TOUCH", ["k1", "k2", "k3"])
    assert ["l1", "l2"] = CommandRouting.route_keys("LMPOP", ["2", "l1", "l2", "LEFT"])
    assert ["k1", "k2"] = CommandRouting.route_keys("LCS", ["k1", "k2", "LEN"])
    assert [] = CommandRouting.route_keys("TIME", [])
    assert [] = CommandRouting.route_keys("LATENCY", ["LATEST"])

    assert ["src"] =
             CommandRouting.route_keys("SORT", [
               "src",
               "BY",
               "weight_*",
               "LIMIT",
               "0",
               "10",
               "GET",
               "obj_*"
             ])

    assert ["src", "dst"] =
             CommandRouting.route_keys("SORT", [
               "src",
               "BY",
               "STORE",
               "LIMIT",
               "0",
               "10",
               "GET",
               "STORE",
               "STORE",
               "dst"
             ])

    for cmd <-
          ~w(HMSET SORT_RO BITFIELD BITFIELD_RO HEXPIREAT HPEXPIREAT HPEXPIRETIME BF.INSERT CF.INSERT CF.INSERTNX) do
      assert ["k1"] = CommandRouting.route_keys(cmd, ["k1", "arg1", "arg2"])
    end
  end

  test "classifies sharded Pub/Sub commands and enforces single-slot routing" do
    assert [] = CommandRouting.route_keys("SPUBLISH", ["chan", "msg"])
    assert [] = CommandRouting.route_keys("SSUBSCRIBE", ["chan"])
    assert [] = CommandRouting.route_keys("SUNSUBSCRIBE", ["chan"])
    assert CommandRouting.session_only?("SSUBSCRIBE")
    assert CommandRouting.session_only?("SUNSUBSCRIBE")
    assert CommandRouting.pipeline_forbidden?("SSUBSCRIBE")
    assert CommandRouting.pipeline_forbidden?("SUNSUBSCRIBE")
    refute CommandRouting.session_only?("SPUBLISH")

    assert {:ok, "{tag}:a"} =
             CommandRouting.single_route_key("ZUNION", ["2", "{tag}:a", "{tag}:b"])

    assert :none = CommandRouting.single_route_key("ZUNION", ["2", "alpha", "beta"])
  end
end
