defmodule FerricStore.PubSubTest do
  use ExUnit.Case, async: true

  alias FerricStore.Codec.JSON
  alias FerricStore.Protocol.Opcodes
  alias FerricStore.PubSub
  alias FerricStore.PubSub.{Message, Session}
  alias FerricStore.Test.NativeServer

  @command_exec Opcodes.command_exec()
  @hello Opcodes.hello()

  test "decodes message, pmessage, and sharded smessage frames" do
    assert {:ok, %Message{kind: :message, channel: "c1", pattern: nil, payload: "hi"}} =
             Message.decode(["message", "c1", "hi"])

    assert {:ok, %Message{kind: :smessage, channel: "sc1", pattern: nil, payload: "shard-hi"}} =
             Message.decode(["smessage", "sc1", "shard-hi"])

    assert {:ok, %Message{kind: :pmessage, pattern: "c*", channel: "c1", payload: "p-hi"}} =
             Message.decode(["pmessage", "c*", "c1", "p-hi"])

    assert {:ok, %Message{kind: :smessage, channel: "sc1", payload: %{"n" => 1}}} =
             Message.decode(
               %{"kind" => "smessage", "channel" => "sc1", "payload" => ~s({"n":1})},
               JSON
             )

    assert :ignore = Message.decode(%{"event" => "TOPOLOGY_CHANGED"})
  end

  # Frames as FerricStore 0.12.19 sends them: a PUBSUB_MESSAGE event whose
  # payload holds the message.
  test "decodes the server's PUBSUB_MESSAGE event frames" do
    assert {:ok, %Message{kind: :message, channel: "ch1", pattern: nil, payload: "hello"}} =
             Message.decode(%{
               "at_ms" => 1_796_939_995_653,
               "event" => "PUBSUB_MESSAGE",
               "payload" => %{"channel" => "ch1", "kind" => "message", "message" => "hello"}
             })

    assert {:ok, %Message{kind: :smessage, channel: "sch1", payload: "shard-hi"}} =
             Message.decode(%{
               "at_ms" => 1_796_939_995_659,
               "event" => "PUBSUB_MESSAGE",
               "payload" => %{"channel" => "sch1", "kind" => "smessage", "message" => "shard-hi"}
             })

    assert {:ok,
            %Message{kind: :pmessage, pattern: "pat*", channel: "pattern-x", payload: %{"n" => 1}}} =
             Message.decode(
               %{
                 "at_ms" => 1_796_940_003_776,
                 "event" => "PUBSUB_MESSAGE",
                 "payload" => %{
                   "channel" => "pattern-x",
                   "kind" => "pmessage",
                   "message" => ~s({"n":1}),
                   "pattern" => "pat*"
                 }
               },
               JSON
             )
  end

  test "session receives smessage and sends SUNSUBSCRIBE only when ssubscribe was used" do
    {:ok, server} =
      NativeServer.start_link(
        owner: self(),
        response_fun: fn request ->
          case request.opcode do
            @hello ->
              NativeServer.startup_payload()

            @command_exec ->
              cmd = request.payload["command"]
              [String.downcase(cmd), "ok", 1]

            _other ->
              "OK"
          end
        end
      )

    on_exit(fn -> if Process.alive?(server), do: GenServer.stop(server) end)
    port = NativeServer.port(server)

    # 1. Session using SSUBSCRIBE receives smessage and sends SUNSUBSCRIBE on close
    {:ok, session} = PubSub.open_session("ferric://127.0.0.1:#{port}")
    assert {:ok, _reply} = Session.ssubscribe(session, "shard-ch")
    [:ok] = NativeServer.send_event(server, ["smessage", "shard-ch", "hello-shard"], force: true)

    assert {:ok, %Message{kind: :smessage, channel: "shard-ch", payload: "hello-shard"}} =
             Session.recv(session, 1_000)

    :ok = Session.close(session)

    assert_receive {:native_server_request,
                    %{
                      opcode: @command_exec,
                      payload: %{"command" => "SUNSUBSCRIBE", "args" => []}
                    }},
                   1_000

    # 2. Session using only SUBSCRIBE never sends SUNSUBSCRIBE on close
    {:ok, plain} = PubSub.open_session("ferric://127.0.0.1:#{port}")
    assert {:ok, _reply} = Session.subscribe(plain, "plain-ch")
    :ok = Session.close(plain)

    assert_receive {:native_server_request,
                    %{opcode: @command_exec, payload: %{"command" => "UNSUBSCRIBE", "args" => []}}},
                   1_000

    refute_receive {:native_server_request,
                    %{opcode: @command_exec, payload: %{"command" => "SUNSUBSCRIBE"}}},
                   100
  end

  for {how, reason} <- [crashes: :kill, "is shut down": :shutdown] do
    test "the connection of a session ends when the process that opened it #{how}" do
      {:ok, server} = NativeServer.start_link(owner: self())
      port = NativeServer.port(server)
      test = self()

      owner =
        spawn(fn ->
          {:ok, session} = PubSub.open_session("ferric://127.0.0.1:#{port}")
          send(test, {:opened, session})
          Process.sleep(:infinity)
        end)

      assert_receive {:opened, _session}, 2_000
      Process.exit(owner, unquote(reason))
      assert_receive {:native_server_disconnected, _connection, _reason}, 2_000
    end
  end
end
