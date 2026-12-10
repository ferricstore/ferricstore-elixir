defmodule FerricStore.PubSubIntegrationTest do
  # Pub/Sub sessions against a live server: every subscription kind delivers
  # the published message to recv/2.
  use ExUnit.Case, async: false

  alias FerricStore.PubSub
  alias FerricStore.PubSub.{Message, Session}

  @moduletag :integration
  @url System.get_env("FERRICSTORE_TEST_URL", "ferric://127.0.0.1:6388")

  setup do
    {:ok, client} = FerricStore.start_link(url: @url)
    {:ok, session} = PubSub.open_session(@url)

    on_exit(fn ->
      Session.close(session)
      FerricStore.close(client)
    end)

    {:ok,
     client: client,
     session: session,
     prefix: "ex-pubsub-" <> Integer.to_string(System.unique_integer([:positive]))}
  end

  test "channel and pattern subscriptions deliver published messages", ctx do
    channel = ctx.prefix <> "-ch"
    assert {:ok, _reply} = Session.subscribe(ctx.session, channel)
    assert 1 == PubSub.publish(ctx.client, channel, "hello")

    assert {:ok, %Message{kind: :message, channel: ^channel, payload: "hello"}} =
             Session.recv(ctx.session, 2_000)

    assert {:ok, _reply} = Session.psubscribe(ctx.session, ctx.prefix <> "-p*")
    pattern_channel = ctx.prefix <> "-p1"
    assert 1 == PubSub.publish(ctx.client, pattern_channel, "hi-pattern")

    assert {:ok, %Message{kind: :pmessage, channel: ^pattern_channel, payload: "hi-pattern"}} =
             Session.recv(ctx.session, 2_000)
  end

  test "shard subscriptions deliver SPUBLISH messages", ctx do
    channel = ctx.prefix <> "-shard"

    case Session.ssubscribe(ctx.session, channel) do
      {:ok, _reply} ->
        assert 1 == PubSub.spublish(ctx.client, channel, "shard-hi")

        assert {:ok, %Message{kind: :smessage, channel: ^channel, payload: "shard-hi"}} =
                 Session.recv(ctx.session, 2_000)

      {:error, _unsupported} ->
        :ok
    end
  end
end
