defmodule FerricStore.EmbeddedNodeTest do
  use ExUnit.Case, async: true

  alias FerricStore.EmbeddedNode

  test "validates embedded options cleanly without crashing caller" do
    assert {:error, {:invalid_embedded_option, :data_dir, nil}} = EmbeddedNode.start_link([])

    assert {:error, {:invalid_embedded_option, :max_in_flight_bytes, 0}} =
             EmbeddedNode.start_link(
               data_dir: "/tmp/fs-emb-test",
               binary_path: "/bin/true",
               max_in_flight_bytes: 0
             )

    assert {:error, {:invalid_embedded_option, :max_in_flight_bytes, 0x1_0000_0000}} =
             EmbeddedNode.start_link(
               data_dir: "/tmp/fs-emb-test",
               binary_path: "/bin/true",
               max_in_flight_bytes: 0x1_0000_0000
             )

    assert {:ok, "/custom/ferricstore2"} = EmbeddedNode.binary_path("/custom/ferricstore2")
  end

  test "spawns binary with default 64 MiB in-flight cap, client-clock false, and stops on stdin EOF" do
    tmp = Path.join(System.tmp_dir!(), "fs-emb-unit-#{System.unique_integer([:positive])}")
    File.mkdir_p!(tmp)
    on_exit(fn -> File.rm_rf(tmp) end)

    args_file = Path.join(tmp, "args.txt")
    env_file = Path.join(tmp, "env.txt")
    script = Path.join(tmp, "fake-node.sh")

    File.write!(script, """
    #!/bin/sh
    printf '%s\n' "$@" > "#{args_file}"
    printf '%s\n' "$FERRICSTORE_STOP_WITH_STDIN" > "#{env_file}"
    echo "READY port=45678 shards=2"
    cat >/dev/null
    exit 0
    """)

    File.chmod!(script, 0o755)

    {:ok, node} =
      EmbeddedNode.start_link(
        data_dir: Path.join(tmp, "data"),
        binary_path: script,
        node_args: ["--shards", "2"]
      )

    assert EmbeddedNode.port(node) == 45_678
    assert EmbeddedNode.url(node) == "ferric://127.0.0.1:45678"
    assert is_integer(EmbeddedNode.os_pid(node))

    args = args_file |> File.read!() |> String.split("\n", trim: true)
    assert "--host" in args
    assert "127.0.0.1" in args
    assert "--port" in args
    assert "0" in args
    assert "--client-clock" in args
    assert "false" in args
    assert "--max-node-inbound-bytes" in args
    assert "67108864" in args
    assert Enum.take(args, -2) == ["--shards", "2"]
    assert String.trim(File.read!(env_file)) == "true"

    assert :ok = EmbeddedNode.stop(node)
    assert :ok = EmbeddedNode.stop(node)
  end

  test "FerricStore.Embedded.url/1 rejects supervisors without an embedded node" do
    sup =
      start_supervised!(%{
        id: :non_embedded_sup,
        start: {Supervisor, :start_link, [[], [strategy: :one_for_one]]},
        type: :supervisor
      })

    assert_raise ArgumentError, ~r/does not supervise an embedded node/, fn ->
      FerricStore.Embedded.url(sup)
    end
  end
end
