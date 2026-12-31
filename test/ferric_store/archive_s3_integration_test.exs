defmodule FerricStore.ArchiveS3IntegrationTest do
  # Full live S3 Flow Archive integration test (ADR-068) against ferricstore2 v0.2.18
  # and live isolated MinIO (http://127.0.0.1:55934, bucket sdk-elixir).
  #
  # Run with:
  #   FERRICSTORE_BINARY=... mix test --only archive_s3
  use ExUnit.Case, async: false

  alias FerricStore.{Codec, Error, Flow, SDK}
  alias FerricStore.Flow.{Archive, PolicySnapshot}

  @moduletag :archive_s3
  @moduletag timeout: 120_000

  @minio_endpoint System.get_env("AWS_ENDPOINT_URL", "http://127.0.0.1:55934")
  @archive_base_url System.get_env("FERRICSTORE_ARCHIVE_URL", "s3://sdk-elixir/test")

  setup_all do
    bin = resolve_binary!()
    run_id = "#{System.os_time()}-#{System.unique_integer([:positive])}"
    work_dir = Path.join(System.tmp_dir!(), "ferricstore-elixir-archive-s3-#{run_id}")
    data_dir = Path.join(work_dir, "data")
    tls_dir = Path.join(work_dir, "tls")
    File.mkdir_p!(data_dir)
    File.mkdir_p!(tls_dir)
    {cert_file, key_file} = generate_tls_cert!(tls_dir)

    archive_url = "#{String.trim_trailing(@archive_base_url, "/")}/#{run_id}"

    env = [
      {~c"AWS_ENDPOINT_URL", String.to_charlist(@minio_endpoint)},
      {~c"AWS_ALLOW_HTTP", ~c"true"},
      {~c"AWS_REGION", String.to_charlist(System.get_env("AWS_REGION", "us-east-1"))},
      {~c"AWS_ACCESS_KEY_ID",
       String.to_charlist(System.get_env("AWS_ACCESS_KEY_ID", "minioadmin"))},
      {~c"AWS_SECRET_ACCESS_KEY",
       String.to_charlist(System.get_env("AWS_SECRET_ACCESS_KEY", "minioadmin"))},
      {~c"FERRICSTORE_ARCHIVE_URL", String.to_charlist(archive_url)},
      {~c"FERRICSTORE_ARCHIVE_CLASSES", ~c"audit"},
      {~c"FERRICSTORE_ARCHIVE_MAX_WAIT_MS", ~c"1000"}
    ]

    args = [
      "--data-dir",
      data_dir,
      "--host",
      "127.0.0.1",
      "--port",
      "0",
      "--http-enabled",
      "true",
      "--http-bind",
      "127.0.0.1",
      "--http-port",
      "0",
      "--http-tls-enabled",
      "true",
      "--http-tls-cert-file",
      cert_file,
      "--http-tls-key-file",
      key_file
    ]

    port =
      Port.open({:spawn_executable, bin}, [
        :binary,
        :stderr_to_stdout,
        :exit_status,
        {:args, args},
        {:env, env}
      ])

    {native_port, http_port} = await_ready!(port, "")
    os_pid = Port.info(port, :os_pid)

    on_exit(fn ->
      stop_server(port, os_pid)
      File.rm_rf!(work_dir)
    end)

    %{
      native_url: "ferric://127.0.0.1:#{native_port}",
      http_url: "https://127.0.0.1:#{http_port}"
    }
  end

  test "full S3 archive lifecycle over native TCP and HTTP against live MinIO", %{
    native_url: native_url,
    http_url: http_url
  } do
    {:ok, client} = FerricStore.start_link(url: native_url)

    {:ok, http_client} =
      FerricStore.start_link(url: http_url, username: "default", password: "", http2: false)

    on_exit(fn ->
      FerricStore.close(client)
      FerricStore.close(http_client)
    end)

    # 1. Policy :archive (typed map, text with retention, clear with :none, unknown class refusal)
    type = "invoice-#{System.unique_integer([:positive])}"
    type2 = "temp-#{System.unique_integer([:positive])}"

    assert %PolicySnapshot{archive: "audit"} =
             Flow.policy_set(client, type, archive: "audit", retention: [ttl_ms: 1])

    assert %PolicySnapshot{archive: "audit"} = Flow.policy_get(client, type)

    assert %PolicySnapshot{archive: "audit"} = Flow.policy_set(client, type2, archive: "audit")
    assert %PolicySnapshot{archive: nil} = Flow.policy_set(client, type2, archive: :none)
    assert %PolicySnapshot{archive: nil} = Flow.policy_get(client, type2)

    assert {:error, %Error{message: msg}} =
             Flow.policy_set(client, type2, archive: "nonexistent")

    assert msg =~ "no archive class"

    # 2. Create & complete 3 JSON Flows in "acme" and 1 in "other" with 1ms retention
    for i <- 1..3 do
      id = "inv-#{i}"

      assert {:ok, "OK"} =
               SDK.Flow.run_steps_many(client, %{
                 type: type,
                 worker: "billing",
                 states: ["draft", "sent"],
                 payload: Jason.encode!(%{"invoice" => i, "books" => i * 2}),
                 result: Jason.encode!(%{"paid" => true, "seq" => i}),
                 retention_ttl_ms: 1,
                 items: [%{id: id, partition_key: "acme"}]
               })
    end

    assert {:ok, "OK"} =
             SDK.Flow.run_steps_many(client, %{
               type: type,
               worker: "billing",
               states: ["draft"],
               payload: Jason.encode!(%{"other" => true}),
               result: Jason.encode!(%{"ok" => true}),
               retention_ttl_ms: 1,
               items: [%{id: "inv-other", partition_key: "other"}]
             })

    # 3. Wait for archiver to upload pack to MinIO and expire hot Flows
    eventually(
      fn ->
        assert nil == Flow.get(client, "inv-1", partition_key: "acme")
        assert nil == Flow.get(client, "inv-2", partition_key: "acme")
        assert nil == Flow.get(client, "inv-3", partition_key: "acme")
        assert nil == Flow.get(client, "inv-other", partition_key: "other")

        {:ok, status} = Archive.status(client, objects: true)
        assert status.configured == true
        assert status.last_error == nil
        assert [%{class: "audit", packs: packs, flows: flows, waiting: 0}] = status.classes
        assert packs >= 1
        assert flows >= 4
        assert is_list(status.objects) and length(status.objects) >= 2
      end,
      20_000
    )

    # 4. Flow.get MUST NEVER fall back to archive
    assert nil == Flow.get(client, "inv-1", partition_key: "acme")

    # 5. Archive.get with codec, history, max_bytes, and missing id (nil)
    assert {:ok, archived} =
             Archive.get(client, "inv-1",
               partition_key: "acme",
               history: 5,
               codec: Codec.JSON
             )

    assert archived["id"] == "inv-1"
    assert archived["state"] == "completed"
    assert archived["payload"] == %{"invoice" => 1, "books" => 2}
    assert archived["result"] == %{"paid" => true, "seq" => 1}
    assert is_list(archived["history"]) and archived["history"] != []
    assert archived["archive"]["class"] == "audit"
    assert is_binary(archived["archive"]["pack"])
    assert archived["archive"]["unreadable"] == []

    assert {:ok, nil} == Archive.get(client, "inv-never-existed", partition_key: "acme")

    # Verify HTTP transport reads the exact same archived Flow!
    assert {:ok, http_archived} =
             Archive.get(http_client, "inv-1",
               partition_key: "acme",
               history: 2,
               codec: Codec.JSON
             )

    assert http_archived["payload"] == %{"invoice" => 1, "books" => 2}

    # 6. Archive.list pagination + Archive.stream deduplication (both native & HTTP)
    assert {:ok, %{flows: [first], cursor: cursor}} =
             Archive.list(client, type, partition_key: "acme", limit: 1)

    assert first.partition_key == "acme"
    assert is_binary(cursor)

    streamed =
      client
      |> Archive.stream(type, partition_key: "acme", limit: 1)
      |> Enum.to_list()

    assert Enum.sort(Enum.map(streamed, & &1.id)) == ["inv-1", "inv-2", "inv-3"]

    http_streamed =
      http_client
      |> Archive.stream(type, partition_key: "acme", limit: 2)
      |> Enum.to_list()

    assert Enum.sort(Enum.map(http_streamed, & &1.id)) == ["inv-1", "inv-2", "inv-3"]

    # 7. Archive.restore brings Flow back to live node + classifies already_exists / not_found
    assert {:ok, restored} =
             Archive.restore(client, "inv-2",
               partition_key: "acme",
               retention_ttl_ms: 60_000,
               codec: Codec.JSON
             )

    assert restored["id"] == "inv-2"
    assert restored["state"] == "completed"
    assert restored["archive"]["class"] == "audit"
    assert is_binary(restored["archive"]["pack"])
    assert is_integer(restored["terminal_retention_until_ms"])

    # Now live Flow.get finds inv-2 again with its restored payload, result, and history!
    live =
      Flow.get(client, "inv-2",
        partition_key: "acme",
        payload: true,
        codec: Codec.JSON
      )

    assert live["id"] == "inv-2"
    assert live["payload"] == %{"invoice" => 2, "books" => 4}
    assert live["result"] == %{"paid" => true, "seq" => 2}

    history = Flow.history(client, "inv-2", partition_key: "acme")
    assert is_list(history) and history != []

    # Restoring again classifies as :already_exists
    assert {:error, already_err} = Archive.restore(client, "inv-2", partition_key: "acme")
    assert Archive.classify_restore_error(already_err) == :already_exists

    # Restoring missing classifies as :not_found
    assert {:error, missing_err} = Archive.restore(client, "inv-missing", partition_key: "acme")
    assert Archive.classify_restore_error(missing_err) == :not_found

    # 8. Archive.erase permanently removes inv-2 (and inv-3 over HTTP) while keeping inv-1 intact
    assert {:ok, %{flows: 1, packs: 1, node: :finished}} =
             Archive.erase(client, "inv-2", partition_key: "acme")

    assert {:ok, nil} == Archive.get(client, "inv-2", partition_key: "acme")

    # Idempotent repeat returns zeros
    assert {:ok, %{flows: 0, packs: 0, node: :finished}} =
             Archive.erase(client, "inv-2", partition_key: "acme")

    # Erase inv-3 over HTTP!
    assert {:ok, %{flows: 1, packs: 1, node: nil}} =
             Archive.erase(http_client, "inv-3", partition_key: "acme")

    assert {:ok, nil} == Archive.get(http_client, "inv-3", partition_key: "acme")

    # inv-1 and inv-other in the rewritten pack remain completely intact!
    assert {:ok, %{"id" => "inv-1", "payload" => %{"invoice" => 1, "books" => 2}}} =
             Archive.get(client, "inv-1", partition_key: "acme", codec: Codec.JSON)

    assert {:ok, %{"id" => "inv-other"}} =
             Archive.get(client, "inv-other", partition_key: "other", codec: Codec.JSON)
  end

  defp resolve_binary! do
    case System.get_env("FERRICSTORE_BINARY") do
      path when is_binary(path) and path != "" ->
        path

      _unset ->
        {path, 0} =
          System.cmd("bash", [Path.expand("../../scripts/ensure_ferricstore2.sh", __DIR__)])

        String.trim(path)
    end
  end

  defp await_ready!(port, acc) do
    receive do
      {^port, {:data, chunk}} ->
        buffer = acc <> chunk

        case Regex.run(~r/READY .*port=(\d+).*http_port=(\d+)/, buffer) do
          [_, native_s, http_s] ->
            {String.to_integer(native_s), String.to_integer(http_s)}

          nil ->
            await_ready!(port, buffer)
        end

      {^port, {:exit_status, status}} ->
        flunk("ferricstore2 exited early with status #{status}:\n#{acc}")
    after
      15_000 ->
        flunk("timed out waiting for ferricstore2 READY:\n#{acc}")
    end
  end

  defp generate_tls_cert!(tls_dir) do
    cert_file = Path.join(tls_dir, "server.pem")
    key_file = Path.join(tls_dir, "server.key")

    {out, 0} =
      System.cmd(
        "openssl",
        [
          "req",
          "-x509",
          "-newkey",
          "rsa:2048",
          "-nodes",
          "-days",
          "1",
          "-subj",
          "/CN=127.0.0.1",
          "-keyout",
          key_file,
          "-out",
          cert_file
        ],
        stderr_to_stdout: true
      )

    _ = out
    {cert_file, key_file}
  end

  defp stop_server(port, os_pid) do
    if is_integer(os_pid) do
      _ = System.cmd("kill", ["-TERM", Integer.to_string(os_pid)], stderr_to_stdout: true)
    end

    if Port.info(port) != nil, do: Port.close(port)
    :ok
  catch
    _, _ -> :ok
  end

  defp eventually(fun, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_eventually(fun, deadline)
  end

  defp do_eventually(fun, deadline) do
    fun.()
  rescue
    error in [ExUnit.AssertionError] ->
      if System.monotonic_time(:millisecond) < deadline do
        Process.sleep(200)
        do_eventually(fun, deadline)
      else
        reraise error, __STACKTRACE__
      end
  end
end
