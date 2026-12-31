defmodule FerricStore.TemporaryLoginIntegrationTest do
  # Live integration tests for temporary logins and zero-config worker self-renewal
  # against real ferricstore2 v0.2.17 over native TCP, HTTPS, and a 3-node cluster.
  use ExUnit.Case, async: false

  alias FerricStore.{
    ClientSession,
    Error,
    Flow,
    IssuedTemporaryLogin,
    LoginExpiringEvent,
    Queue,
    TemporaryLogin,
    TemporaryLoginRenewal,
    Workflow
  }

  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  @moduletag :integration
  @moduletag timeout: 90_000
  @url System.get_env("FERRICSTORE_TEST_URL", "ferric://127.0.0.1:6388")
  @http_integration String.starts_with?(@url, ["http://", "https://"])
  @native_only_tag if(@http_integration, do: {:skip, "native TCP only"}, else: :native_temp_login)

  describe "single-node temporary logins and worker self-renewal" do
    setup do
      parent = self()

      admin_owner =
        spawn(fn ->
          {:ok, client} = FerricStore.start_link([url: @url] ++ admin_credentials())
          send(parent, {:temp_login_admin, client})

          receive do
            :stop -> FerricStore.close(client)
          end
        end)

      admin =
        receive do
          {:temp_login_admin, client} -> client
        after
          5_000 -> flunk("admin client did not start")
        end

      suffix = Integer.to_string(System.unique_integer([:positive]))
      scaler_name = "scaler_" <> suffix
      scaler_pass = "scale_secret_" <> suffix
      tenant = "acme_" <> suffix
      other_tenant = "other_" <> suffix

      assert "OK" ==
               FerricStore.command(admin, "ACL", [
                 "SETUSER",
                 scaler_name,
                 "on",
                 ">" <> scaler_pass,
                 "~#{tenant}:*",
                 "+@worker",
                 "+acl|issue"
               ])

      on_exit(fn ->
        _ = FerricStore.revoke_temporary_logins(admin, all: true, issued_by: scaler_name)
        assert 1 == FerricStore.command(admin, "ACL", ["DELUSER", scaler_name])
        send(admin_owner, :stop)
      end)

      scaler = start_user_client!(scaler_name, scaler_pass)

      {:ok,
       admin: admin,
       scaler: scaler,
       scaler_name: scaler_name,
       tenant: tenant,
       other_tenant: other_tenant,
       suffix: suffix}
    end

    test "typed issue, list, renew, revoke, multi-type isolation, and password redaction", ctx do
      mail_type = "mail-" <> ctx.suffix
      sms_type = "sms-" <> ctx.suffix
      pay_type = "pay-" <> ctx.suffix

      login =
        FerricStore.issue_temporary_login(ctx.scaler,
          ttl_seconds: 60,
          max_seconds: 300,
          name: "mailer",
          types: [mail_type, sms_type],
          rules: ["~#{ctx.tenant}:*", "+@worker"]
        )

      assert %TemporaryLogin{username: username, password: password} = login
      assert String.starts_with?(username, "mailer.")
      assert TemporaryLogin.can_self_renew?(login)
      refute String.contains?(inspect(login), password)
      refute String.contains?(to_string(login), password)
      assert inspect(login) =~ "[REDACTED]"

      # Listing own, all, and by issuer
      own_list = FerricStore.list_temporary_logins(ctx.scaler)
      assert Enum.any?(own_list, &match?(%IssuedTemporaryLogin{username: ^username}, &1))

      by_issuer = FerricStore.list_temporary_logins(ctx.admin, issued_by: ctx.scaler_name)
      assert Enum.any?(by_issuer, &(&1.username == username and &1.issuer == ctx.scaler_name))

      all_list = FerricStore.list_temporary_logins(ctx.admin, all: true)
      assert Enum.any?(all_list, &(&1.username == username))

      # Connect as temporary login and verify type & partition scoping
      {:ok, worker_client} = dial_user(username, password)
      on_exit(fn -> FerricStore.close(worker_client) end)

      p_ok = "#{ctx.tenant}:1"
      p_other = "#{ctx.other_tenant}:1"

      assert "OK" ==
               Flow.create(ctx.admin, "m-#{ctx.suffix}", type: mail_type, partition_key: p_ok)

      assert "OK" ==
               Flow.create(ctx.admin, "s-#{ctx.suffix}", type: sms_type, partition_key: p_ok)

      assert "OK" ==
               Flow.create(ctx.admin, "p-#{ctx.suffix}", type: pay_type, partition_key: p_ok)

      assert "OK" ==
               Flow.create(ctx.admin, "o-#{ctx.suffix}", type: mail_type, partition_key: p_other)

      assert [%{"id" => _}] =
               Queue.claim(Queue.new(worker_client, mail_type), partition_key: p_ok)

      assert [%{"id" => _}] = Queue.claim(Queue.new(worker_client, sms_type), partition_key: p_ok)

      # Disallowed type and disallowed tenant are refused with NOPERM
      assert {:error, %Error{} = err1} =
               Flow.get(worker_client, "p-#{ctx.suffix}", partition_key: p_ok)

      assert inspect(err1) =~ "NOPERM"

      assert {:error, %Error{} = err2} =
               Flow.get(worker_client, "o-#{ctx.suffix}", partition_key: p_other)

      assert inspect(err2) =~ "NOPERM"

      # Renew temporary login
      renewal = FerricStore.renew_temporary_login(ctx.scaler, username, 120)
      assert %TemporaryLoginRenewal{username: ^username} = renewal
      assert renewal.expires_at_ms >= login.expires_at_ms

      # Revoke single, then issue two more and revoke all by issuer
      assert 1 == FerricStore.revoke_temporary_logins(ctx.scaler, username)

      l2 =
        FerricStore.issue_temporary_login(ctx.scaler,
          ttl_seconds: 60,
          rules: ["~#{ctx.tenant}:*", "+@worker"]
        )

      l3 =
        FerricStore.issue_temporary_login(ctx.scaler,
          ttl_seconds: 60,
          rules: ["~#{ctx.tenant}:*", "+@worker"]
        )

      assert 2 ==
               FerricStore.revoke_temporary_logins(ctx.admin,
                 all: true,
                 issued_by: ctx.scaler_name
               )

      assert 0 == FerricStore.revoke_temporary_logins(ctx.scaler, [l2.username, l3.username])
    end

    test "zero-config Queue.Worker self-renews past TTL and drains cleanly at MAX", ctx do
      mail_type = "qrenew-" <> ctx.suffix
      partition = "#{ctx.tenant}:q"
      test_pid = self()

      login =
        FerricStore.issue_temporary_login(ctx.scaler,
          ttl_seconds: 2,
          max_seconds: 6,
          name: "qworker",
          types: [mail_type],
          rules: ["~#{ctx.tenant}:*", "+@worker"]
        )

      {:ok, worker_client} = dial_user(login.username, login.password, max_connections: 4)
      on_exit(fn -> FerricStore.close(worker_client) end)

      queue = Queue.new(worker_client, mail_type)

      assert "OK" ==
               Flow.create(ctx.admin, "j1-#{ctx.suffix}",
                 type: mail_type,
                 partition_key: partition,
                 payload: "one"
               )

      {:ok, worker} =
        QueueWorker.start_link(
          queue: queue,
          mode: :pull,
          poll_interval: 30,
          claim_opts: [partition_key: partition],
          on_login_expiring: fn event -> send(test_pid, {:expiring, event}) end,
          handler: fn job ->
            send(test_pid, {:handled, job["id"]})
            :ok
          end
        )

      ref = Process.monitor(worker)
      first_id = "j1-#{ctx.suffix}"
      assert_receive {:handled, ^first_id}, 5_000

      # Wait PAST the initial 2s TTL — self-renewal keeps the worker alive and working!
      Process.sleep(2_800)
      assert Process.alive?(worker)

      if @http_integration do
        assert {:http_date, _offset} = ClientSession.server_clock(worker_client)
      end

      second_id = "j2-#{ctx.suffix}"

      assert "OK" ==
               Flow.create(ctx.admin, second_id,
                 type: mail_type,
                 partition_key: partition,
                 payload: "two"
               )

      assert_receive {:handled, ^second_id}, 5_000

      # Eventually MAX (6s) is reached -> callback fires once and worker exits cleanly (:normal)
      assert_receive {:expiring,
                      %LoginExpiringEvent{
                        username: expiring_user,
                        reason: :max_lifetime_reached
                      }},
                     10_000

      assert expiring_user == login.username
      assert_receive {:DOWN, ^ref, :process, ^worker, :normal}, 5_000
      refute_receive {:expiring, _}, 100
    end

    test "zero-config Workflow.Worker self-renews past TTL and drains cleanly at MAX", ctx do
      wf_type = "wfrenew-" <> ctx.suffix
      partition = "#{ctx.tenant}:wf"
      test_pid = self()

      login =
        FerricStore.issue_temporary_login(ctx.scaler,
          ttl_seconds: 2,
          max_seconds: 6,
          name: "wfworker",
          types: [wf_type],
          rules: ["~#{ctx.tenant}:*", "+@worker"]
        )

      {:ok, worker_client} = dial_user(login.username, login.password, max_connections: 4)
      on_exit(fn -> FerricStore.close(worker_client) end)

      workflow = Workflow.new(worker_client, wf_type, initial_state: "step1")

      {:ok, worker} =
        WorkflowWorker.start_link(
          workflow: workflow,
          poll_interval: 30,
          claim_opts: [partition_key: partition],
          on_login_expiring: fn event -> send(test_pid, {:wf_expiring, event}) end,
          handlers: %{
            "step1" => fn _job -> {:transition, "step2"} end,
            "step2" => fn job ->
              send(test_pid, {:wf_done, job["id"]})
              :complete
            end
          }
        )

      ref = Process.monitor(worker)
      # Wait past the initial 2s TTL before starting the workflow
      Process.sleep(2_600)
      assert Process.alive?(worker)

      flow_id = "wf-#{ctx.suffix}"

      assert "OK" ==
               Flow.create(ctx.admin, flow_id,
                 type: wf_type,
                 state: "step1",
                 partition_key: partition
               )

      assert_receive {:wf_done, ^flow_id}, 5_000

      assert_receive {:wf_expiring,
                      %LoginExpiringEvent{
                        reason: :max_lifetime_reached
                      }},
                     10_000

      assert_receive {:DOWN, ^ref, :process, ^worker, :normal}, 5_000
    end

    @tag @native_only_tag
    test "zero-config Queue.Worker in push mode self-renews past TTL and drains at MAX", ctx do
      push_type = "pushrenew-" <> ctx.suffix
      partition = "#{ctx.tenant}:push"
      test_pid = self()

      login =
        FerricStore.issue_temporary_login(ctx.scaler,
          ttl_seconds: 2,
          max_seconds: 6,
          name: "pushworker",
          types: [push_type],
          rules: ["~#{ctx.tenant}:*", "+@worker"]
        )

      worker_url = native_user_url(login.username, login.password)
      {:ok, worker_client} = FerricStore.start_link(url: worker_url)
      on_exit(fn -> FerricStore.close(worker_client) end)

      {:ok, worker} =
        QueueWorker.start_link(
          queue: Queue.new(worker_client, push_type),
          target: worker_url,
          mode: :push,
          claim_opts: [partition_key: partition, payload: false, include_record: false],
          on_login_expiring: fn event -> send(test_pid, {:push_expiring, event}) end,
          handler: fn job ->
            send(test_pid, {:pushed, job["id"]})
            :ok
          end
        )

      ref = Process.monitor(worker)
      # Wait past initial 2s TTL, then push a Flow
      Process.sleep(2_600)
      assert Process.alive?(worker)

      flow_id = "push-#{ctx.suffix}"
      assert "OK" == Flow.create(ctx.admin, flow_id, type: push_type, partition_key: partition)
      assert_receive {:pushed, ^flow_id}, 5_000

      assert_receive {:push_expiring, %LoginExpiringEvent{reason: :max_lifetime_reached}}, 10_000
      assert_receive {:DOWN, ^ref, :process, ^worker, :normal}, 5_000
    end

    test "active revocation stops worker cleanly and invokes on_login_expiring(:revoked_or_expired)",
         ctx do
      rev_type = "rev-" <> ctx.suffix
      partition = "#{ctx.tenant}:rev"
      test_pid = self()

      login =
        FerricStore.issue_temporary_login(ctx.scaler,
          ttl_seconds: 60,
          max_seconds: 300,
          name: "revworker",
          types: [rev_type],
          rules: ["~#{ctx.tenant}:*", "+@worker"]
        )

      {:ok, worker_client} = dial_user(login.username, login.password, max_connections: 4)
      on_exit(fn -> FerricStore.close(worker_client) end)

      {:ok, worker} =
        QueueWorker.start_link(
          queue: Queue.new(worker_client, rev_type),
          mode: :pull,
          poll_interval: 30,
          claim_opts: [partition_key: partition],
          on_login_expiring: fn event -> send(test_pid, {:rev_expiring, event}) end,
          handler: fn _job -> :ok end
        )

      ref = Process.monitor(worker)
      # Let initial probe activate LoginKeeper
      Process.sleep(250)
      assert Process.alive?(worker)

      assert 1 == FerricStore.revoke_temporary_logins(ctx.scaler, login.username)

      assert_receive {:rev_expiring, %LoginExpiringEvent{reason: :revoked_or_expired}}, 5_000
      assert_receive {:DOWN, ^ref, :process, ^worker, :normal}, 5_000
    end
  end

  @tag @native_only_tag
  test "3-node cluster follower seed accepts zero-config worker self-renewal past TTL" do
    bin = resolve_ferricstore2_binary!()

    cluster_dir =
      Path.join(System.tmp_dir!(), "fs2-elixir-3node-#{System.unique_integer([:positive])}")

    File.mkdir_p!(cluster_dir)
    [n1, n2, n3, p1, p2, p3] = free_ports(6)
    native_ports = [n1, n2, n3]
    peer_ports = [p1, p2, p3]

    cluster_nodes =
      native_ports
      |> Enum.zip(peer_ports)
      |> Enum.map_join(",", fn {np, pp} -> "127.0.0.1:#{np}:#{pp}" end)

    nodes =
      for {{np, pp}, id} <- Enum.with_index(Enum.zip(native_ports, peer_ports), 1) do
        start_cluster_node(bin, cluster_dir, id, np, pp, cluster_nodes)
      end

    on_exit(fn ->
      Enum.each(nodes, &stop_cluster_node/1)
      File.rm_rf!(cluster_dir)
    end)

    leader_port = wait_for_cluster_leader!(native_ports, 40_000)
    followers = Enum.reject(native_ports, &(&1 == leader_port))
    # Follower seeds FIRST (ADR-064 Decision 7)
    ordered_ports = followers ++ [leader_port]

    {:ok, leader_admin} =
      FerricStore.start_link(
        url: "ferric://default:clusteradmin@127.0.0.1:#{leader_port}",
        endpoint_policy: :any
      )

    on_exit(fn -> FerricStore.close(leader_admin) end)

    wait_for_cluster_format_level!(leader_admin, 4, 15_000)

    assert "OK" ==
             FerricStore.command(leader_admin, "ACL", [
               "SETUSER",
               "scaler",
               "on",
               ">scale",
               "~acme:*",
               "+@worker",
               "+acl|issue"
             ])

    # Wait briefly for ACL replication across followers
    Process.sleep(500)

    {:ok, scaler} =
      FerricStore.start_link(
        seeds: Enum.map(ordered_ports, &{"127.0.0.1", &1}),
        username: "scaler",
        password: "scale",
        endpoint_policy: :any
      )

    on_exit(fn -> FerricStore.close(scaler) end)

    login =
      FerricStore.issue_temporary_login(scaler,
        ttl_seconds: 3,
        max_seconds: 9,
        name: "clusterw",
        types: ["mail"],
        rules: ["~acme:*", "+@worker"]
      )

    assert %TemporaryLogin{username: username, password: password} = login
    Process.sleep(400)

    {:ok, worker_client} =
      FerricStore.start_link(
        seeds: Enum.map(ordered_ports, &{"127.0.0.1", &1}),
        username: username,
        password: password,
        endpoint_policy: :any
      )

    on_exit(fn -> FerricStore.close(worker_client) end)

    test_pid = self()

    {:ok, worker} =
      QueueWorker.start_link(
        queue: Queue.new(worker_client, "mail"),
        mode: :pull,
        poll_interval: 50,
        claim_opts: [partition_key: "acme:1"],
        on_login_expiring: fn event -> send(test_pid, {:cluster_expiring, event}) end,
        handler: fn job ->
          send(test_pid, {:cluster_handled, job["id"]})
          :ok
        end
      )

    ref = Process.monitor(worker)

    # Wait past the initial 3s TTL -> worker self-renewed through follower-first cluster seeds!
    Process.sleep(3_800)
    assert Process.alive?(worker)

    assert "OK" ==
             Flow.create(leader_admin, "cluster-job-1", type: "mail", partition_key: "acme:1")

    assert_receive {:cluster_handled, "cluster-job-1"}, 5_000

    assert_receive {:cluster_expiring,
                    %LoginExpiringEvent{
                      username: ^username,
                      reason: :max_lifetime_reached
                    }},
                   12_000

    assert_receive {:DOWN, ^ref, :process, ^worker, :normal}, 5_000
  end

  defp admin_credentials do
    if @http_integration do
      [
        username: System.fetch_env!("FERRICSTORE_USERNAME"),
        password: System.fetch_env!("FERRICSTORE_PASSWORD"),
        max_connections: 4
      ]
    else
      []
    end
  end

  defp start_user_client!(username, password, extra_opts \\ []) do
    opts =
      if @http_integration do
        Keyword.merge(
          [url: @url, username: username, password: password, http2: false],
          extra_opts
        )
      else
        [url: native_user_url(username, password)]
      end

    start_supervised!(
      Supervisor.child_spec({FerricStore, opts}, id: {:temp_login_user, make_ref()})
    )
  end

  defp dial_user(username, password, extra_opts \\ []) do
    if @http_integration do
      opts =
        Keyword.merge(
          [url: @url, username: username, password: password, http2: false],
          extra_opts
        )

      FerricStore.start_link(opts)
    else
      FerricStore.start_link(url: native_user_url(username, password))
    end
  end

  defp native_user_url(username, password) do
    uri = URI.parse(@url)

    "#{uri.scheme}://#{URI.encode_www_form(username)}:#{URI.encode_www_form(password)}@#{uri.host}:#{uri.port}"
  end

  defp resolve_ferricstore2_binary! do
    case System.get_env("FERRICSTORE_BINARY") do
      path when is_binary(path) and path != "" ->
        path

      _unset ->
        {path, 0} = System.cmd("bash", ["scripts/ensure_ferricstore2.sh"])
        String.trim(path)
    end
  end

  defp free_ports(count) do
    sockets =
      for _ <- 1..count do
        {:ok, sock} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
        sock
      end

    ports =
      Enum.map(sockets, fn s ->
        {:ok, p} = :inet.port(s)
        p
      end)

    Enum.each(sockets, &:gen_tcp.close/1)
    ports
  end

  defp start_cluster_node(bin, root, id, native_port, peer_port, cluster_nodes) do
    data_dir = Path.join(root, "node-#{id}")
    File.mkdir_p!(data_dir)

    port =
      Port.open({:spawn_executable, bin}, [
        :binary,
        :exit_status,
        :stderr_to_stdout,
        {:line, 4096},
        {:env, [{~c"FERRICSTORE_STOP_WITH_STDIN", ~c"true"}]},
        args: [
          "--data-dir",
          data_dir,
          "--host",
          "127.0.0.1",
          "--port",
          Integer.to_string(native_port),
          "--peer-port",
          Integer.to_string(peer_port),
          "--shards",
          "4",
          "--discovery",
          "static",
          "--cluster-nodes",
          cluster_nodes,
          "--node-id",
          Integer.to_string(id)
        ]
      ])

    {:os_pid, os_pid} = Port.info(port, :os_pid)
    %{port: port, os_pid: os_pid, native_port: native_port}
  end

  defp stop_cluster_node(%{port: port, os_pid: os_pid}) do
    if Port.info(port) != nil, do: Port.close(port)
    _ = System.cmd("kill", ["-9", Integer.to_string(os_pid)], stderr_to_stdout: true)
    :ok
  catch
    _, _ -> :ok
  end

  defp wait_for_cluster_leader!(ports, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_leader(ports, deadline)
  end

  defp do_wait_leader(ports, deadline) do
    leader =
      Enum.find(ports, fn port ->
        case FerricStore.start_link(
               url: "ferric://127.0.0.1:#{port}",
               connect_timeout: 500,
               topology_refresh_timeout: 500,
               endpoint_policy: :any
             ) do
          {:ok, client} ->
            res =
              FerricStore.command(client, "ACL", [
                "SETUSER",
                "default",
                "on",
                ">clusteradmin",
                "~*",
                "+@all"
              ])

            FerricStore.close(client)
            res == "OK"

          _err ->
            false
        end
      end)

    cond do
      is_integer(leader) ->
        leader

      System.monotonic_time(:millisecond) < deadline ->
        Process.sleep(250)
        do_wait_leader(ports, deadline)

      true ->
        flunk("3-node cluster did not elect a leader within timeout")
    end
  end

  defp wait_for_cluster_format_level!(client, min_level, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_format_level(client, min_level, deadline)
  end

  defp do_wait_format_level(client, min_level, deadline) do
    case FerricStore.command(client, "CLUSTER.UPGRADE", ["STATUS"]) do
      %{"active" => active} when is_integer(active) and active >= min_level ->
        :ok

      _other ->
        _ = FerricStore.command(client, "CLUSTER.UPGRADE", ["FINALIZE"])

        if System.monotonic_time(:millisecond) < deadline do
          Process.sleep(100)
          do_wait_format_level(client, min_level, deadline)
        else
          flunk("3-node cluster did not reach format level #{min_level} within timeout")
        end
    end
  end
end
