defmodule FerricStore.Flow.LoginKeeperTest do
  use ExUnit.Case, async: true

  alias FerricStore.{ClientSession, LoginExpiringEvent, Queue, Workflow}
  alias FerricStore.Flow.LoginKeeper
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Test.NativeServer
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  @moduletag timeout: 20_000

  @subscribe 0x025D
  @credit 0x025E
  @unsubscribe 0x025F
  @push_batch 0x0260
  @release_many 0x0262

  describe "username gating (zero extra commands)" do
    test "does not send ACL RENEW when username is nil or default" do
      for url_prefix <- ["ferric://127.0.0.1:", "ferric://default:pw@127.0.0.1:"] do
        parent = self()
        {:ok, ports} = Agent.start_link(fn -> nil end)

        {:ok, server} =
          NativeServer.start_link(
            owner: self(),
            response_fun: fn
              %{opcode: 0x0007} ->
                NativeServer.topology_payload(Agent.get(ports, & &1))

              %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
                NativeServer.startup_payload()

              %{opcode: 0x0002} ->
                "OK"

              %{opcode: 0x0100, payload: %{"command" => "ACL", "args" => args}} ->
                send(parent, {:unexpected_acl, args})
                "OK"

              %{opcode: 0x0203} ->
                []

              _other ->
                "OK"
            end
          )

        port = NativeServer.port(server)
        Agent.update(ports, fn _ -> port end)
        {:ok, client} = FerricStore.start_link(url: url_prefix <> Integer.to_string(port))
        on_exit(fn -> FerricStore.close(client) end)

        worker =
          start_supervised!(
            Supervisor.child_spec(
              {QueueWorker,
               queue: Queue.new(client, "email"), poll_interval: 20, handler: fn _job -> :ok end},
              id: make_ref(),
              restart: :temporary
            )
          )

        Process.sleep(80)
        refute_received {:unexpected_acl, _}
        assert :ok = QueueWorker.stop(worker)
      end
    end
  end

  describe "probe permanent disable and transient retry" do
    test "silently disables with zero retries on NOPERM, ERR no temporary login, unknown subcommand, or max_expires_at_ms nil" do
      responses = [
        {:reply, %{"code" => "error", "message" => "NOPERM"}, status: 3},
        {:reply, %{"code" => "error", "message" => "ERR no temporary login 'perm'"}, status: 1},
        {:reply, %{"code" => "error", "message" => "ERR unknown subcommand 'renew'"}, status: 1},
        %{"username" => "perm.1", "expires_at_ms" => 999_999_999, "max_expires_at_ms" => nil}
      ]

      for response <- responses do
        parent = self()
        {:ok, ports} = Agent.start_link(fn -> nil end)

        {:ok, server} =
          NativeServer.start_link(
            owner: self(),
            response_fun: fn
              %{opcode: 0x0007} ->
                NativeServer.topology_payload(Agent.get(ports, & &1))

              %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
                NativeServer.startup_payload()

              %{opcode: 0x0002} ->
                "OK"

              %{opcode: 0x0100, payload: %{"command" => "ACL", "args" => ["RENEW" | _] = args}} ->
                send(parent, {:renew, args})
                response

              %{opcode: 0x0203} ->
                []

              _other ->
                "OK"
            end
          )

        port = NativeServer.port(server)
        Agent.update(ports, fn _ -> port end)
        {:ok, client} = FerricStore.start_link(url: "ferric://perm.1:pw@127.0.0.1:#{port}")
        on_exit(fn -> FerricStore.close(client) end)

        worker =
          start_supervised!(
            Supervisor.child_spec(
              {QueueWorker,
               queue: Queue.new(client, "email"),
               poll_interval: 20,
               on_login_expiring: fn event -> send(parent, {:unexpected_expiring, event}) end,
               handler: fn _job -> :ok end},
              id: make_ref(),
              restart: :temporary
            )
          )

        assert_receive {:renew, ["RENEW", "perm.1", "TTL", "604800"]}, 2_000
        refute_receive {:renew, _}, 150
        refute_receive {:unexpected_expiring, _}, 50
        assert Process.alive?(worker)
        :ok = QueueWorker.stop(worker)
      end
    end

    test "retries transient probe error and activates once server recovers" do
      parent = self()
      {:ok, counter} = Agent.start_link(fn -> 0 end)
      {:ok, ports} = Agent.start_link(fn -> nil end)

      {:ok, server} =
        NativeServer.start_link(
          owner: self(),
          response_fun: fn
            %{opcode: 0x0007} ->
              NativeServer.topology_payload(Agent.get(ports, & &1))

            %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
              NativeServer.startup_payload()

            %{opcode: 0x0002} ->
              "OK"

            %{
              opcode: 0x0100,
              payload: %{"command" => "ACL", "args" => ["RENEW", "w.retry", "TTL", "604800"]}
            } ->
              n = Agent.get_and_update(counter, &{&1 + 1, &1 + 1})
              send(parent, {:renew_attempt, n})

              if n == 1 do
                {:reply, %{"code" => "error", "message" => "ERR flow store unavailable"},
                 status: 1}
              else
                %{
                  "username" => "w.retry",
                  "expires_at_ms" => 10_000,
                  "max_expires_at_ms" => 10_000
                }
              end

            _other ->
              "OK"
          end
        )

      port = NativeServer.port(server)
      Agent.update(ports, fn _ -> port end)
      {:ok, client} = FerricStore.start_link(url: "ferric://w.retry:pw@127.0.0.1:#{port}")
      on_exit(fn -> FerricStore.close(client) end)

      {:ok, keeper} =
        LoginKeeper.start_link(
          client: client,
          worker: self(),
          backoff_fun: fn _attempt -> 30 end
        )

      ref = Process.monitor(keeper)
      assert_receive {:renew_attempt, 1}, 2_000
      assert_receive {:renew_attempt, 2}, 2_000

      assert_receive {:ferricstore_login_expiring,
                      %LoginExpiringEvent{
                        username: "w.retry",
                        expires_at_ms: 10_000,
                        max_expires_at_ms: 10_000,
                        reason: :max_lifetime_reached
                      }},
                     2_000

      assert_receive {:DOWN, ^ref, :process, ^keeper, :normal}, 2_000
    end
  end

  describe "zero-config worker drain on max_expires_at_ms and revocation" do
    test "Queue.Worker stops claiming, finishes held jobs, invokes on_login_expiring once (rescuing errors), and stops cleanly" do
      parent = self()
      {:ok, state_agent} = Agent.start_link(fn -> %{renews: 0, claimed: false} end)
      {:ok, ports} = Agent.start_link(fn -> nil end)

      {:ok, server} =
        NativeServer.start_link(
          owner: self(),
          response_fun: fn
            %{opcode: 0x0007} ->
              NativeServer.topology_payload(Agent.get(ports, & &1))

            %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
              NativeServer.startup_payload()

            %{opcode: 0x0002} ->
              "OK"

            %{
              opcode: 0x0100,
              payload: %{"command" => "ACL", "args" => ["RENEW", "w.max", "TTL", "604800"]}
            } ->
              n =
                Agent.get_and_update(state_agent, fn s ->
                  {s.renews + 1, %{s | renews: s.renews + 1}}
                end)

              send(parent, {:renew, n})

              if n == 1 do
                %{
                  "username" => "w.max",
                  "expires_at_ms" => 10_300,
                  "max_expires_at_ms" => 10_600,
                  "server_now_ms" => 10_000
                }
              else
                %{
                  "username" => "w.max",
                  "expires_at_ms" => 10_600,
                  "max_expires_at_ms" => 10_600,
                  "server_now_ms" => 10_200
                }
              end

            %{opcode: 0x0203} ->
              already? =
                Agent.get_and_update(state_agent, fn s -> {s.claimed, %{s | claimed: true}} end)

              if already? do
                []
              else
                [
                  %{
                    "id" => "j1",
                    "partition_key" => "p",
                    "lease_token" => "l1",
                    "fencing_token" => 1,
                    "state" => "running",
                    "run_state" => "queued",
                    "payload" => "hello"
                  },
                  %{
                    "id" => "j2",
                    "partition_key" => "p",
                    "lease_token" => "l2",
                    "fencing_token" => 1,
                    "state" => "running",
                    "run_state" => "queued",
                    "payload" => "world"
                  }
                ]
              end

            %{opcode: @release_many, payload: %{"items" => items}} ->
              send(parent, {:released, Enum.map(items, &hd/1)})
              Enum.map(items, fn _ -> "OK" end)

            %{opcode: 0x0210, payload: %{"items" => items}} ->
              send(parent, {:completed, Enum.map(items, &hd/1)})
              "OK"

            _other ->
              "OK"
          end
        )

      port = NativeServer.port(server)
      Agent.update(ports, fn _ -> port end)
      {:ok, client} = FerricStore.start_link(url: "ferric://w.max:pw@127.0.0.1:#{port}")
      on_exit(fn -> FerricStore.close(client) end)

      {:ok, worker} =
        QueueWorker.start_link(
          queue: Queue.new(client, "email"),
          concurrency: 1,
          poll_interval: 10,
          on_login_expiring: fn event ->
            send(parent, {:expiring_cb, event})
            raise "boom inside user callback"
          end,
          handler: fn job ->
            send(parent, {:started, job["id"], self()})
            receive do: (:finish -> :ok)
          end
        )

      worker_ref = Process.monitor(worker)

      assert_receive {:started, "j1", handler_pid}, 2_000
      assert_receive {:renew, 1}, 2_000
      assert_receive {:renew, 2}, 2_000

      # Unstarted job j2 is released immediately; callback fired once despite raising.
      assert_receive {:released, ["j2"]}, 2_000

      assert_receive {:expiring_cb,
                      %LoginExpiringEvent{
                        username: "w.max",
                        expires_at_ms: 10_600,
                        max_expires_at_ms: 10_600,
                        reason: :max_lifetime_reached
                      }},
                     2_000

      # Worker is still alive waiting for running handler j1 to finish!
      assert Process.alive?(worker)

      send(handler_pid, :finish)
      assert_receive {:completed, ["j1"]}, 2_000
      assert_receive {:DOWN, ^worker_ref, :process, ^worker, :normal}, 2_000
      refute_receive {:expiring_cb, _}, 50
      refute_received {:started, "j2", _}
    end

    test "Workflow.Worker drains and fires on_login_expiring with :revoked_or_expired on active revocation" do
      parent = self()
      {:ok, renews} = Agent.start_link(fn -> 0 end)
      {:ok, ports} = Agent.start_link(fn -> nil end)

      {:ok, server} =
        NativeServer.start_link(
          owner: self(),
          response_fun: fn
            %{opcode: 0x0007} ->
              NativeServer.topology_payload(Agent.get(ports, & &1))

            %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
              NativeServer.startup_payload()

            %{opcode: 0x0002} ->
              "OK"

            %{
              opcode: 0x0100,
              payload: %{"command" => "ACL", "args" => ["RENEW", "wf.1", "TTL", "604800"]}
            } ->
              n = Agent.get_and_update(renews, &{&1 + 1, &1 + 1})

              if n == 1 do
                %{
                  "username" => "wf.1",
                  "expires_at_ms" => 10_250,
                  "max_expires_at_ms" => 60_000,
                  "server_now_ms" => 10_000
                }
              else
                {:reply, %{"code" => "error", "message" => "ERR no temporary login 'wf.1'"},
                 status: 1}
              end

            %{opcode: 0x0203} ->
              []

            _other ->
              "OK"
          end
        )

      port = NativeServer.port(server)
      Agent.update(ports, fn _ -> port end)
      {:ok, client} = FerricStore.start_link(url: "ferric://wf.1:pw@127.0.0.1:#{port}")
      on_exit(fn -> FerricStore.close(client) end)

      {:ok, worker} =
        WorkflowWorker.start_link(
          workflow: Workflow.new(client, "order"),
          handlers: %{"queued" => fn _job -> :complete end},
          poll_interval: 15,
          on_login_expiring: fn event -> send(parent, {:wf_expiring, event}) end
        )

      ref = Process.monitor(worker)

      assert_receive {:wf_expiring,
                      %LoginExpiringEvent{
                        username: "wf.1",
                        reason: :revoked_or_expired
                      }},
                     2_000

      assert_receive {:DOWN, ^ref, :process, ^worker, :normal}, 2_000
    end

    test "Queue.Worker in push mode drains subscription and stops cleanly when login reaches max" do
      parent = self()
      {:ok, renews} = Agent.start_link(fn -> 0 end)
      {:ok, ports} = Agent.start_link(fn -> nil end)

      startup =
        update_in(
          NativeServer.startup_payload(),
          ["capabilities", "response_codecs", "compact_response_opcodes"],
          &Map.put(&1, "flow_push_batch_v1", [@push_batch])
        )

      {:ok, server} =
        NativeServer.start_link(
          owner: self(),
          response_fun: fn
            %{opcode: 0x0007} ->
              NativeServer.topology_payload(Agent.get(ports, & &1))

            %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
              startup

            %{opcode: 0x0002} ->
              "OK"

            %{
              opcode: 0x0100,
              payload: %{"command" => "ACL", "args" => ["RENEW", "push.1", "TTL", "604800"]}
            } ->
              n = Agent.get_and_update(renews, &{&1 + 1, &1 + 1})

              if n == 1 do
                %{
                  "username" => "push.1",
                  "expires_at_ms" => 10_250,
                  "max_expires_at_ms" => 10_500,
                  "server_now_ms" => 10_000
                }
              else
                %{
                  "username" => "push.1",
                  "expires_at_ms" => 10_500,
                  "max_expires_at_ms" => 10_500,
                  "server_now_ms" => 10_150
                }
              end

            %{opcode: @unsubscribe} ->
              send(parent, :unsubscribed)
              "OK"

            %{opcode: @credit} ->
              :noreply

            _other ->
              "OK"
          end
        )

      port = NativeServer.port(server)
      Agent.update(ports, fn _ -> port end)
      url = "ferric://push.1:pw@127.0.0.1:#{port}"
      {:ok, client} = FerricStore.start_link(url: url)
      on_exit(fn -> FerricStore.close(client) end)

      {:ok, worker} =
        QueueWorker.start_link(
          queue: Queue.new(client, "email"),
          target: url,
          mode: :push,
          claim_opts: [payload: false, include_record: false],
          on_login_expiring: fn event -> send(parent, {:push_expiring, event}) end,
          handler: fn _job -> :ok end
        )

      ref = Process.monitor(worker)
      assert_receive {:native_server_request, %{opcode: @subscribe}}, 2_000
      assert_receive :unsubscribed, 2_000

      assert_receive {:push_expiring,
                      %LoginExpiringEvent{
                        username: "push.1",
                        reason: :max_lifetime_reached
                      }},
                     2_000

      assert_receive {:DOWN, ^ref, :process, ^worker, :normal}, 2_000
    end

    test "stopping a worker stops its LoginKeeper cleanly with no leaked process" do
      {:ok, ports} = Agent.start_link(fn -> nil end)

      {:ok, server} =
        NativeServer.start_link(
          owner: self(),
          response_fun: fn
            %{opcode: 0x0007} ->
              NativeServer.topology_payload(Agent.get(ports, & &1))

            %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
              NativeServer.startup_payload()

            %{opcode: 0x0002} ->
              "OK"

            %{opcode: 0x0100, payload: %{"command" => "ACL", "args" => ["RENEW" | _]}} ->
              %{
                "username" => "w.stop",
                "expires_at_ms" => 1_800_000_060_000,
                "max_expires_at_ms" => 1_800_000_600_000,
                "server_now_ms" => 1_800_000_000_000
              }

            %{opcode: 0x0203} ->
              []

            _other ->
              "OK"
          end
        )

      port = NativeServer.port(server)
      Agent.update(ports, fn _ -> port end)
      {:ok, client} = FerricStore.start_link(url: "ferric://w.stop:pw@127.0.0.1:#{port}")
      on_exit(fn -> FerricStore.close(client) end)

      {:ok, worker} =
        QueueWorker.start_link(
          queue: Queue.new(client, "email"),
          poll_interval: 25,
          handler: fn _job -> :ok end
        )

      keeper = :sys.get_state(worker).login_keeper
      assert is_pid(keeper)
      keeper_ref = Process.monitor(keeper)

      :ok = QueueWorker.stop(worker)
      assert_receive {:DOWN, ^keeper_ref, :process, ^keeper, _reason}, 2_000
    end

    test "native reconnect always re-runs AUTH and fails fast without spinning on WRONGPASS" do
      parent = self()
      {:ok, auth_ok} = Agent.start_link(fn -> true end)
      {:ok, ports} = Agent.start_link(fn -> nil end)

      {:ok, server} =
        NativeServer.start_link(
          owner: self(),
          response_fun: fn
            %{opcode: 0x0007} ->
              NativeServer.topology_payload(Agent.get(ports, & &1))

            %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
              NativeServer.startup_payload()

            %{opcode: 0x0002, payload: %{"username" => user, "password" => pass}} ->
              send(parent, {:auth_attempt, user, pass})

              if Agent.get(auth_ok, & &1) do
                "OK"
              else
                {:reply, %{"code" => "error", "message" => "WRONGPASS invalid credentials"},
                 status: 2}
              end

            %{opcode: 0x0100, payload: %{"command" => "PING"}} ->
              if Agent.get(auth_ok, & &1), do: "PONG", else: :close

            _other ->
              "OK"
          end
        )

      port = NativeServer.port(server)
      Agent.update(ports, fn _ -> port end)
      {:ok, client} = FerricStore.start_link(url: "ferric://w.auth:secret@127.0.0.1:#{port}")
      on_exit(fn -> FerricStore.close(client) end)

      assert_receive {:auth_attempt, "w.auth", "secret"}, 2_000
      assert "PONG" == FerricStore.ping(client)

      # Simulate server revoking login: close connection and reject subsequent AUTH with WRONGPASS.
      Agent.update(auth_ok, fn _ -> false end)

      # First ping sees socket closed; wait for connection teardown & any single event-restore attempt.
      assert {:error, %FerricStore.Error{}} = FerricStore.ping(client)
      assert_receive {:native_server_disconnected, _handler, _reason}, 2_000
      # Event restoration attempts at most once on disconnect and must NOT spin on WRONGPASS.
      assert_receive {:auth_attempt, "w.auth", "secret"}, 2_000
      refute_receive {:auth_attempt, _, _}, 150

      # Next call reconnects once, re-runs AUTH, fails immediately with :auth, and does not spin.
      assert {:error, %FerricStore.Error{status: :auth}} = FerricStore.ping(client)
      assert_receive {:auth_attempt, "w.auth", "secret"}, 2_000
      refute_receive {:auth_attempt, _, _}, 150
    end

    test "Flow claim calibrates server clock and reschedules skewed worker renewal immediately" do
      parent = self()
      # Pretend server clock is 2 hours ahead of local wall clock (e.g. local clock behind).
      skewed_server_now = System.system_time(:millisecond) + 7_200_000
      {:ok, state_agent} = Agent.start_link(fn -> %{renews: 0, claimed: false} end)
      {:ok, ports} = Agent.start_link(fn -> nil end)

      {:ok, server} =
        NativeServer.start_link(
          owner: self(),
          response_fun: fn
            %{opcode: 0x0007} ->
              NativeServer.topology_payload(Agent.get(ports, & &1))

            %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
              NativeServer.startup_payload()

            %{opcode: 0x0002} ->
              "OK"

            %{
              opcode: 0x0100,
              payload: %{"command" => "ACL", "args" => ["RENEW", "w.skew", "TTL", "604800"]}
            } ->
              n =
                Agent.get_and_update(state_agent, fn s ->
                  {s.renews + 1, %{s | renews: s.renews + 1}}
                end)

              send(parent, {:skew_renew, n})

              if n == 1 do
                # True remaining TTL is only 300ms, but without calibration local wall_rem looks like ~2 hours!
                %{
                  "username" => "w.skew",
                  "expires_at_ms" => skewed_server_now + 300,
                  "max_expires_at_ms" => skewed_server_now + 60_000
                }
              else
                %{
                  "username" => "w.skew",
                  "expires_at_ms" => skewed_server_now + 60_000,
                  "max_expires_at_ms" => skewed_server_now + 60_000
                }
              end

            %{opcode: 0x0203} ->
              already? =
                Agent.get_and_update(state_agent, fn s -> {s.claimed, %{s | claimed: true}} end)

              if already? do
                []
              else
                [
                  %{
                    "id" => "skew-j1",
                    "partition_key" => "p",
                    "lease_token" => "l1",
                    "fencing_token" => 1,
                    "state" => "running",
                    "run_state" => "queued",
                    "lease_deadline_ms" => skewed_server_now + 30_000,
                    "payload" => "go"
                  }
                ]
              end

            _other ->
              "OK"
          end
        )

      port = NativeServer.port(server)
      Agent.update(ports, fn _ -> port end)
      {:ok, client} = FerricStore.start_link(url: "ferric://w.skew:pw@127.0.0.1:#{port}")
      on_exit(fn -> FerricStore.close(client) end)

      {:ok, worker} =
        QueueWorker.start_link(
          queue: Queue.new(client, "email", lease_ms: 30_000),
          poll_interval: 10,
          on_login_expiring: fn event -> send(parent, {:skew_expiring, event}) end,
          handler: fn _job -> :ok end
        )

      ref = Process.monitor(worker)
      assert_receive {:skew_renew, 1}, 2_000
      # Without Flow claim calibration, renew #2 wouldn't fire for ~60s!
      # With calibration from lease_deadline_ms, it fires in ~150ms!
      assert_receive {:skew_renew, 2}, 1_000
      assert_receive {:skew_expiring, %LoginExpiringEvent{reason: :max_lifetime_reached}}, 1_000
      assert_receive {:DOWN, ^ref, :process, ^worker, :normal}, 2_000
    end

    test "HTTP client calibrates server clock from Date response header" do
      bypass = Bypass.open()

      Bypass.expect_once(bypass, "POST", "/v1/commands", fn conn ->
        conn
        |> Plug.Conn.put_resp_header("date", "Wed, 30 Dec 2026 22:03:27 GMT")
        |> Plug.Conn.put_resp_content_type("application/json")
        |> Plug.Conn.send_resp(
          200,
          Jason.encode!(%{
            "encoding" => "ferricstore-json-v1",
            "results" => [%{"status" => "ok", "value" => "PONG"}]
          })
        )
      end)

      {:ok, client} = FerricStore.start_link(url: "http://127.0.0.1:#{bypass.port}")
      on_exit(fn -> FerricStore.close(client) end)

      assert :none == ClientSession.server_clock(client)
      assert "PONG" == FerricStore.ping(client)
      assert {:http_date, offset_ms} = ClientSession.server_clock(client)
      estimated_server_ms = System.monotonic_time(:millisecond) + offset_ms
      # Conservative +1_000ms shift on server_now (reduces remaining_ms by 1_000ms)
      # applied to 2026-12-30T22:03:27Z (1_798_668_207_000)
      assert abs(estimated_server_ms - 1_798_668_208_000) < 1_000
    end
  end

  describe "worker option validation" do
    test "Queue.Worker and Workflow.Worker reject non-function :on_login_expiring" do
      Process.flag(:trap_exit, true)
      {:ok, ports} = Agent.start_link(fn -> nil end)

      {:ok, server} =
        NativeServer.start_link(
          owner: self(),
          response_fun: fn
            %{opcode: 0x0007} -> NativeServer.topology_payload(Agent.get(ports, & &1))
            %{opcode: opcode} when opcode in [0x0001, 0x000C] -> NativeServer.startup_payload()
            _other -> "OK"
          end
        )

      port = NativeServer.port(server)
      Agent.update(ports, fn _ -> port end)
      {:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:#{port}")
      on_exit(fn -> FerricStore.close(client) end)

      assert {:error, {:invalid_option, :on_login_expiring, :bad}} =
               QueueWorker.start_link(
                 queue: Queue.new(client, "email"),
                 handler: fn _ -> :ok end,
                 on_login_expiring: :bad
               )

      assert {:error, {:invalid_option, :on_login_expiring, :bad}} =
               WorkflowWorker.start_link(
                 workflow: Workflow.new(client, "order"),
                 handlers: %{"queued" => fn _ -> :complete end},
                 on_login_expiring: :bad
               )
    end
  end
end
