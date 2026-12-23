defmodule FerricStore.Queue.WorkerPullTest do
  use ExUnit.Case, async: true

  alias FerricStore.{Error, Flow, Protocol, Queue}
  alias FerricStore.Flow.PushSubscription
  alias FerricStore.Queue.{Worker, WorkerPull}
  alias FerricStore.Test.NativeServer

  @complete_and_claim 0x025C
  @subscribe 0x025D
  @push_batch 0x0260
  @complete_many Protocol.opcode(:flow_complete_many)
  @claim_due Protocol.opcode(:flow_claim_due)

  @done [{"job-1", "p1", "lease-1", 1}]

  describe "atom partition keys (:any, :auto, :global)" do
    test "complete_and_claim and open_push_subscription encode atom partition keys" do
      %{client: client, url: url} =
        start_native_client(fn
          %{opcode: @complete_and_claim} = req -> fused_reply(req, :ok_empty)
          %{opcode: @subscribe} -> "OK"
          _other -> "OK"
        end)

      for {key, wire} <- [any: "any", auto: "auto", global: "global"] do
        expected_tail = <<1, byte_size(wire)::32, wire::binary>>

        assert %{completed: "OK", claimed: []} =
                 Flow.complete_and_claim(client, @done, "emails",
                   worker: "w1",
                   partition_key: key,
                   fallback: false
                 )

        assert_receive {:native_server_request,
                        %{opcode: @complete_and_claim, payload: fused_payload}},
                       2_000

        assert String.ends_with?(fused_payload, expected_tail)

        {:ok, sub} =
          Flow.open_push_subscription(url, "emails", worker: "w1", partition_key: key)

        assert_receive {:native_server_request, %{opcode: @subscribe, payload: sub_payload}},
                       2_000

        assert String.ends_with?(sub_payload, expected_tail)
        :ok = PushSubscription.close(sub)
      end
    end

    test "Queue.Worker completes and claims with compact claim_opts and atom partition keys" do
      for {key, wire} <- [any: "any", auto: "auto", global: "global"] do
        test_pid = self()
        {:ok, state_agent} = Agent.start_link(fn -> %{claims: 0, fused: 0} end)

        %{client: client} =
          start_native_client(fn
            %{opcode: @claim_due} ->
              Agent.get_and_update(state_agent, fn
                %{claims: 0} = s ->
                  {[["job-1", "p1", "lease-1", 1]], %{s | claims: 1}}

                s ->
                  {[], s}
              end)

            %{opcode: @complete_and_claim} = req ->
              Agent.get_and_update(state_agent, fn
                %{fused: 0} = s ->
                  {fused_reply(req, {:ok_jobs, [{"job-2", "p1", "lease-2", 2}]}), %{s | fused: 1}}

                s ->
                  {fused_reply(req, :ok_empty), %{s | fused: s.fused + 1}}
              end)

            _other ->
              "OK"
          end)

        worker =
          start_supervised!(
            Supervisor.child_spec(
              {Worker,
               queue: Queue.new(client, "emails"),
               mode: :pull,
               batch_size: 1,
               poll_interval: 5,
               claim_opts: [payload: false, include_record: false, partition_key: key],
               handler: fn job ->
                 send(test_pid, {:handled, key, job["id"]})
                 :ok
               end},
              id: {__MODULE__, key, make_ref()},
              restart: :temporary
            )
          )

        assert_receive {:handled, ^key, "job-1"}, 2_000
        assert_receive {:handled, ^key, "job-2"}, 2_000

        assert_receive {:native_server_request, %{opcode: @complete_and_claim, payload: payload}},
                       2_000

        assert String.ends_with?(payload, <<1, byte_size(wire)::32, wire::binary>>)
        :ok = Worker.stop(worker)
      end
    end
  end

  describe "WorkerPull.fused/3 handles completed: {:error, _} without dropping jobs" do
    test "completed error + claimed preference refusal returns {:refused, error, done}" do
      %{client: client} =
        start_native_client(fn
          %{opcode: @complete_and_claim} = req ->
            fused_reply(
              req,
              {:complete_error_and_claim_error, {1, "ERR stale"},
               {1, "ERR native unknown flow option prefer_partitions"}}
            )

          _other ->
            "OK"
        end)

      state = pull_state(client, prefer_partitions: ["p1"])
      assert {:refused, %Error{} = error, @done} = WorkerPull.run(state)
      assert Exception.message(error) =~ "prefer_partitions"
    end

    test "completed error + non-preference claim error returns {:retry, done}" do
      %{client: client} =
        start_native_client(fn
          %{opcode: @complete_and_claim} = req ->
            fused_reply(
              req,
              {:complete_error_and_claim_error, {4, "BUSY"}, {4, "BUSY"}}
            )

          _other ->
            "OK"
        end)

      state = pull_state(client, prefer_partitions: ["p1"])
      assert {:retry, @done} = WorkerPull.run(state)
    end

    test "completed error + empty claim returns {:retry, done}" do
      %{client: client} =
        start_native_client(fn
          %{opcode: @complete_and_claim} = req ->
            fused_reply(req, {:complete_error_and_jobs, {4, "BUSY"}, []})

          _other ->
            "OK"
        end)

      state = pull_state(client)
      assert {:retry, @done} = WorkerPull.run(state)
    end

    test "completed error + claimed jobs preserves done as pending" do
      %{client: client} =
        start_native_client(fn
          %{opcode: @complete_and_claim} = req ->
            fused_reply(
              req,
              {:complete_error_and_jobs, {4, "BUSY"}, [{"job-2", "p1", "lease-2", 2}]}
            )

          _other ->
            "OK"
        end)

      state = pull_state(client)

      assert {:claimed, [%{"id" => "job-2", "lease_token" => "lease-2", "fencing_token" => 2}],
              @done} = WorkerPull.run(state)
    end

    test "Queue.Worker retries pending completions when fused reply has completed error + empty claim" do
      test_pid = self()
      {:ok, agent} = Agent.start_link(fn -> %{claims: 0, fused: 0} end)

      %{client: client} =
        start_native_client(fn
          %{opcode: @claim_due} ->
            Agent.get_and_update(agent, fn
              %{claims: 0} = s -> {[["job-1", "p1", "lease-1", 1]], %{s | claims: 1}}
              s -> {[], s}
            end)

          %{opcode: @complete_and_claim} = req ->
            Agent.get_and_update(agent, fn
              %{fused: 0} = s ->
                {fused_reply(req, {:complete_error_and_jobs, {4, "BUSY"}, []}), %{s | fused: 1}}

              s ->
                send(test_pid, {:fused_retry, req.payload})
                {fused_reply(req, :ok_empty), %{s | fused: s.fused + 1}}
            end)

          _other ->
            "OK"
        end)

      worker =
        start_supervised!(
          {Worker,
           queue: Queue.new(client, "emails"),
           mode: :pull,
           batch_size: 1,
           poll_interval: 5,
           claim_opts: [payload: false, include_record: false],
           handler: fn job ->
             send(test_pid, {:handled, job["id"]})
             :ok
           end}
        )

      assert_receive {:handled, "job-1"}, 2_000
      assert_receive {:fused_retry, retry_payload}, 2_000
      assert :binary.match(retry_payload, "job-1") != :nomatch
      :ok = Worker.stop(worker)
    end

    test "Queue.Worker keeps uncompleted jobs when fused reply fails complete but returns new jobs" do
      test_pid = self()
      {:ok, agent} = Agent.start_link(fn -> %{claims: 0, fused: 0} end)

      %{client: client} =
        start_native_client(fn
          %{opcode: @claim_due} ->
            Agent.get_and_update(agent, fn
              %{claims: 0} = s -> {[["job-1", "p1", "lease-1", 1]], %{s | claims: 1}}
              s -> {[], s}
            end)

          %{opcode: @complete_and_claim} = req ->
            Agent.get_and_update(agent, fn
              %{fused: 0} = s ->
                reply =
                  fused_reply(
                    req,
                    {:complete_error_and_jobs, {4, "BUSY"}, [{"job-2", "p1", "lease-2", 2}]}
                  )

                {reply, %{s | fused: 1}}

              s ->
                send(test_pid, {:fused_combined, req.payload})
                {fused_reply(req, :ok_empty), %{s | fused: s.fused + 1}}
            end)

          _other ->
            "OK"
        end)

      worker =
        start_supervised!(
          {Worker,
           queue: Queue.new(client, "emails"),
           mode: :pull,
           batch_size: 1,
           poll_interval: 5,
           claim_opts: [payload: false, include_record: false],
           handler: fn job ->
             send(test_pid, {:handled, job["id"]})
             :ok
           end}
        )

      assert_receive {:handled, "job-1"}, 2_000
      assert_receive {:handled, "job-2"}, 2_000
      assert_receive {:fused_combined, payload}, 2_000
      assert :binary.match(payload, "job-1") != :nomatch
      assert :binary.match(payload, "job-2") != :nomatch
      :ok = Worker.stop(worker)
    end

    @tag capture_log: true
    test "Queue.Worker stops and flushes pending completions when fused reply fails complete and refuses preference" do
      Process.flag(:trap_exit, true)
      {:ok, agent} = Agent.start_link(fn -> %{claims: 0} end)

      %{client: client} =
        start_native_client(fn
          %{opcode: @claim_due} ->
            Agent.get_and_update(agent, fn
              %{claims: 0} = s -> {[["job-1", "p1", "lease-1", 1]], %{s | claims: 1}}
              s -> {[], s}
            end)

          %{opcode: @complete_and_claim} = req ->
            fused_reply(
              req,
              {:complete_error_and_claim_error, {4, "BUSY"},
               {1, "ERR native unknown flow option prefer_partitions"}}
            )

          %{opcode: @complete_many} ->
            "OK"

          _other ->
            "OK"
        end)

      {:ok, worker} =
        Worker.start_link(
          queue: Queue.new(client, "emails"),
          mode: :pull,
          batch_size: 1,
          poll_interval: 5,
          claim_opts: [payload: false, include_record: false, prefer_partitions: ["p1"]],
          handler: fn _job -> :ok end
        )

      assert_receive {:EXIT, ^worker, {:claim_refused, %Error{} = error}}, 2_000
      assert Exception.message(error) =~ "prefer_partitions"

      assert_receive {:native_server_request,
                      %{opcode: @complete_many, payload: %{"items" => items}}},
                     2_000

      assert items == [["job-1", "p1", "lease-1", 1]]
    end
  end

  defp pull_state(client, extra_claim_opts \\ []) do
    %{
      queue: Queue.new(client, "emails"),
      batch_size: 1,
      claim_opts: [payload: false, include_record: false] ++ extra_claim_opts,
      complete_opts: [return_ok_on_success: true],
      pending_complete: @done
    }
  end

  defp start_native_client(response_fun) do
    {:ok, ports} = Agent.start_link(fn -> nil end)

    path = ["capabilities", "response_codecs", "compact_response_opcodes"]

    startup =
      NativeServer.startup_payload()
      |> update_in(path, fn codecs ->
        Map.merge(codecs, %{
          "flow_complete_and_claim_v1" => [@complete_and_claim],
          "flow_push_batch_v1" => [@push_batch]
        })
      end)
      |> put_in(["capabilities", "claim_preference"], true)

    {:ok, server} =
      NativeServer.start_link(
        owner: self(),
        response_fun: fn request ->
          case request.opcode do
            opcode when opcode in [0x0001, 0x000C] -> startup
            0x0007 -> NativeServer.topology_payload(Agent.get(ports, & &1))
            _other -> response_fun.(request)
          end
        end
      )

    port = NativeServer.port(server)
    Agent.update(ports, fn _ -> port end)
    url = "ferric://127.0.0.1:#{port}"
    {:ok, client} = FerricStore.start_link(url: url)
    on_exit(fn -> FerricStore.close(client) end)
    %{client: client, url: url}
  end

  defp fused_reply(req, :ok_empty), do: raw_fused_frame(req, <<0::16, 0x8A, 0, 1::32, 0, 0::32>>)

  defp fused_reply(req, {:ok_jobs, jobs}) do
    encoded = encode_jobs(jobs)
    raw_fused_frame(req, <<0::16, 0x8A, 0, 1::32, 0, length(jobs)::32, encoded::binary>>)
  end

  defp fused_reply(req, {:complete_error_and_jobs, {status, msg}, jobs}) do
    encoded = encode_jobs(jobs)

    body =
      <<0::16, 0x8A, 2, status::16, byte_size(msg)::32, msg::binary, 0, length(jobs)::32,
        encoded::binary>>

    raw_fused_frame(req, body)
  end

  defp fused_reply(req, {:complete_error_and_claim_error, {c_status, c_msg}, {k_status, k_msg}}) do
    body =
      <<0::16, 0x8A, 2, c_status::16, byte_size(c_msg)::32, c_msg::binary, 1, k_status::16,
        byte_size(k_msg)::32, k_msg::binary>>

    raw_fused_frame(req, body)
  end

  defp encode_jobs(jobs) do
    for {id, pk, lease, fence} <- jobs, into: <<>> do
      <<byte_size(id)::32, id::binary, byte_size(pk)::32, pk::binary, byte_size(lease)::32,
        lease::binary, fence::signed-64>>
    end
  end

  defp raw_fused_frame(%{opcode: opcode, lane_id: lane, request_id: id}, body) do
    size = byte_size(body)
    {:raw, <<"FSNP", 0x81, 0x02, lane::32, opcode::16, id::64, size::32, body::binary>>}
  end
end
