defmodule FerricStore.Flow.LoginScheduleTest do
  use ExUnit.Case, async: true

  alias FerricStore.ClientSession
  alias FerricStore.Flow.LoginSchedule
  alias FerricStore.HTTP.Error, as: HTTPError
  alias FerricStore.TemporaryLoginRenewal

  describe "max lifetime drain trigger (pure server clock)" do
    test "triggers drain whenever expires_at_ms >= max_expires_at_ms regardless of local clock skew" do
      renewal = %TemporaryLoginRenewal{
        username: "w.1",
        expires_at_ms: 1_800_000_010_000,
        max_expires_at_ms: 1_800_000_010_000
      }

      # Local wall clock 10 hours behind AND 10 hours ahead both trigger immediately.
      for wall_now_ms <- [1_800_000_010_000 - 36_000_000, 1_800_000_010_000 + 36_000_000] do
        state = LoginSchedule.new()

        assert {:drain, :max_lifetime_reached, _state} =
                 LoginSchedule.on_renewal(state, renewal, %{}, :none, 5_000, wall_now_ms, fn ->
                   0.5
                 end)
      end
    end
  end

  describe "4-tier clock-skew-safe scheduling" do
    test "Tier 1 uses server-supplied remaining_ms, server_now_ms, or ttl_ms even under huge wall-clock skew" do
      renewal = %TemporaryLoginRenewal{
        username: "w.1",
        expires_at_ms: 1_800_000_010_000,
        max_expires_at_ms: 1_800_000_100_000
      }

      skewed_wall = 1_800_000_010_000 + 7_200_000

      # remaining_ms
      assert {:schedule, 5_000, state1} =
               LoginSchedule.on_renewal(
                 LoginSchedule.new(),
                 renewal,
                 %{remaining_ms: 10_000},
                 :none,
                 1_000,
                 skewed_wall,
                 fn -> 0.5 end
               )

      assert state1.clock_precision == :exact
      assert state1.server_clock_offset_ms == 1_800_000_000_000 - 1_000

      # server_now_ms
      assert {:schedule, 5_000, state2} =
               LoginSchedule.on_renewal(
                 LoginSchedule.new(),
                 renewal,
                 %{server_now_ms: 1_800_000_000_000},
                 :none,
                 2_000,
                 skewed_wall,
                 fn -> 0.5 end
               )

      assert state2.clock_precision == :exact
      assert state2.server_clock_offset_ms == 1_800_000_000_000 - 2_000

      # ttl_ms
      assert {:schedule, 5_000, state3} =
               LoginSchedule.on_renewal(
                 LoginSchedule.new(),
                 renewal,
                 %{ttl_ms: 10_000},
                 :none,
                 3_000,
                 skewed_wall,
                 fn -> 0.5 end
               )

      assert state3.clock_precision == :exact
      assert state3.server_clock_offset_ms == 1_800_000_000_000 - 3_000
    end

    test "Tier 2a parses HTTP Date header with conservative -1000ms margin" do
      assert {:ok, 1_798_668_207_000} =
               ClientSession.parse_http_date_ms("Wed, 30 Dec 2026 22:03:27 GMT")

      assert :error = ClientSession.parse_http_date_ms("not-a-date")
      assert :error = ClientSession.parse_http_date_ms("Wed, 32 Dec 2026 22:03:27 GMT")

      clock = ClientSession.new_clock()
      mono_before = System.monotonic_time(:millisecond)

      ClientSession.observe_http_headers(clock, [
        {"content-type", "application/json"},
        {"date", "Wed, 30 Dec 2026 22:03:27 GMT"}
      ])

      mono_after = System.monotonic_time(:millisecond)
      assert {:http_date, offset_ms} = ClientSession.read_clock(clock)
      expected_server_now = 1_798_668_207_000 + 1_000
      assert offset_ms >= expected_server_now - mono_after
      assert offset_ms <= expected_server_now - mono_before

      # Verify a truncated HTTP Date (server_now = date_ms + 900) with 2s TTL
      # schedules conservatively (< 2_000 ms), never overestimating remaining TTL.
      mono_now = 5_000
      truncated_date_ms = 1_798_668_207_000
      true_server_now = truncated_date_ms + 900
      ClientSession.record_http_date(clock, truncated_date_ms, mono_now)
      reading = ClientSession.read_clock(clock)

      renewal = %TemporaryLoginRenewal{
        username: "w.1",
        expires_at_ms: true_server_now + 2_000,
        max_expires_at_ms: true_server_now + 6_000
      }

      assert {:schedule, delay_ms, _state} =
               LoginSchedule.on_renewal(
                 LoginSchedule.new(),
                 renewal,
                 %{},
                 reading,
                 mono_now,
                 0,
                 fn -> 1.0 end
               )

      assert delay_ms <= 1_200
    end

    test "Tier 2b calibrates exact server clock from claimed Flow lease_expires_at_ms or lease_deadline_ms and reschedules sooner" do
      # Start uncalibrated with wall clock behind by 2 hours (proven skew, safe fallback ~5s)
      server_now = 1_800_000_000_000

      renewal = %TemporaryLoginRenewal{
        username: "w.1",
        expires_at_ms: server_now + 2_000,
        max_expires_at_ms: server_now + 60_000
      }

      {:schedule, initial_delay, state} =
        LoginSchedule.on_renewal(
          LoginSchedule.new(),
          renewal,
          %{},
          :none,
          10_000,
          server_now - 7_200_000,
          fn -> 0.5 end
        )

      # Client wall clock is 2h behind -> Tier 4 sees wall_rem=7_202_000 (<=7d), clamped to
      # headroom 58_000ms, which is far too late for the true 2_000ms TTL until Flow claim calibrates!
      assert initial_delay == 58_000

      # Now worker claims a Flow with lease_expires_at_ms (or lease_deadline_ms) at mono=10_100
      jobs = [%{"id" => "j1", "lease_expires_at_ms" => server_now + 30_100}]

      assert {:reschedule, new_delay, calibrated} =
               LoginSchedule.on_claim(state, jobs, 30_000, 10_100, fn -> 0.5 end)

      assert calibrated.clock_precision == :exact

      # Server now is server_now + 100, expires_at_ms is server_now + 2_000 -> remaining = 1_900 -> 0.5 * 1_900 = 950
      assert new_delay == 950

      # Also works with ferricstore2's actual lease_deadline_ms field
      jobs2 = [%{"id" => "j2", "lease_deadline_ms" => server_now + 30_200}]

      assert {:keep, calibrated2} =
               LoginSchedule.on_claim(calibrated, jobs2, 30_000, 10_200, fn -> 0.5 end)

      assert calibrated2.clock_precision == :exact
    end

    test "Tier 3 uses anchored monotonic clock exclusively after calibration, immune to wall-clock jumps" do
      server_now = 1_800_000_000_000

      renewal1 = %TemporaryLoginRenewal{
        username: "w.1",
        expires_at_ms: server_now + 10_000,
        max_expires_at_ms: server_now + 100_000
      }

      {:schedule, 5_000, state} =
        LoginSchedule.on_renewal(
          LoginSchedule.new(),
          renewal1,
          %{server_now_ms: server_now},
          :none,
          1_000,
          0,
          fn -> 0.5 end
        )

      # Next renewal 5_000ms later (mono=6_000), server returns no server_now_ms, wall clock jumped wildly!
      renewal2 = %TemporaryLoginRenewal{
        username: "w.1",
        expires_at_ms: server_now + 15_000,
        max_expires_at_ms: server_now + 100_000
      }

      assert {:schedule, 5_000, _state2} =
               LoginSchedule.on_renewal(
                 state,
                 renewal2,
                 %{},
                 :none,
                 6_000,
                 server_now + 999_999_999,
                 fn -> 0.5 end
               )
    end

    test "Tier 4 uses wall_rem when in range (0..604_800_000) and falls back safely when out of range" do
      server_now = 1_800_000_000_000

      renewal = %TemporaryLoginRenewal{
        username: "w.1",
        expires_at_ms: server_now + 20_000,
        max_expires_at_ms: server_now + 100_000
      }

      # In range -> uses wall_rem = 20_000 -> delay = 10_000 at rng=0.5
      assert {:schedule, 10_000, _} =
               LoginSchedule.on_renewal(
                 LoginSchedule.new(),
                 renewal,
                 %{},
                 :none,
                 1_000,
                 server_now,
                 fn -> 0.5 end
               )

      # Client wall clock ahead (wall_rem <= 0) -> proven skew -> safe fallback <= 10_000
      assert {:schedule, delay_ahead, _} =
               LoginSchedule.on_renewal(
                 LoginSchedule.new(),
                 renewal,
                 %{},
                 :none,
                 1_000,
                 server_now + 60_000,
                 fn -> 0.5 end
               )

      assert delay_ahead in 4_000..6_000

      # Client wall clock way behind (wall_rem > 604_800_000) -> proven skew -> safe fallback
      assert {:schedule, delay_behind, _} =
               LoginSchedule.on_renewal(
                 LoginSchedule.new(),
                 renewal,
                 %{},
                 :none,
                 1_000,
                 server_now - 700_000_000,
                 fn -> 0.5 end
               )

      assert delay_behind in 4_000..6_000
    end

    test "delay jitter spans [0.40, 0.60] of remaining_ms and clamps to headroom" do
      server_now = 1_800_000_000_000

      renewal = %TemporaryLoginRenewal{
        username: "w.1",
        expires_at_ms: server_now + 10_000,
        max_expires_at_ms: server_now + 100_000
      }

      assert {:schedule, 4_000, _} =
               LoginSchedule.on_renewal(
                 LoginSchedule.new(),
                 renewal,
                 %{remaining_ms: 10_000},
                 :none,
                 0,
                 server_now,
                 fn -> 0.0 end
               )

      assert {:schedule, 6_000, _} =
               LoginSchedule.on_renewal(
                 LoginSchedule.new(),
                 renewal,
                 %{remaining_ms: 10_000},
                 :none,
                 0,
                 server_now,
                 fn -> 1.0 end
               )

      # Small headroom clamps delay to max(100, min(delay_ms, headroom_ms))
      tight_renewal = %TemporaryLoginRenewal{
        username: "w.1",
        expires_at_ms: server_now + 10_000,
        max_expires_at_ms: server_now + 11_500
      }

      assert {:schedule, 1_500, _} =
               LoginSchedule.on_renewal(
                 LoginSchedule.new(),
                 tight_renewal,
                 %{remaining_ms: 10_000},
                 :none,
                 0,
                 server_now,
                 fn -> 0.5 end
               )

      tiny_headroom = %{tight_renewal | max_expires_at_ms: server_now + 10_030}

      assert {:schedule, 100, _} =
               LoginSchedule.on_renewal(
                 LoginSchedule.new(),
                 tiny_headroom,
                 %{remaining_ms: 10_000},
                 :none,
                 0,
                 server_now,
                 fn -> 0.5 end
               )
    end
  end

  describe "retry backoff and error classification" do
    test "exponential backoff follows 1s -> 2s -> 4s -> 8s -> 16s -> 30s cap" do
      delays = for failures <- 1..8, do: LoginSchedule.retry_backoff_ms(failures)
      assert delays == [1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000, 30_000]
    end

    test "classifies permanent refusals, transient failures, and active revocations accurately" do
      # Probe permanent disables
      for reason <- [
            {:noperm, %{"message" => "NOPERM cannot run acl.renew"}},
            {:error, %{"message" => "ERR no temporary login 'admin'"}},
            {:temporary_logins_unsupported, %{reason: :server_too_old, message: "old"}},
            {:temporary_logins_unsupported,
             %{reason: :format_level_upgrade_required, message: "level 4"}},
            {:error, "ERR unknown subcommand 'renew'"},
            {:error, "ERR ACL ISSUE needs format level 4; send CLUSTER.UPGRADE FINALIZE"},
            %HTTPError{message: "forbidden", status_code: 403, error_code: "noperm"}
          ] do
        assert LoginSchedule.classify_error(reason, :probing) == :disable,
               "expected :disable on probe for #{inspect(reason)}"
      end

      # Active revocations
      for reason <- [
            {:auth, %{"message" => "WRONGPASS invalid username-password pair"}},
            {:auth, %{"message" => "NOAUTH Authentication required"}},
            {:error, %{"message" => "ERR no temporary login 'w.1'; issue another"}},
            {:noperm, %{"message" => "NOPERM"}},
            {:retry_failed, {:transport_failed, {:connection_down, :closed}},
             {:auth, %{"message" => "WRONGPASS invalid"}}},
            %HTTPError{
              message: "unauthenticated",
              status_code: 401,
              error_code: "unauthenticated"
            }
          ] do
        assert LoginSchedule.classify_error(reason, :active) == :revoked_or_expired,
               "expected :revoked_or_expired when active for #{inspect(reason)}"
      end

      # Transient errors in both probe and active
      for phase <- [:probing, :active],
          reason <- [
            {:busy, %{"message" => "BUSY server busy"}},
            {:reroute, %{"message" => "REROUTE"}},
            {:error, %{"message" => "ERR flow store unavailable"}},
            :timeout,
            {:transport_failed, {:connection_down, :closed}},
            {:connect_failed, :econnrefused},
            {:retry_failed, {:connect_failed, :econnrefused}, {:busy, %{"message" => "BUSY"}}},
            %HTTPError{message: "unavailable", status_code: 503, retryable: true}
          ] do
        assert LoginSchedule.classify_error(reason, phase) == :transient,
               "expected :transient in #{phase} for #{inspect(reason)}"
      end
    end
  end
end
