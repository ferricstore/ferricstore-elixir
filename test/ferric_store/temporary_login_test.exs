defmodule FerricStore.TemporaryLoginTest do
  use ExUnit.Case, async: true

  alias FerricStore.ACL.TemporaryLogins

  alias FerricStore.{
    Error,
    FailureFormatter,
    IssuedTemporaryLogin,
    LoginExpiringEvent,
    TemporaryLogin,
    TemporaryLoginRenewal
  }

  alias FerricStore.Test.NativeServer

  describe "TemporaryLogin struct and password redaction" do
    test "redacts password in inspect, pretty inspect, to_string, interpolation, and failure formatting" do
      secret = "super-secret-temporary-password-9f3a8c"

      login = %TemporaryLogin{
        username: "mailer.abc123",
        password: secret,
        expires_at_ms: 1_798_668_314_062,
        max_expires_at_ms: 1_798_668_374_062
      }

      assert TemporaryLogin.can_self_renew?(login) == true
      assert login.password == secret

      rendered = [
        inspect(login),
        inspect(login, pretty: true, limit: :infinity),
        to_string(login),
        "#{login}",
        FailureFormatter.inspect_term(login),
        inspect({:wrapped, login})
      ]

      for text <- rendered do
        refute String.contains?(text, secret), "password leaked into: #{text}"
      end

      assert inspect(login) =~ "[REDACTED]"
      assert inspect(login) =~ "mailer.abc123"
    end

    test "can_self_renew?/1 is false when max_expires_at_ms is nil" do
      login = %TemporaryLogin{
        username: "mailer.abc123",
        password: "secret",
        expires_at_ms: 1_798_668_314_062,
        max_expires_at_ms: nil
      }

      refute TemporaryLogin.can_self_renew?(login)
    end

    test "TemporaryLoginRenewal.reached_max?/1 and can_self_renew?/1" do
      active = %TemporaryLoginRenewal{
        username: "w.1",
        expires_at_ms: 100,
        max_expires_at_ms: 200
      }

      at_max = %TemporaryLoginRenewal{
        username: "w.1",
        expires_at_ms: 200,
        max_expires_at_ms: 200
      }

      no_max = %TemporaryLoginRenewal{
        username: "w.1",
        expires_at_ms: 100,
        max_expires_at_ms: nil
      }

      assert TemporaryLoginRenewal.can_self_renew?(active)
      refute TemporaryLoginRenewal.reached_max?(active)
      assert TemporaryLoginRenewal.reached_max?(at_max)
      refute TemporaryLoginRenewal.can_self_renew?(no_max)
      refute TemporaryLoginRenewal.reached_max?(no_max)
    end

    test "IssuedTemporaryLogin.can_self_renew?/1" do
      renewable = %IssuedTemporaryLogin{
        username: "w.1",
        issuer: "scaler",
        expires_at_ms: 100,
        max_expires_at_ms: 200,
        rules: "~acme:* +@worker"
      }

      fixed = %{renewable | max_expires_at_ms: nil}

      assert IssuedTemporaryLogin.can_self_renew?(renewable)
      refute IssuedTemporaryLogin.can_self_renew?(fixed)
    end

    test "LoginExpiringEvent never includes a password field" do
      event = %LoginExpiringEvent{
        username: "w.1",
        expires_at_ms: 100,
        max_expires_at_ms: 100,
        reason: :max_lifetime_reached
      }

      refute Map.has_key?(event, :password)
      assert event.reason == :max_lifetime_reached
    end
  end

  describe "wire contract and client-side validation" do
    setup do
      {:ok, responder} = Agent.start_link(fn -> fn _cmd -> "OK" end end)
      {:ok, ports} = Agent.start_link(fn -> nil end)

      {:ok, server} =
        NativeServer.start_link(
          owner: self(),
          response_fun: fn
            %{opcode: 0x0007} ->
              NativeServer.topology_payload(Agent.get(ports, & &1))

            %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
              NativeServer.startup_payload()

            %{opcode: 0x0100, payload: %{"command" => "ACL", "args" => args}} ->
              fun = Agent.get(responder, & &1)
              fun.(args)

            _other ->
              "OK"
          end
        )

      port = NativeServer.port(server)
      Agent.update(ports, fn _ -> port end)
      {:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:#{port}")
      on_exit(fn -> FerricStore.close(client) end)

      {:ok, client: client, responder: responder}
    end

    test "issue_temporary_login encodes decimal strings and separate TYPE pairs", %{
      client: client,
      responder: responder
    } do
      parent = self()

      Agent.update(responder, fn _ ->
        fn args ->
          send(parent, {:acl_args, args})

          %{
            "username" => "mailer.xyz",
            "password" => "secret-pass-123",
            "expires_at_ms" => 10_000,
            "max_expires_at_ms" => 60_000
          }
        end
      end)

      login =
        FerricStore.issue_temporary_login(client,
          ttl_seconds: 600,
          max_seconds: 3_600,
          name: "mailer_1.prod-a",
          types: ["mail", "sms", "trip"],
          rules: ["~acme:*", "+@worker"]
        )

      assert %TemporaryLogin{
               username: "mailer.xyz",
               password: "secret-pass-123",
               expires_at_ms: 10_000,
               max_expires_at_ms: 60_000
             } = login

      assert_receive {:acl_args,
                      [
                        "ISSUE",
                        "TTL",
                        "600",
                        "MAX",
                        "3600",
                        "NAME",
                        "mailer_1.prod-a",
                        "TYPE",
                        "mail",
                        "TYPE",
                        "sms",
                        "TYPE",
                        "trip",
                        "~acme:*",
                        "+@worker"
                      ]}
    end

    test "issue_temporary_login omits optional MAX, NAME, and TYPE when absent", %{
      client: client,
      responder: responder
    } do
      parent = self()

      Agent.update(responder, fn _ ->
        fn args ->
          send(parent, {:acl_args, args})

          %{
            "username" => "login.abc",
            "password" => "secret-pass",
            "expires_at_ms" => 10_000,
            "max_expires_at_ms" => nil
          }
        end
      end)

      assert {:ok, %TemporaryLogin{max_expires_at_ms: nil}} =
               TemporaryLogins.issue(client, ttl_seconds: 60, rules: ["+@worker"])

      assert_receive {:acl_args, ["ISSUE", "TTL", "60", "+@worker"]}
    end

    test "issue_temporary_login validates all options locally before sending", %{
      client: client,
      responder: responder
    } do
      parent = self()

      Agent.update(responder, fn _ ->
        fn args ->
          send(parent, {:unexpected_send, args})
          "OK"
        end
      end)

      invalid_cases = [
        [],
        [rules: ["+@worker"]],
        [ttl_seconds: 0, rules: ["+@worker"]],
        [ttl_seconds: -5, rules: ["+@worker"]],
        [ttl_seconds: 604_801, rules: ["+@worker"]],
        [ttl_seconds: "60", rules: ["+@worker"]],
        [ttl_seconds: 60, max_seconds: 59, rules: ["+@worker"]],
        [ttl_seconds: 60, max_seconds: 604_801, rules: ["+@worker"]],
        [ttl_seconds: 60, max_seconds: "120", rules: ["+@worker"]],
        [ttl_seconds: 60, name: "", rules: ["+@worker"]],
        [ttl_seconds: 60, name: String.duplicate("a", 65), rules: ["+@worker"]],
        [ttl_seconds: 60, name: "bad name", rules: ["+@worker"]],
        [ttl_seconds: 60, name: "bad/name", rules: ["+@worker"]],
        [ttl_seconds: 60, types: "mail", rules: ["+@worker"]],
        [ttl_seconds: 60, types: [""], rules: ["+@worker"]],
        [ttl_seconds: 60, types: [String.duplicate("t", 129)], rules: ["+@worker"]],
        [ttl_seconds: 60, rules: []],
        [ttl_seconds: 60, rules: [""]],
        [ttl_seconds: 60, rules: "+@worker"],
        [ttl_seconds: 60, rules: ["+@worker"], unknown_opt: true]
      ]

      for opts <- invalid_cases do
        assert {:error, %Error{}} = FerricStore.issue_temporary_login(client, opts),
               "expected error for #{inspect(opts)}"
      end

      refute_receive {:unexpected_send, _}
    end

    test "renew_temporary_login encodes decimal TTL and decodes renewal with optional clock hints",
         %{client: client, responder: responder} do
      parent = self()

      Agent.update(responder, fn _ ->
        fn args ->
          send(parent, {:acl_args, args})

          %{
            "username" => "mailer.xyz",
            "expires_at_ms" => 25_000,
            "max_expires_at_ms" => 60_000,
            "server_now_ms" => 15_000,
            "ttl_ms" => 10_000,
            "remaining_ms" => 10_000
          }
        end
      end)

      assert %TemporaryLoginRenewal{
               username: "mailer.xyz",
               expires_at_ms: 25_000,
               max_expires_at_ms: 60_000
             } = FerricStore.renew_temporary_login(client, "mailer.xyz", 1200)

      assert_receive {:acl_args, ["RENEW", "mailer.xyz", "TTL", "1200"]}

      assert {:ok, %TemporaryLoginRenewal{},
              %{server_now_ms: 15_000, ttl_ms: 10_000, remaining_ms: 10_000}} =
               TemporaryLogins.renew_with_clock(client, "mailer.xyz", 604_800)

      assert_receive {:acl_args, ["RENEW", "mailer.xyz", "TTL", "604800"]}

      assert {:error, %Error{}} = FerricStore.renew_temporary_login(client, "", 60)
      assert {:error, %Error{}} = FerricStore.renew_temporary_login(client, "w.1", 0)
      assert {:error, %Error{}} = FerricStore.renew_temporary_login(client, "w.1", 604_801)
    end

    test "revoke_temporary_logins supports single username, list, :all, and issued_by", %{
      client: client,
      responder: responder
    } do
      parent = self()

      Agent.update(responder, fn _ ->
        fn args ->
          send(parent, {:acl_args, args})
          2
        end
      end)

      assert 2 == FerricStore.revoke_temporary_logins(client, "w.1")
      assert_receive {:acl_args, ["REVOKE", "w.1"]}

      assert 2 == FerricStore.revoke_temporary_logins(client, ["w.1", "w.2"])
      assert_receive {:acl_args, ["REVOKE", "w.1", "w.2"]}

      assert 2 == FerricStore.revoke_temporary_logins(client, :all)
      assert_receive {:acl_args, ["REVOKE", "ALL"]}

      assert 2 == FerricStore.revoke_temporary_logins(client, all: true)
      assert_receive {:acl_args, ["REVOKE", "ALL"]}

      assert 2 == FerricStore.revoke_temporary_logins(client, all: true, issued_by: "scaler")
      assert_receive {:acl_args, ["REVOKE", "ALL", "BY", "scaler"]}

      assert 2 == FerricStore.revoke_temporary_logins(client, :all, issued_by: "scaler")
      assert_receive {:acl_args, ["REVOKE", "ALL", "BY", "scaler"]}

      assert {:error, %Error{}} = FerricStore.revoke_temporary_logins(client, [])
      assert {:error, %Error{}} = FerricStore.revoke_temporary_logins(client, "")
      assert {:error, %Error{}} = FerricStore.revoke_temporary_logins(client, [""])
      assert {:error, %Error{}} = FerricStore.revoke_temporary_logins(client, all: false)
    end

    test "list_temporary_logins supports own, all, and issued_by", %{
      client: client,
      responder: responder
    } do
      parent = self()

      Agent.update(responder, fn _ ->
        fn args ->
          send(parent, {:acl_args, args})

          [
            %{
              "username" => "w.1",
              "issuer" => "scaler",
              "expires_at_ms" => 20_000,
              "max_expires_at_ms" => 60_000,
              "rules" => "type mail ~acme:* +@worker"
            }
          ]
        end
      end)

      assert [
               %IssuedTemporaryLogin{
                 username: "w.1",
                 issuer: "scaler",
                 expires_at_ms: 20_000,
                 max_expires_at_ms: 60_000,
                 rules: "type mail ~acme:* +@worker"
               }
             ] = FerricStore.list_temporary_logins(client)

      assert_receive {:acl_args, ["ISSUED"]}

      assert [%IssuedTemporaryLogin{}] = FerricStore.list_temporary_logins(client, all: true)
      assert_receive {:acl_args, ["ISSUED", "ALL"]}

      assert [%IssuedTemporaryLogin{}] =
               FerricStore.list_temporary_logins(client, issued_by: "scaler")

      assert_receive {:acl_args, ["ISSUED", "BY", "scaler"]}

      assert {:error, %Error{}} =
               FerricStore.list_temporary_logins(client, all: true, issued_by: "scaler")

      assert {:error, %Error{}} = FerricStore.list_temporary_logins(client, issued_by: "")
    end

    test "older servers and unfinalized upgraded clusters return clear non-retryable errors", %{
      client: client,
      responder: responder
    } do
      parent = self()

      Agent.update(responder, fn _ ->
        fn args ->
          send(parent, {:call, args})

          {:reply, %{"code" => "error", "message" => "ERR unknown subcommand 'issue'"}, status: 1}
        end
      end)

      assert {:error, %Error{message: msg, raw: {:temporary_logins_unsupported, details}}} =
               FerricStore.issue_temporary_login(client, ttl_seconds: 60, rules: ["+@worker"])

      assert msg =~ "0.2.17"
      assert details.reason == :server_too_old
      assert details.retryable == false
      assert_receive {:call, ["ISSUE" | _]}
      refute_receive {:call, _}, 50

      Agent.update(responder, fn _ ->
        fn args ->
          send(parent, {:call, args})

          {:reply,
           %{
             "code" => "error",
             "message" =>
               "ERR ACL ISSUE needs format level 4 (cluster is at 3); send CLUSTER.UPGRADE FINALIZE"
           }, status: 1}
        end
      end)

      assert {:error, %Error{message: msg2, raw: {:temporary_logins_unsupported, details2}}} =
               FerricStore.issue_temporary_login(client, ttl_seconds: 60, rules: ["+@worker"])

      assert msg2 =~ "CLUSTER.UPGRADE FINALIZE"
      assert msg2 =~ "format level 4"
      assert details2.reason == :format_level_upgrade_required
      assert details2.retryable == false
      assert_receive {:call, ["ISSUE" | _]}
      refute_receive {:call, _}, 50
    end
  end
end
