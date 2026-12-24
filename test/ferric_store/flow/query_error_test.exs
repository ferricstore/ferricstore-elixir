defmodule FerricStore.Flow.QueryErrorTest do
  use ExUnit.Case, async: true

  alias FerricStore.Flow
  alias FerricStore.Flow.{QueryError, QueryResponse}
  alias FerricStore.HTTP.Error, as: HTTPError
  alias FerricStore.{Result, SDK}

  defp diagnostic_map(overrides \\ %{}) do
    Map.merge(
      %{
        "code" => "unsupported_field",
        "message" => "unsupported query field",
        "detail" => "Use a supported field.",
        "hint" => "See context.supported_fields.",
        "retryable" => false,
        "safe_to_retry" => false,
        "retry_after_ms" => 0,
        "position" => %{"byte" => 18, "line" => 1, "column" => 19},
        "context" => %{"supported_fields" => ["partition_key", "run_id", "type"]}
      },
      overrides
    )
  end

  describe "Exception.message/1 for FerricStore.Flow.QueryError" do
    test "formats message, code, position, detail, and hint" do
      error = %QueryError{
        code: "unsupported_field",
        message: "unsupported query field",
        detail: "Use a supported field.",
        hint: "See context.supported_fields.",
        position: %{line: 1, column: 19, byte: 18}
      }

      assert Exception.message(error) ==
               "unsupported query field [unsupported_field] (line 1, column 19, byte 18): " <>
                 "Use a supported field. Hint: See context.supported_fields."

      assert error.message == "unsupported query field"
    end

    test "formats cleanly without position, detail, or hint" do
      minimal = %QueryError{
        code: "unsupported_query_shape",
        message: "unsupported query shape"
      }

      assert Exception.message(minimal) == "unsupported query shape [unsupported_query_shape]"

      detail_only = %QueryError{
        code: "unsupported_query_shape",
        message: "unsupported query shape",
        detail: "missing partition_key equality predicate"
      }

      assert Exception.message(detail_only) ==
               "unsupported query shape [unsupported_query_shape]: " <>
                 "missing partition_key equality predicate"

      hint_only = %QueryError{
        code: "unsupported_query_shape",
        message: "unsupported query shape",
        hint: "Add partition_key = @partition to WHERE."
      }

      assert Exception.message(hint_only) ==
               "unsupported query shape [unsupported_query_shape]. " <>
                 "Hint: Add partition_key = @partition to WHERE."

      unpunctuated_detail = %QueryError{
        code: "unsupported_query_shape",
        message: "unsupported query shape",
        detail: "LIMIT cannot be parameterized",
        hint: "Use an integer literal between 1 and 100."
      }

      assert Exception.message(unpunctuated_detail) ==
               "unsupported query shape [unsupported_query_shape]: " <>
                 "LIMIT cannot be parameterized. " <>
                 "Hint: Use an integer literal between 1 and 100."
    end

    test "omits blank detail and hint and handles missing message or code" do
      blank_extras = %QueryError{
        code: "query_syntax_error",
        message: "unexpected token",
        position: %{line: 2, column: 5, byte: 24},
        detail: "   ",
        hint: ""
      }

      assert Exception.message(blank_extras) ==
               "unexpected token [query_syntax_error] (line 2, column 5, byte 24)"

      code_only = %QueryError{
        code: "query_syntax_error",
        position: %{line: 2, column: 5, byte: 24}
      }

      assert Exception.message(code_only) == "[query_syntax_error] (line 2, column 5, byte 24)"
      assert Exception.message(%QueryError{}) == "FQL query error"
    end
  end

  describe "HTTP.Error query diagnostic decoding" do
    test "decodes %FerricStore.HTTP.Error{details: ...} into %QueryError{}" do
      diagnostic = diagnostic_map()

      http_error = %HTTPError{
        message: "unsupported query field",
        status_code: 400,
        error_code: "unsupported_field",
        details: diagnostic,
        reason: {:http_status, 400},
        retryable: false,
        safe_to_retry: false,
        delivery: :rejected
      }

      assert {:ok,
              %QueryError{
                code: "unsupported_field",
                message: "unsupported query field",
                detail: "Use a supported field.",
                hint: "See context.supported_fields.",
                position: %{line: 1, column: 19, byte: 18},
                context: %{"supported_fields" => ["partition_key", "run_id", "type"]},
                raw: ^http_error
              }} = QueryResponse.diagnostic(http_error)

      wrapped = %FerricStore.Error{message: "http error", raw: http_error}

      assert {:ok, %QueryError{code: "unsupported_field", raw: ^wrapped}} =
               QueryResponse.diagnostic(wrapped)
    end

    test "fails closed when %FerricStore.HTTP.Error{} does not contain a valid diagnostic" do
      for details <- [nil, %{}, %{"code" => "bad_request", "message" => "missing fields"}] do
        http_error = %HTTPError{
          message: "HTTP command request failed with status 400",
          status_code: 400,
          error_code: "bad_request",
          details: details,
          reason: {:http_status, 400}
        }

        assert :error = QueryResponse.diagnostic(http_error)
      end
    end

    test "Flow.query/4 over HTTP decodes a non-2xx gateway diagnostic into %QueryError{}" do
      bypass = Bypass.open()
      url = "http://127.0.0.1:#{bypass.port}"
      diagnostic = diagnostic_map()

      Bypass.expect_once(bypass, "POST", "/v1/commands", fn conn ->
        body = Jason.encode!(%{"error" => diagnostic})
        Plug.Conn.send_resp(conn, 400, body)
      end)

      {:ok, client} = SDK.from_url(url)
      on_exit(fn -> SDK.close(client) end)

      assert {:error,
              %QueryError{
                code: "unsupported_field",
                position: %{line: 1, column: 19, byte: 18},
                raw: %HTTPError{status_code: 400}
              } = error} = Flow.query(client, "FROM runs WHERE nope = 1 RETURN RECORD")

      assert Exception.message(error) =~ "[unsupported_field]"
      assert Exception.message(error) =~ "(line 1, column 19, byte 18)"
      assert Exception.message(error) =~ "Hint: See context.supported_fields."
    end

    test "Flow.query/4 over HTTP preserves %FerricStore.HTTP.Error{} when not a diagnostic" do
      bypass = Bypass.open()
      url = "http://127.0.0.1:#{bypass.port}"

      Bypass.expect_once(bypass, "POST", "/v1/commands", fn conn ->
        body = Jason.encode!(%{"error" => %{"code" => "unauthorized", "message" => "denied"}})
        Plug.Conn.send_resp(conn, 401, body)
      end)

      {:ok, client} = SDK.from_url(url)
      on_exit(fn -> SDK.close(client) end)

      assert {:error, %HTTPError{status_code: 401, error_code: "unauthorized"}} =
               Flow.query(client, "FROM runs WHERE run_id = @id RETURN RECORD", %{"id" => "r1"})
    end
  end

  describe "human-readable client-side validation messages" do
    test "formats flow query validation errors cleanly while preserving raw tuples" do
      cases = [
        {{:invalid_flow_query, :empty_query}, "non-empty UTF-8 string"},
        {{:invalid_flow_query, :invalid_utf8}, "valid UTF-8"},
        {{:invalid_flow_query, :too_large}, "maximum allowed byte size"},
        {{:invalid_flow_query, :expected_binary}, "binary string"},
        {{:invalid_flow_query, :explain_requires_dedicated_api}, "explain/4"},
        {{:invalid_flow_query, :already_explain}, "leading EXPLAIN"},
        {{:invalid_flow_query, :too_many_predicates}, "12 predicates"},
        {{:invalid_flow_query_parameters, :too_many}, "64 parameters"},
        {{:invalid_flow_query_parameters, :expected_map}, "params must be a map"},
        {{:invalid_flow_query_parameter, "bad name", :name}, "ASCII [A-Za-z0-9_.-]"},
        {{:invalid_flow_query_parameter, "id", :size}, "65,535 bytes"},
        {{:invalid_flow_query_parameter, "bad", :type}, "string, boolean, 64-bit integer"},
        {{:invalid_flow_query_index_id, "bad\n"}, "ASCII [A-Za-z0-9_.:-]"},
        {{:invalid_flow_query_option, :partition_key}, "partition_key is required"},
        {{:invalid_flow_query_option, :bounded_source}, "indexed attribute predicate"},
        {{:invalid_flow_query_option, :missing_metadata_predicate}, ":attributes or :state_meta"},
        {{:invalid_flow_query_option, :state_meta_requires_type}, "concrete :type"}
      ]

      for {raw, expected_substring} <- cases do
        assert {:error, %FerricStore.Error{message: message, raw: ^raw}} = Result.error(raw)
        assert message =~ expected_substring
      end
    end

    test "formats wrapped QueryError using Exception.message/1" do
      query_error = %QueryError{
        code: "unsupported_query_shape",
        message: "unsupported query shape",
        hint: "Add partition_key = @partition."
      }

      assert {:error, %FerricStore.Error{message: message, raw: ^query_error}} =
               Result.error(query_error)

      assert message == Exception.message(query_error)
    end
  end
end
