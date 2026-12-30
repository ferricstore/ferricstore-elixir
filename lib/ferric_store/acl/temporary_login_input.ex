defmodule FerricStore.ACL.TemporaryLoginInput do
  @moduledoc false

  @max_ttl_seconds 604_800
  @max_name_bytes 64
  @max_type_bytes 128
  @name_regex ~r/\A[A-Za-z0-9._-]+\z/
  @request_option_keys [:timeout, :call_timeout, :lane_id, :endpoint, :request_context]
  @issue_option_keys [:ttl_seconds, :max_seconds, :name, :types, :rules | @request_option_keys]
  @list_option_keys [:all, :issued_by | @request_option_keys]
  @revoke_option_keys [:all, :issued_by, :username, :usernames | @request_option_keys]

  @spec issue_args(term()) :: {:ok, [binary()], keyword()} | {:error, term()}
  def issue_args(opts) when is_list(opts) do
    with :ok <- validate_keyword_options(opts, @issue_option_keys),
         {:ok, ttl_seconds} <- validate_ttl(Keyword.fetch(opts, :ttl_seconds)),
         {:ok, max_seconds} <- validate_max(Keyword.get(opts, :max_seconds), ttl_seconds),
         {:ok, name} <- validate_name(Keyword.get(opts, :name)),
         {:ok, types} <- validate_types(Keyword.get(opts, :types, [])),
         {:ok, rules} <- validate_rules(Keyword.fetch(opts, :rules)) do
      args =
        ["ISSUE", "TTL", Integer.to_string(ttl_seconds)]
        |> maybe_append_max(max_seconds)
        |> maybe_append_name(name)
        |> append_types(types)
        |> Kernel.++(rules)

      {:ok, args, Keyword.take(opts, @request_option_keys)}
    end
  end

  def issue_args(other), do: invalid(:opts, other)

  @spec renew_args(term(), term(), term()) :: {:ok, [binary()], keyword()} | {:error, term()}
  def renew_args(username, ttl_seconds, opts) when is_list(opts) do
    with :ok <- validate_keyword_options(opts, @request_option_keys),
         {:ok, username} <- validate_username(username),
         {:ok, ttl_seconds} <- validate_ttl({:ok, ttl_seconds}) do
      {:ok, ["RENEW", username, "TTL", Integer.to_string(ttl_seconds)],
       Keyword.take(opts, @request_option_keys)}
    end
  end

  def renew_args(_username, _ttl_seconds, opts), do: invalid(:opts, opts)

  @spec revoke_args(term(), term()) :: {:ok, [binary()], keyword()} | {:error, term()}
  def revoke_args(target, opts) when is_list(opts) do
    case target do
      :all ->
        revoke_all_args(opts)

      username when is_binary(username) ->
        with :ok <- validate_keyword_options(opts, @request_option_keys),
             {:ok, username} <- validate_username(username) do
          {:ok, ["REVOKE", username], Keyword.take(opts, @request_option_keys)}
        end

      [] ->
        invalid(:usernames, [])

      [_ | _] = list ->
        if Keyword.keyword?(list),
          do: revoke_keyword_args(Keyword.merge(list, opts)),
          else: revoke_username_list(list, opts)

      other ->
        invalid(:target, other)
    end
  end

  def revoke_args(_target, opts), do: invalid(:opts, opts)

  @spec list_args(term()) :: {:ok, [binary()], keyword()} | {:error, term()}
  def list_args(opts) when is_list(opts) do
    with :ok <- validate_keyword_options(opts, @list_option_keys),
         {:ok, all?} <- validate_boolean(Keyword.get(opts, :all, false), :all),
         {:ok, issuer} <- validate_optional_issuer(Keyword.get(opts, :issued_by)) do
      case {all?, issuer} do
        {true, issuer} when is_binary(issuer) ->
          invalid(:issued_by, :mutually_exclusive_with_all)

        {true, nil} ->
          {:ok, ["ISSUED", "ALL"], Keyword.take(opts, @request_option_keys)}

        {false, issuer} when is_binary(issuer) ->
          {:ok, ["ISSUED", "BY", issuer], Keyword.take(opts, @request_option_keys)}

        {false, nil} ->
          {:ok, ["ISSUED"], Keyword.take(opts, @request_option_keys)}
      end
    end
  end

  def list_args(other), do: invalid(:opts, other)

  defp revoke_all_args(opts) do
    with :ok <- validate_keyword_options(opts, [:issued_by | @request_option_keys]),
         {:ok, issuer} <- validate_optional_issuer(Keyword.get(opts, :issued_by)) do
      args = if is_binary(issuer), do: ["REVOKE", "ALL", "BY", issuer], else: ["REVOKE", "ALL"]
      {:ok, args, Keyword.take(opts, @request_option_keys)}
    end
  end

  defp revoke_username_list(usernames, opts) do
    with :ok <- validate_keyword_options(opts, @request_option_keys),
         {:ok, usernames} <- validate_nonempty_binaries(usernames, :usernames) do
      {:ok, ["REVOKE" | usernames], Keyword.take(opts, @request_option_keys)}
    end
  end

  defp revoke_keyword_args(opts) do
    with :ok <- validate_keyword_options(opts, @revoke_option_keys),
         {:ok, all?} <- validate_boolean(Keyword.get(opts, :all, false), :all),
         {:ok, issuer} <- validate_optional_issuer(Keyword.get(opts, :issued_by)) do
      resolve_revoke_options(opts, all?, issuer, Keyword.take(opts, @request_option_keys))
    end
  end

  defp resolve_revoke_options(opts, true, issuer, req_opts) do
    if has_user_option?(opts) do
      invalid(:all, :mutually_exclusive_with_usernames)
    else
      args = if is_binary(issuer), do: ["REVOKE", "ALL", "BY", issuer], else: ["REVOKE", "ALL"]
      {:ok, args, req_opts}
    end
  end

  defp resolve_revoke_options(opts, false, issuer, req_opts) when is_binary(issuer) do
    if has_user_option?(opts) or Keyword.get(opts, :all) == false,
      do: invalid(:all, Keyword.get(opts, :all)),
      else: {:ok, ["REVOKE", "ALL", "BY", issuer], req_opts}
  end

  defp resolve_revoke_options(opts, false, nil, req_opts) do
    case {Keyword.fetch(opts, :username), Keyword.fetch(opts, :usernames)} do
      {{:ok, user}, :error} ->
        with {:ok, u} <- validate_username(user), do: {:ok, ["REVOKE", u], req_opts}

      {:error, {:ok, users}} ->
        with {:ok, us} <- validate_nonempty_binaries(users, :usernames),
             do: {:ok, ["REVOKE" | us], req_opts}

      _other ->
        invalid(:all, Keyword.get(opts, :all))
    end
  end

  defp has_user_option?(opts),
    do: Keyword.has_key?(opts, :username) or Keyword.has_key?(opts, :usernames)

  defp validate_keyword_options(opts, allowed) do
    with true <- Keyword.keyword?(opts) || {:invalid_opts, opts},
         nil <- Enum.find(opts, fn {key, _val} -> key not in allowed end) do
      :ok
    else
      {:invalid_opts, value} -> invalid(:opts, value)
      {key, val} -> invalid(key, val)
    end
  end

  defp validate_ttl({:ok, ttl}) when is_integer(ttl) and ttl in 1..@max_ttl_seconds,
    do: {:ok, ttl}

  defp validate_ttl({:ok, value}), do: invalid(:ttl_seconds, value)
  defp validate_ttl(:error), do: invalid(:ttl_seconds, :missing)

  defp validate_max(nil, _ttl), do: {:ok, nil}

  defp validate_max(max_s, ttl)
       when is_integer(max_s) and max_s >= ttl and max_s <= @max_ttl_seconds,
       do: {:ok, max_s}

  defp validate_max(value, _ttl), do: invalid(:max_seconds, value)

  defp validate_name(nil), do: {:ok, nil}

  defp validate_name(name)
       when is_binary(name) and byte_size(name) in 1..@max_name_bytes do
    if Regex.match?(@name_regex, name), do: {:ok, name}, else: invalid(:name, name)
  end

  defp validate_name(value), do: invalid(:name, value)

  defp validate_types(nil), do: {:ok, []}

  defp validate_types(types) when is_list(types) do
    valid? =
      Enum.all?(types, fn type ->
        is_binary(type) and byte_size(type) in 1..@max_type_bytes and String.valid?(type)
      end)

    if valid?, do: {:ok, types}, else: invalid(:types, types)
  end

  defp validate_types(value), do: invalid(:types, value)

  defp validate_rules({:ok, [_ | _] = rules}), do: validate_nonempty_binaries(rules, :rules)
  defp validate_rules({:ok, value}), do: invalid(:rules, value)
  defp validate_rules(:error), do: invalid(:rules, :missing)

  defp validate_username(username) when is_binary(username) and byte_size(username) > 0 do
    if String.valid?(username), do: {:ok, username}, else: invalid(:username, username)
  end

  defp validate_username(value), do: invalid(:username, value)

  defp validate_optional_issuer(nil), do: {:ok, nil}

  defp validate_optional_issuer(issuer) when is_binary(issuer) and byte_size(issuer) > 0 do
    if String.valid?(issuer), do: {:ok, issuer}, else: invalid(:issued_by, issuer)
  end

  defp validate_optional_issuer(value), do: invalid(:issued_by, value)

  defp validate_boolean(value, _key) when is_boolean(value), do: {:ok, value}
  defp validate_boolean(value, key), do: invalid(key, value)

  defp validate_nonempty_binaries([_ | _] = values, key) do
    if Enum.all?(values, &(is_binary(&1) and byte_size(&1) > 0 and String.valid?(&1))),
      do: {:ok, values},
      else: invalid(key, values)
  end

  defp validate_nonempty_binaries(value, key), do: invalid(key, value)

  defp maybe_append_max(args, nil), do: args
  defp maybe_append_max(args, max_s), do: args ++ ["MAX", Integer.to_string(max_s)]

  defp maybe_append_name(args, nil), do: args
  defp maybe_append_name(args, name), do: args ++ ["NAME", name]

  defp append_types(args, []), do: args
  defp append_types(args, types), do: args ++ Enum.flat_map(types, &["TYPE", &1])

  defp invalid(key, value), do: {:error, {:invalid_temporary_login_option, key, value}}
end
