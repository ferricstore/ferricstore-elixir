defmodule FerricStore.Check.Requests do
  @moduledoc false

  # HTTP requests that change something each time, and where their headers are.

  alias FerricStore.Check.{Names, Options, Program, Syntax, Values}
  alias FerricStore.Check.Services.Service

  # A second PUT or DELETE leaves everything as the first one did.
  @changes_again [:post, :post!, :patch, :patch!]
  @asks [:request, :request!]
  @modules [Req, HTTPoison, Tesla, Finch, :httpc, :hackney]
  @url ~r/ur[il]|endpoint|address|host|path/i

  @spec modules() :: [module()]
  def modules, do: @modules

  @spec find(Program.t(), {module() | nil, atom()}, Macro.t()) :: Service.t() | nil
  def find(program, {module, name}, node) when module in @modules do
    case headers(program, {module, name}, Syntax.arguments(node)) do
      nil ->
        nil

      parts ->
        %Service{
          again: "sends the request a second time",
          takes: ~s(the header {"idempotency-key", KEY}),
          tables: Enum.reject(parts, &(&1 == :open)),
          open?: :open in parts,
          perhaps?: true
        }
    end
  end

  def find(_program, _callee, _node), do: nil

  # The expressions with headers, and `:open` when something may add others. `nil` for a
  # request that may be made twice.
  defp headers(program, {Req, name}, [request | options]) when name in @changes_again,
    do: request(program, request) ++ Enum.flat_map(options, &in_options(program, &1))

  defp headers(program, {Req, name}, arguments) when name in @asks do
    if changes?(program, method_in(program, arguments)),
      do: Enum.flat_map(arguments, &request(program, &1))
  end

  defp headers(_program, {HTTPoison, name}, [_url, _body | rest]) when name in @changes_again,
    do: Enum.take(rest, 1)

  defp headers(program, {HTTPoison, name}, [method, _url | rest]) when name in @asks,
    do: if(changes?(program, method), do: rest |> Enum.drop(1) |> Enum.take(1))

  defp headers(program, {Tesla, name}, [first | rest]) when name in @changes_again do
    client = if text?(program, first), do: [], else: client(program, first)
    # After the client come the URL, the body and the options.
    options = Enum.drop(rest, if(client == [] and text?(program, first), do: 1, else: 2))
    client ++ Enum.flat_map(options, &in_options(program, &1))
  end

  defp headers(program, {Tesla, name}, [client, options]) when name in @asks do
    if changes?(program, method_in(program, [options])),
      do: client(program, client) ++ in_options(program, options)
  end

  defp headers(program, {Finch, name}, [request | _rest])
       when name in [:request, :request!, :stream, :stream!, :async_request] do
    root = Values.root(program, request)

    case {Syntax.callee(root), Syntax.arguments(root)} do
      {{Finch, :build}, [method, _url | rest]} ->
        if changes?(program, method), do: Enum.take(rest, 1)

      _unknown ->
        nil
    end
  end

  defp headers(program, {:httpc, :request}, [method, request | _options]) do
    with true <- changes?(program, method),
         {:{}, _meta, [_url, headers | _body]} <- Values.root(program, request),
         do: [headers],
         else: (_other -> nil)
  end

  defp headers(_program, {:hackney, name}, [_url | rest]) when name in [:post, :patch],
    do: Enum.take(rest, 1)

  defp headers(program, {:hackney, :request}, [method, _url | rest]),
    do: if(changes?(program, method), do: Enum.take(rest, 1))

  defp headers(_program, _callee, _arguments), do: nil

  # Req

  # A URL, options, or a request that was built before.
  defp request(program, node) do
    if text?(program, node),
      do: [],
      else: program |> Values.all(node) |> Enum.flat_map(&built(program, &1))
  end

  defp built(program, node) do
    case {Syntax.callee(node), Syntax.arguments(node)} do
      {{Req, :new}, options} ->
        Enum.flat_map(options, &in_options(program, &1))

      {{Req, :merge}, [first, options]} ->
        request(program, first) ++ in_options(program, options)

      {{Req.Request, :put_headers}, [first, headers]} ->
        [headers | request(program, first)]

      {{Req.Request, :put_header}, [first, name, value]} ->
        [{name, value} | request(program, first)]

      {nil, _none} when is_list(node) ->
        in_options(program, node)

      _unknown ->
        [:open]
    end
  end

  defp in_options(program, node) do
    options = Options.of(program, node)
    headers = for {"headers", value} <- options.entries, do: value
    if options.whole?, do: headers, else: [:open | headers]
  end

  # Tesla

  defp client(program, node) do
    root = Values.root(program, node)

    with {{Tesla, :client}, [middleware | _adapter]} <-
           {Syntax.callee(root), Syntax.arguments(root)},
         list when is_list(list) <- Values.root(program, middleware) do
      Enum.flat_map(list, &middleware/1)
    else
      _unknown -> [:open]
    end
  end

  defp middleware({:{}, _meta, [module, options]}) do
    case Syntax.module(module) do
      Tesla.Middleware.Headers -> [options]
      module -> of_tesla(module)
    end
  end

  defp middleware(module), do: of_tesla(Syntax.module(module))

  defp of_tesla(module),
    do: if(String.starts_with?(inspect(module), "Tesla.Middleware."), do: [], else: [:open])

  # Arguments

  defp method_in(program, arguments) do
    Enum.find_value(arguments, fn argument ->
      Options.get(Options.of(program, argument), :method)
    end)
  end

  defp changes?(_program, nil), do: false

  defp changes?(program, method) do
    text =
      case Values.atom(program, method) do
        {:ok, atom} -> [Atom.to_string(atom)]
        :none -> texts(Names.of(program, method))
      end

    text != [] and Enum.all?(text, &(String.downcase(&1) in ["post", "patch"]))
  end

  defp texts(nil), do: []
  defp texts(names), do: names.values

  # Whether this is a URL, and not a client.
  defp text?(program, node) do
    root = Values.root(program, node)

    Names.of(program, node) != nil or match?({form, _, _} when form in [:<<>>, :<>], root) or
      name(node) =~ @url
  end

  defp name({:@, _meta, [{name, _named, _context}]}), do: Atom.to_string(name)
  defp name({{:., _dot, [_owner, name]}, _meta, _arguments}) when is_atom(name), do: "#{name}"
  defp name({name, _meta, _context}) when is_atom(name), do: Atom.to_string(name)
  defp name(_other), do: ""
end
