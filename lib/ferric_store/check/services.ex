defmodule FerricStore.Check.Services do
  @moduledoc false

  # Calls to other systems that do something each time they are made. The list is short on
  # purpose: nobody is told about a call that is not in it.

  alias FerricStore.Check.{Program, Requests, Syntax, Values}
  alias FerricStore.Check.Services.Service

  defmodule Service do
    @moduledoc false
    # `takes` says how to give it a key, with KEY in place of the key, and is `nil` when it
    # takes none. `tables` are the expressions that would hold a key. `open?` when code that
    # nobody can look into may set one. `perhaps?` when not every such service knows keys.
    @type t :: %__MODULE__{}
    @enforce_keys [:again]
    defstruct [:again, :takes, tables: [], open?: false, perhaps?: false]
  end

  @mail "sends the mail a second time"
  @message "sends the message a second time"
  @mailers %{
    Swoosh.Mailer => [:deliver, :deliver!, :deliver_many],
    Bamboo.Mailer => [:deliver_now, :deliver_now!, :deliver_later, :deliver_later!]
  }
  @fixed %{
    {Resend.Emails, :send} => @mail,
    {:gen_smtp_client, :send} => @mail,
    {:gen_smtp_client, :send_blocking} => @mail,
    {ExTwilio.Message, :create} => @message,
    {ExTwilio.Call, :create} => "calls a second time",
    {Slack.Web.Chat, :post_message} => @message
  }

  @doc "The service that a call is for, or `nil`."
  @spec find(Program.t(), Macro.t()) :: Service.t() | nil
  def find(program, node) do
    case Syntax.callee(node) do
      nil ->
        nil

      callee ->
        cond do
          again = @fixed[callee] -> %Service{again: again}
          mailer?(program, callee) -> %Service{again: @mail}
          stripe?(callee) -> stripe(node)
          amazon?(program, callee, node) -> %Service{again: @mail}
          true -> Requests.find(program, callee, node)
        end
    end
  end

  @doc "Whether a call is for a library of the list. Such a call never gives an outcome."
  @spec known?(Program.t(), Macro.t()) :: boolean()
  def known?(program, node) do
    {module, _name} = callee = Syntax.callee(node)

    module in Requests.modules() or mailer?(program, callee) or
      String.starts_with?(inspect(module), "Stripe.") or Map.has_key?(@fixed, callee)
  end

  @doc "Whether a module is an `Ecto.Repo`, also when its file is not here."
  @spec repo?(Program.t(), module() | nil) :: boolean()
  def repo?(_program, nil), do: false

  def repo?(program, module),
    do: Program.uses?(program, module, [Ecto.Repo]) or String.ends_with?(inspect(module), "Repo")

  defp mailer?(program, {module, name}) do
    Enum.any?(@mailers, fn {mailer, names} ->
      name in names and Program.uses?(program, module, [mailer])
    end)
  end

  defp stripe?({module, name}),
    do: name == :create and String.starts_with?(inspect(module), "Stripe.")

  defp stripe(node) do
    %Service{
      again: "makes a second one, because the library sends a new key with each call",
      takes: "idempotency_key: KEY",
      tables: node |> Syntax.arguments() |> Enum.drop(1)
    }
  end

  # `ExAws.SES.send_email(...) |> ExAws.request()`
  defp amazon?(program, {ExAws, name}, node) when name in [:request, :request!] do
    with [operation | _config] <- Syntax.arguments(node),
         {ExAws.SES, made} <- Syntax.callee(Values.root(program, operation)),
         do: String.starts_with?(Atom.to_string(made), "send_"),
         else: (_other -> false)
  end

  defp amazon?(_program, _callee, _node), do: false
end
