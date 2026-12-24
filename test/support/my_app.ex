# The reader's own application, as far as the examples of the documentation call
# it. The example tests compile and run against these, so an example cannot call
# something that makes no sense there.
defmodule MyApp.Payments do
  @moduledoc false
  def apply_event(_id), do: :ok
  def charge("declined", idempotency_key: _key), do: {:error, :declined}
  def charge(_order_id, idempotency_key: key), do: "ch_" <> key
end

defmodule MyApp.Alerts do
  @moduledoc false
  def send(_title, _details), do: :ok
end

defmodule MyApp.Mailer do
  @moduledoc false
  def deliver("nobody"), do: {:error, :no_such_address}
  def deliver("busy"), do: {:error, :timeout}
  def deliver(_job), do: :ok
end

defmodule MyApp.Images do
  @moduledoc false
  def thumbnail(_payload), do: "thumbnail.webp"
end

defmodule MyApp.Shipping do
  @moduledoc false
  def start(""), do: {:error, :no_order}
  def start(_order_id), do: :ok
end

defmodule MyApp.Reports do
  @moduledoc false
  def build, do: :ok
end

defmodule MyApp.Pages do
  @moduledoc false
  def render(_name), do: "<h1>Home</h1>"
  def expire(_name), do: :ok
end

defmodule MyApp.Bank do
  @moduledoc false
  def exchange_rates(_currency), do: %{"USD" => 1.08}

  def fetch_rates(currency) do
    if currency == "XXX", do: {:error, :unknown_currency}, else: {:ok, ~s({"EUR":0.93})}
  end
end

defmodule MyApp.Secrets do
  @moduledoc false
  def password, do: "correct-horse-battery-staple"
end

defmodule MyApp.Videos do
  @moduledoc false
  def encode(_payload), do: :ok
end

defmodule MyApp.Models do
  @moduledoc false
  def loaded, do: ["model:flux"]
  def run(_payload), do: :ok
end
