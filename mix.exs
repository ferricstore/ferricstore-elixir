defmodule FerricStore.MixProject do
  use Mix.Project

  def project do
    [
      app: :ferricstore_sdk,
      version: "0.24.0",
      elixir: "~> 1.20",
      description:
        "Official Elixir SDK for the Rust ferricstore2 workflow server over native TCP and stateless HTTP.",
      elixirc_paths: elixirc_paths(Mix.env()),
      package: package(),
      source_url: "https://github.com/ferricstore/ferricstore-elixir",
      homepage_url: "https://github.com/ferricstore/ferricstore-elixir",
      test_coverage: [
        summary: [threshold: 70],
        ignore_modules: [~r/^Inspect\.FerricStore\./]
      ],
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      docs: &docs/0
    ]
  end

  # What HexDocs shows: the guides in the order of docs/index.md, then the modules by purpose.
  defp docs do
    [
      main: "guides",
      source_ref: "v#{Mix.Project.config()[:version]}",
      # Both name internal modules, which have no pages.
      skip_undefined_reference_warnings_on: ["CHANGELOG.md", "docs/development.md"],
      extras: [
        "docs/index.md": [title: "Guides", filename: "guides"],
        "README.md": [title: "Overview", filename: "readme"],
        "docs/quickstart.md": [],
        "docs/concepts.md": [],
        "docs/queues.md": [],
        "docs/workflow.md": [],
        "docs/check.md": [],
        "docs/retries.md": [],
        "docs/data.md": [],
        "docs/children.md": [],
        "docs/signals.md": [],
        "docs/schedules.md": [],
        "docs/governance.md": [],
        "docs/push.md": [],
        "docs/queries.md": [],
        "docs/history.md": [],
        "docs/use-cases.md": [],
        "docs/web.md": [],
        "docs/key-value.md": [],
        "docs/client.md": [],
        "docs/configuration.md": [],
        "docs/embedded.md": [],
        "docs/production.md": [],
        "docs/testing.md": [],
        "docs/troubleshooting.md": [],
        "docs/development.md": [],
        "docs/benchmark.md": [],
        "CHANGELOG.md": [title: "Changelog"]
      ],
      groups_for_extras: [
        Begin: ~r"(README|docs/(index|quickstart|concepts))\.md",
        "Do work":
          ~r"docs/(queues|workflow|check|retries|data|children|signals|schedules|governance|push|queries|history|use-cases|web)\.md",
        "Keep data": ~r"docs/key-value\.md",
        Connect: ~r"docs/(client|configuration|embedded)\.md",
        "Run it": ~r"docs/(production|testing|troubleshooting)\.md",
        "Work on the SDK": ~r"(docs/(development|benchmark)|CHANGELOG)\.md"
      ],
      groups_for_modules: [
        "Queues and workflows": ~r"^FerricStore\.(Queue|Workflow)",
        Flows: ~r"^FerricStore\.(Flow|SDK\.Flow)",
        "Temporary logins":
          ~r"^FerricStore\.(ACL\.TemporaryLogins|TemporaryLogin|TemporaryLoginRenewal|IssuedTemporaryLogin|LoginExpiringEvent)$",
        "Keys and Pub/Sub": ~r"^FerricStore\.(SDK\.KV|PubSub)",
        "Embedded node": ~r"^FerricStore\.Embedded",
        Codecs: ~r"^FerricStore\.Codec",
        Administration: ~r"^FerricStore\.SDK\.(Admin|Management|Invocation)",
        Errors: ~r"^FerricStore\.(Error|HTTP\.Error)"
      ]
    ]
  end

  def cli do
    [
      preferred_envs: [
        credo: :test
      ]
    ]
  end

  # Run "mix help compile.app" to learn about applications.
  def application do
    [
      extra_applications: [:logger, :ssl],
      mod: {FerricStore.Application, []}
    ]
  end

  # Run "mix help deps" to learn about dependencies.
  defp deps do
    [
      {:arch_test, "~> 0.3.1", only: [:dev, :test], runtime: false},
      {:bandit, "~> 1.13", only: :test},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:ex_doc, "~> 0.38", only: :dev, runtime: false},
      {:finch, "~> 0.23.0"},
      {:jason, "~> 1.4"}
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_env), do: ["lib"]

  defp package do
    [
      licenses: ["Apache-2.0"],
      links: %{
        "GitHub" => "https://github.com/ferricstore/ferricstore-elixir",
        "ferricstore2" => "https://github.com/ferricstore/ferricstore2"
      }
    ]
  end
end
