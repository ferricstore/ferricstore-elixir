defmodule FerricStore.Test.PublicDocs do
  @moduledoc false

  # What the compiled package says about itself: every module, function, macro,
  # type and callback that HexDocs shows, read from the BEAM documentation.

  @lib Path.expand("../../lib", __DIR__)

  @doc "The modules of `lib/` that are not hidden with `@moduledoc false`."
  def modules do
    :ok = Application.ensure_loaded(:ferricstore_sdk)

    :ferricstore_sdk
    |> Application.spec(:modules)
    |> Enum.filter(&(from_lib?(&1) and moduledoc(&1) != :hidden))
    |> Enum.sort()
  end

  @doc "The text of a module: a binary, `:none` without one, `:hidden` for `@moduledoc false`."
  def moduledoc(module) do
    case Code.fetch_docs(module) do
      {:docs_v1, _anno, _language, _format, doc, _metadata, _docs} -> text(doc)
      {:error, _reason} -> :hidden
    end
  end

  @doc "The visible items of a module as `{kind, name, arity, text, line}`."
  def items(module) do
    {:docs_v1, _anno, _language, _format, _doc, _metadata, docs} = Code.fetch_docs(module)

    for {{kind, name, arity}, anno, _signature, doc, _item_metadata} <- docs,
        text(doc) != :hidden,
        do: {kind, name, arity, text(doc), :erl_anno.line(anno)}
  end

  @doc "Every text of the public API as `{label, text}`, without the items that have none."
  def texts do
    for module <- modules(),
        {label, text} <- [
          {inspect(module), moduledoc(module)}
          | for(
              {_kind, name, arity, text, _line} <- items(module),
              do: {label(module, name, arity), text}
            )
        ],
        is_binary(text),
        do: {label, text}
  end

  @doc "The texts of each module, its own and those of its items, as `{module, texts}`."
  def texts_by_module do
    for module <- modules() do
      own = [moduledoc(module) | Enum.map(items(module), &elem(&1, 3))]
      {module, Enum.filter(own, &is_binary/1)}
    end
  end

  def label(module, name, arity), do: "#{inspect(module)}.#{name}/#{arity}"

  defp text(:none), do: :none
  defp text(:hidden), do: :hidden
  defp text(%{"en" => text}), do: if(String.trim(text) == "", do: :none, else: text)
  defp text(_no_english), do: :none

  defp from_lib?(module) do
    with {:module, _module} <- Code.ensure_loaded(module),
         source when source != nil <- module.module_info(:compile)[:source] do
      source |> List.to_string() |> String.starts_with?(@lib)
    else
      _no_source -> false
    end
  end
end
