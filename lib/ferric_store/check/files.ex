defmodule FerricStore.Check.Files do
  @moduledoc false

  # Finds and reads the files with code.

  alias FerricStore.Check.Source

  @endings [".ex", ".exs"]
  @not_ours ["_build", "deps", "node_modules"]

  @doc "Reads these files, and all Elixir files in these folders."
  @spec read([Path.t()]) :: {:ok, [Source.t()]} | {:error, binary()}
  def read(paths) do
    with {:ok, files} <- collect(paths, &files/1),
         do: files |> Enum.uniq() |> collect(&source/1)
  end

  # Everything that is found, or the first error.
  defp collect(items, read) do
    items
    |> Enum.reduce_while([], fn item, found ->
      case read.(item) do
        {:ok, more} -> {:cont, [more | found]}
        {:error, message} -> {:halt, {:error, message}}
      end
    end)
    |> case do
      {:error, message} -> {:error, message}
      found -> {:ok, found |> Enum.reverse() |> List.flatten()}
    end
  end

  defp files(path) do
    cond do
      File.regular?(path) -> {:ok, [path]}
      File.dir?(path) -> {:ok, inside(path)}
      true -> {:error, "#{path}: there is no such file or folder"}
    end
  end

  defp inside(folder) do
    folder
    |> File.ls!()
    |> Enum.sort()
    |> Enum.reject(&(String.starts_with?(&1, ".") or &1 in @not_ours))
    |> Enum.flat_map(fn name ->
      path = if folder == ".", do: name, else: Path.join(folder, name)

      cond do
        File.dir?(path) -> inside(path)
        Path.extname(name) in @endings -> [path]
        true -> []
      end
    end)
  end

  defp source(path) do
    with {:ok, text} <- File.read(path),
         true <- String.valid?(text) || {:error, :not_text},
         {:ok, source} <- Source.parse(path, text) do
      {:ok, [source]}
    else
      {:error, :not_text} -> {:error, "#{path}: this is no text"}
      {:error, reason} when is_atom(reason) -> {:error, "#{path}: #{:file.format_error(reason)}"}
      {:error, message} -> {:error, message}
    end
  end
end
