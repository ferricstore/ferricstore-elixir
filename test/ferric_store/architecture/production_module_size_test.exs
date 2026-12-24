defmodule FerricStore.Architecture.ProductionModuleSizeTest do
  use ExUnit.Case, async: true

  alias FerricStore.Test.SourceCode

  # Lines of code: blank lines, comments and documentation are free, so that
  # nobody has to choose between explaining a module and keeping it small.
  @max_lines 200

  test "production modules stay focused" do
    lib_root = Path.expand("../../../lib", __DIR__)

    oversized =
      lib_root
      |> Path.join("**/*.ex")
      |> Path.wildcard()
      |> Enum.map(&{Path.relative_to(&1, lib_root), line_count(&1)})
      |> Enum.filter(fn {_path, lines} -> lines > @max_lines end)
      |> Enum.sort_by(fn {_path, lines} -> -lines end)

    assert oversized == [],
           "production modules must not exceed #{@max_lines} lines of code: #{inspect(oversized)}"
  end

  test "only documentation, comments and blank lines are left out of the count" do
    source = ~S'''
    defmodule Example do
      @moduledoc """
      Words about the module.

          Example.run(1)
      """

      # A comment.
      @limit 10
      @doc "One line."
      @doc since: "1.0.0"
      @spec run(integer()) :: binary()
      def run(value) do
        """
        text #{value}

        # not a comment for a reader, and not counted
        """
      end

      @typedoc """
      Words.
      """
      @type t :: @limit
    end
    '''

    assert SourceCode.code_line_count(source) == 10
    assert SourceCode.code_line_count("x = 1") == 1
  end

  defp line_count(path), do: path |> File.read!() |> SourceCode.code_line_count()
end
