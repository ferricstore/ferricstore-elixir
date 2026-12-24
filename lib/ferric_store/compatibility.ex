defmodule FerricStore.Compatibility do
  @moduledoc """
  Which FerricStore servers this version of the SDK works with.

  SDK 0.21.0 requires server `~> 0.11.4 or ~> 0.12.0`, and speaks version 1 of the
  native protocol. The versions of ferricstore2 count for themselves; features that need
  one say so in their documentation.

      "0.11.4" = FerricStore.Compatibility.minimum_server_version()
  """

  @minimum_server_version "0.11.4"
  @server_version_requirement "~> 0.11.4 or ~> 0.12.0"
  @protocol_version 1

  @doc """
  The oldest FerricStore server this version of the SDK works with.

  ## Examples

      iex> FerricStore.Compatibility.minimum_server_version()
      "0.11.4"
  """
  @spec minimum_server_version() :: binary()
  def minimum_server_version, do: @minimum_server_version

  @doc """
  The supported server versions as a `Version` requirement, for a check at start-up.

  ## Examples

      iex> requirement = FerricStore.Compatibility.server_version_requirement()
      iex> Version.match?("0.10.0", requirement)
      false
  """
  @spec server_version_requirement() :: binary()
  def server_version_requirement, do: @server_version_requirement

  @doc """
  The version of the native protocol that the SDK speaks.

  ## Examples

      iex> FerricStore.Compatibility.protocol_version()
      1
  """
  @spec protocol_version() :: pos_integer()
  def protocol_version, do: @protocol_version
end
