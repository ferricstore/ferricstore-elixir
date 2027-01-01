defmodule FerricStore.Compatibility do
  @moduledoc """
  Which `ferricstore2` servers this version of the SDK works with.

  SDK 0.25.0 requires `ferricstore2` `~> 0.2.17`, and speaks version 1 of the
  native protocol. Preferred states, worker heartbeat/pools, and S3 Flow archive
  require `ferricstore2` `v0.2.18` or newer.

      "0.2.17" = FerricStore.Compatibility.minimum_server_version()
  """

  @minimum_server_version "0.2.17"
  @server_version_requirement "~> 0.2.17"
  @protocol_version 1

  @doc """
  The oldest `ferricstore2` server this version of the SDK works with.

  ## Examples

      iex> FerricStore.Compatibility.minimum_server_version()
      "0.2.17"
  """
  @spec minimum_server_version() :: binary()
  def minimum_server_version, do: @minimum_server_version

  @doc """
  The supported `ferricstore2` server versions as a `Version` requirement, for a check at start-up.

  ## Examples

      iex> requirement = FerricStore.Compatibility.server_version_requirement()
      iex> Version.match?("0.2.17", requirement)
      true
      iex> Version.match?("0.2.16", requirement)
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
