defmodule Feeb.Shards do
  @moduledoc """
  Lists the shards each context has on disk, and migrates all of them ahead of time.
  """

  alias Feeb.DB.{Config, MigrationError, Repo}

  @setup_shard_id -1
  @global_shard_id 1
  @internal_test_shard_id -99

  @doc """
  Returns the ids of `context`'s shards on disk, as a stream. Nothing is read from disk until the
  stream is enumerated, and a context whose directory doesn't exist yet has no shards.

  The setup shard (-1) is left out, since it's the shard FeebDB validates the schemas against at
  boot and not one of the application's. So is any file whose name isn't a shard id.
  """
  @spec list(atom()) :: Enumerable.t(integer())
  def list(context) do
    context
    |> Repo.get_context_dir()
    |> read_shard_ids_lazily()
    |> Stream.reject(&(&1 == @setup_shard_id))
  end

  @doc """
  Brings every shard of every context up to date. It asks each shard's manager to migrate the
  shard, the same way the manager does before it hands out the shard's first connection, so a
  shard that isn't loaded runs the `:on_shard_open` hooks first. No connection is opened for
  reading or writing, so once this is done only the managers stay around.

  A shard is migrated anyway the first time it's opened, so this is for when you'd rather migrate
  all of them ahead of traffic, for example as a deploy step. `mix feeb_db.migrate` runs it.

  For each context it creates the context's directory if it's missing, then migrates the setup
  shard, then shard 1 if the context is global (even when its file doesn't exist yet), then every
  shard `list/1` returns. It skips shard -99, which FeebDB's own tests use. A migration that fails
  makes `migrate/0` raise a `Feeb.DB.MigrationError` that names the shard and the error, and a
  failing `:on_shard_open` hook makes it fail the same way the hook did. Either way the shards after
  it are left as they are.
  """
  @spec migrate() :: :ok
  def migrate do
    Enum.each(Config.contexts(), fn context ->
      context_dir = Repo.get_context_dir(context.name)
      File.mkdir_p!(context_dir)

      setup_and_global_ids = setup_and_global_shard_ids(context)
      skipped_ids = [@internal_test_shard_id | setup_and_global_ids]

      listed_ids =
        context.name
        |> list()
        |> Stream.reject(&(&1 in skipped_ids))

      setup_and_global_ids
      |> Stream.concat(listed_ids)
      |> Enum.each(&migrate_shard(context.name, &1))
    end)
  end

  defp read_shard_ids_lazily(dir), do: Stream.flat_map([dir], &read_shard_ids/1)

  defp read_shard_ids(dir) do
    case File.ls(dir) do
      {:ok, file_names} -> Enum.flat_map(file_names, &parse_shard_id/1)
      {:error, :enoent} -> []
    end
  end

  defp parse_shard_id(file_name) do
    with {id, ".db"} <- Integer.parse(file_name),
         true <- file_name == "#{id}.db" do
      [id]
    else
      _ -> []
    end
  end

  defp setup_and_global_shard_ids(%{shard_type: :global}), do: [@setup_shard_id, @global_shard_id]
  defp setup_and_global_shard_ids(_), do: [@setup_shard_id]

  defp migrate_shard(context, shard_id) do
    {:ok, manager_pid} = Repo.Manager.Registry.fetch_or_create(context, shard_id)

    case Repo.Manager.ensure_migrated(manager_pid) do
      :ok -> :ok
      {:error, %MigrationError{} = error} -> raise error
      {:error, {kind, reason, stacktrace}} -> :erlang.raise(kind, reason, stacktrace)
    end
  end
end
