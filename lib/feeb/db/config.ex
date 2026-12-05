defmodule Feeb.DB.Config do
  # TODO: maybe create a `validate_config` that runs (and fails) on boot

  @default_migration_dir "priv/migrations"
  @default_queries_dir "priv/queries"
  @default_schemas_list_file "priv/feebdb_schemas.json"

  def contexts do
    raw_contexts = Application.get_env(:feebdb, :contexts)

    case :persistent_term.get({__MODULE__, :contexts}, nil) do
      {^raw_contexts, contexts} ->
        contexts

      _stale_or_missing ->
        contexts = format_contexts(raw_contexts)
        :persistent_term.put({__MODULE__, :contexts}, {raw_contexts, contexts})
        contexts
    end
  end

  def context(name),
    do: Enum.find(contexts(), &(&1.name == name)) || raise("Unknown context #{inspect(name)}")

  def get_schemas_list_path,
    do: Application.get_env(:feebdb, :schemas_list, @default_schemas_list_file)

  def data_dir,
    do: Application.get_env(:feebdb, :data_dir)

  def migrations_path,
    do: Application.get_env(:feebdb, :migrations_dir, @default_migration_dir)

  def queries_path,
    do: Application.get_env(:feebdb, :queries_dir, @default_queries_dir)

  def queries_search_path,
    do: "#{queries_path()}/**/*.sql"

  defp format_contexts(contexts) do
    Enum.map(contexts, fn {name, ctx_data} ->
      %{
        name: name,
        shard_type: ctx_data.shard_type,
        domains: ctx_data[:domains] || [name],
        # Change capture is opt-in (see `Feeb.DB.Capture`)
        capture?: Map.get(ctx_data, :capture, false) == true
      }
    end)
  end
end
