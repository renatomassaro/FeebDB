defmodule Feeb.DB.Boot do
  @moduledoc false

  require Logger
  alias Feeb.DB.{Config, Query, Schema}

  @boot_indicator_key :feebdb_finished_booting

  @global_shard_id 1
  @setup_shard_id -1

  def run do
    # Queries need to be compiled before shards are migrated, so they can be used on hooks
    {t, _} = :timer.tc(fn -> prepare() end)
    Logger.info("Queries compiled in #{trunc(t / 1000)}ms")

    {t, _} = :timer.tc(fn -> migrate_shards() end)
    Logger.info("Shards migrated in #{trunc(t / 1000)}ms")

    {t, _} = :timer.tc(fn -> validate() end)
    Logger.info("DB setup completed in #{trunc(t / 1000)}ms")

    :persistent_term.put(@boot_indicator_key, true)
  end

  def wait_boot!(n \\ 0) do
    cond do
      :persistent_term.get(@boot_indicator_key, false) ->
        {:ok, n}

      n == 500 ->
        raise "Timeout"

      :else ->
        :timer.sleep(10)
        wait_boot!(n + 1)
    end
  end

  ##################################################################################################
  # Functions below this point are internal. They may be public for testing purposes only, but they
  # should not be called directly. Only Boot.run/0 is a valid entrypoint for this module.
  # One acceptable exception is the `mix feeb_db.migrate` task.
  ##################################################################################################

  ##################################################################################################
  # Shard migration
  ##################################################################################################

  def migrate_shards do
    Enum.each(Config.contexts(), fn context ->
      # Make sure the context is fully set up and ready to migrate shards
      bootstrap_context(context)

      # Migrate all shards (global, setup and application ones)
      :done = migrate_global_shards(context)
      :done = migrate_setup_shards(context)
      :done = migrate_application_shards(context)
    end)
  end

  defp bootstrap_context(context) do
    context_data_path = "#{Config.data_dir()}/#{context.name}/"
    File.mkdir_p(context_data_path)
  end

  defp migrate_global_shards(%{shard_type: :global} = context) do
    migrate_shard(context, @global_shard_id)
    :done
  end

  defp migrate_global_shards(_), do: :done

  defp migrate_application_shards(context) do
    # Skip shards that were already migrated (setup and global shards, if applicable)
    shards_to_skip = shards_to_skip_during_application_pass(context)

    context
    |> get_shards_for_context()
    |> Stream.reject(&(&1 in shards_to_skip))
    |> Stream.each(fn shard_id -> migrate_shard(context, shard_id) end)
    |> Stream.run()

    :done
  end

  defp migrate_setup_shards(context) do
    migrate_shard(context, @setup_shard_id)
    :done
  end

  defp shards_to_skip_during_application_pass(%{shard_type: :global}),
    do: [@global_shard_id, @setup_shard_id]

  defp shards_to_skip_during_application_pass(_), do: [@setup_shard_id]

  # Shards of ID -99 are for internal testing and are not migrated by default
  defp migrate_shard(_, -99), do: :ok

  defp migrate_shard(context, shard_id) do
    # We automatically migrate the shard by simply opening and closing a connection to the shard
    # Disable capture and commit hooks on this FeebDB-initiated write
    Feeb.DB.begin(context.name, shard_id, :write, hooks: false)
    payload = %{context: context.name, shard_id: shard_id, capture?: context.capture?}
    Feeb.DB.Hooks.run(:on_shard_boot, payload)
    Feeb.DB.commit()
    :ok
  end

  defp get_shards_for_context(context) do
    base_path = "#{Config.data_dir()}/#{context.name}/"
    base_path_len = String.length(base_path)

    # TODO: This function stores all shards (paths) in memory, which may not be a good idea when
    # handling thousands of shards. Benchmark, see how the code reacts and refactor if needed.
    # TODO: Support "shard of shards" directory hierarchy
    "#{base_path}/*.db"
    |> Path.wildcard()
    |> Stream.map(fn path ->
      path
      |> String.slice(base_path_len..-4//1)
      |> String.to_integer()
    end)
  end

  ##################################################################################################
  # Setup
  ##################################################################################################

  def prepare do
    all_contexts = Config.contexts()
    all_models = get_all_models()
    compile_queries(get_all_queries(), all_contexts)
    Enum.each(all_contexts, &save_database_metadata(all_models, &1))
  end

  def validate do
    all_models = get_all_models()

    Enum.each(Config.contexts(), fn context ->
      Feeb.DB.begin(context.name, @setup_shard_id, :read)
      validate_database(all_models, context.name)
      Feeb.DB.commit()
    end)
  end

  def get_all_models do
    Schema.List.all()
    |> Enum.map(fn {context, modules} ->
      modules_details =
        Enum.map(modules, fn mod ->
          true = is_atom(mod.__table__())
          {context, mod, mod.__table__(), mod.__schema__()}
        end)

      {context, modules_details}
    end)
  end

  def get_all_queries do
    Config.queries_search_path()
    |> Path.wildcard()
    |> Enum.map(fn path ->
      [raw_domain, raw_context | _] =
        path
        |> String.split("/")
        |> Enum.reverse()

      domain =
        raw_domain
        |> String.split(".")
        |> List.first()
        |> String.to_atom()

      {String.to_atom(raw_context), domain, path}
    end)
  end

  def compile_queries(all_queries, all_contexts) do
    # TODO: Rethink the names here. Sometimes I'm conflating context and domain. It's confusing.
    # Compile each context query
    all_queries
    |> Enum.each(fn {context, domain, path} ->
      Query.compile(path, {context, domain})
    end)

    # TODO: Test this directly (within Feeb.DB; it is tested indirectly in HE)
    # Copy queries from another domain
    # Some contexts use queries from a different domain. For example, in HE the Singleplayer and
    # Multiplayer contexts each use queries from the same Game domain.
    all_contexts
    |> Enum.map(fn %{name: name, domains: domains} ->
      # Now we get all queries from each other `domain` and replace them with the context (`name`)
      domains
      # Drop context's own queries; they were already compiled above
      |> Enum.reject(&(&1 == name))
      |> Enum.map(fn domain ->
        all_queries
        |> Enum.filter(fn {c, _, _} -> c == domain end)
        |> Enum.each(fn {_context, table, path} ->
          Query.compile(path, {name, table})
        end)
      end)
    end)

    # TODO: Also compile "empty" (non-existent) query files, since we may only use
    # the templated queries and that should still be fine
  end

  def save_database_metadata(all_models, context),
    do: Enum.each(get_all_context_models(all_models, context), &save_model/1)

  def validate_database(all_models, context_name) do
    %{capture?: capture?} = context = Config.context(context_name)

    all_models
    |> get_all_context_models(context)
    |> Enum.each(fn {_, model, table, _} = model_details ->
      {:ok, table_info} = Feeb.DB.raw("PRAGMA table_xinfo(#{table})")
      validate_table_info!(model_details, table_info)
      # Change capture keys every change by the schema's primary key
      if capture?, do: validate_primary_keys!(model, table, table_info)
    end)
  end

  defp get_all_context_models(all_models, %{name: name, domains: domains}) do
    models_by_context = Map.new(all_models)

    [name | domains]
    |> Enum.uniq()
    |> Enum.flat_map(fn source -> Map.get(models_by_context, source, []) end)
    |> Enum.map(fn {_ctx, model, table, schema} -> {name, model, table, schema} end)
  end

  defp validate_table_info!({context, model, _table, schema}, table_info) do
    # Fields defined in the Schema (not counting virtual ones)
    schema_table_fields = model.__cols__()

    # Fields found in the database
    table_fields =
      Enum.map(table_info, fn [_, field, _, _, _, _, _hidden] ->
        String.to_atom(field)
      end)

    # They should match. If they don't, one of the two is out-of-sync
    if length(table_fields) != length(schema_table_fields) do
      extra_fields =
        if length(table_fields) > length(schema_table_fields),
          do: table_fields -- schema_table_fields,
          else: schema_table_fields -- table_fields

      "Schema fields and #{context}@#{model} fields do not match: #{inspect(extra_fields)}"
      |> raise()
    end

    Enum.each(table_info, fn [_, field, sqlite_type, _nullable?, _default, _pk?, _hidden] ->
      # TODO: Validate nullable
      # TODO: Validate PK
      field = String.to_atom(field)

      if not Map.has_key?(schema, field),
        do: raise("Unable to find field #{field} on #{model}")

      {type_module, _, _} = Map.fetch!(schema, field)
      field_type = type_module.sqlite_type()

      case {sqlite_type, field_type} do
        {"INTEGER", :integer} ->
          :ok

        {"TEXT", :text} ->
          :ok

        {"REAL", :real} ->
          :ok

        {"BLOB", :blob} ->
          :ok

        _ ->
          raise "Type mismatch: #{sqlite_type}/#{field_type} for #{field} @ #{model}"
      end
    end)

    if table_fields != schema_table_fields do
      "Column order mismatch: #{inspect(table_fields)}/#{inspect(schema_table_fields)} @ #{model}"
      |> raise()
    end
  end

  # Each schema must have either a PK or a UNIQUE index, and the PK in the schema must match the one
  # in the database
  defp validate_primary_keys!(model, table, table_info) do
    keys = Enum.map(model.__primary_keys__() || [], &Atom.to_string/1)

    table_keys =
      table_info
      |> Enum.filter(fn [_, _, _, _, _, pk, _] -> pk > 0 end)
      |> Enum.sort_by(fn [_, _, _, _, _, pk, _] -> pk end)
      |> Enum.map(fn [_, field, _, _, _, _, _] -> field end)

    if keys != table_keys and not (table_keys == [] and has_unique_index?(table, keys)),
      do: raise("Primary key mismatch: #{inspect(keys)}/#{inspect(table_keys)} @ #{model}")
  end

  defp has_unique_index?(table, keys) do
    # This is simply `PRAGMA index_list(#{table})`, but in a more convoluted way so we can work
    # around index names that might need quoting.
    {:ok, rows} =
      Feeb.DB.raw("""
      SELECT il.name, ii.name
      FROM pragma_index_list('#{table}') AS il
      JOIN pragma_index_info(il.name) AS ii
      WHERE il."unique" = 1 AND il.partial = 0
      ORDER BY il.name, ii.seqno
      """)

    rows
    |> Enum.group_by(fn [index, _] -> index end, fn [_, column] -> column end)
    |> Map.values()
    |> Enum.member?(keys)
  end

  defp save_model({context, model, table, _}) do
    :persistent_term.put({:db_table_models, {context, table}}, model)
  end
end
