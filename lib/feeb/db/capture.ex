defmodule Feeb.DB.Capture do
  @moduledoc """
  When capture is enabled, all inserts, updates or deletes performed in a transaction are tracked.
  The changes are added to the LocalState and handed over to the after_commit hook, which allows
  an application or library to do whatever it wants to with the data (journal, audit log, cache
  invalidation etc).

  ## Turning it on

  Capture is off by default. You turn it on per context:

      config :feebdb, contexts: %{accounts: %{shard_type: :dedicated, capture: true}}

  To skip it for a single transaction, begin it with `capture: false`. Transactions skipping hooks
  (via `hooks: false`) don't capture either, since the changes would never be delivered to the
  application or library.

  ## What is captured

  Every `insert`, `update`, `delete`, `update_all` and `delete_all` that goes through FeebDB's query
  API is captured. Anything FeebDB doesn't see isn't captured: `DB.raw/2`, FK cascades, triggers
  and migrations.

  The hooks receive the changes in the order the statements ran. Each change looks like this:

      %{
        "t" => "posts",
        "op" => "insert" | "update" | "delete",
        "pk" => %{"id" => 1},
        "row" => %{"id" => 1, "title" => "Hello", ...}
      }

  `row` is the full row as it was written, or, for a delete, as it was before being deleted. Values
  are as SQLite stores them. If the schema has no primary key, `pk` is the whole row.

  In a capturing transaction, an insert returns the row as SQLite stored it (for example with the
  id SQLite assigned).

  Limitations and known issues, to be addressed eventually:

  - An upsert is always recorded as an `"insert"`.
  - A hand-written RETURNING clause other than `RETURNING *` will not work as expected.
  - INSERT OR REPLACE / REPLACE INTO are not supported.
  - Inserts that write several rows are not supported. They return `{:error, :multiple_results}`
    after the statement has run, so the caller should roll back.

  ## Requirements

  To capture a change, FeebDB needs to know which row was touched. In practice, this means:

  - The schema's `@primary_keys` must match the table's.
  - The schema's fields must be in the same order as the table's columns.

  Both are checked at boot time. When a change can't be captured, the statement raises
  `Feeb.DB.CaptureError`. By then the statement has already run; it is the caller responsibility to
  roll back the transaction. If the caller rescues the error and commits anyways, `Feeb.DB.commit/0`
  rolls the transaction back instead and returns `{:error, :capture_failed}`.
  """

  alias Feeb.DB.{CaptureError, LocalState, Repo, Schema, SQLite}

  @write_types [:insert, :update, :update_all, :delete, :delete_all]
  @change_ops ["insert", "update", "delete"]
  @statements_key {__MODULE__, :statements}

  @doc false
  def opts(type, opts) when type in @write_types do
    case LocalState.get_current_context() do
      %{access_type: :write, capture?: true} ->
        Keyword.put(opts, :feebdb_capture, true)

      _ ->
        opts
    end
  end

  def opts(_, opts), do: opts

  @doc false
  def changes(repo_pid, type, {_, table, _} = query_id, rows) do
    model = Schema.get_model_from_query_id(query_id)

    Enum.map(rows, fn row ->
      # Captured statements return `RETURNING *`, in the schema's column order. This assumption is
      # verified at boot time
      row = model.__cols__() |> Enum.zip(row) |> Map.new()

      %{
        "t" => Atom.to_string(table),
        "op" => op(type),
        "pk" => pk(model, row),
        "row" => stringify(row)
      }
    end)
  rescue
    # If something goes wrong here, we are in a vulnerable position: the transaction is still open,
    # the changes already got executed, we were asked to capture them but couldn't.
    # We will reraise the error, so the caller dies too (and once it dies, Process.monitor at the
    # Repo.Manager will roll back the transaction accordingly). However, if the application decides
    # to catch the exception and commit anyways, the capture is lost. Hence `flag_capture_failed/1`,
    # so the Repo knows not to accept any COMMITs from that transaction.
    e ->
      Repo.flag_capture_failed(repo_pid)
      reraise e, __STACKTRACE__
  end

  defp op(:insert), do: "insert"
  defp op(t) when t in [:update, :update_all], do: "update"
  defp op(t) when t in [:delete, :delete_all], do: "delete"

  defp pk(model, row) do
    case model.__primary_keys__() do
      nil ->
        stringify(row)

      keys ->
        pk = Map.new(keys, &{Atom.to_string(&1), Map.get(row, &1)})

        # Raise if we can't identify the row (PK is missing or NULL)
        if Enum.any?(Map.values(pk), &is_nil/1),
          do: raise(CaptureError, "#{inspect(model)}: change without primary key: #{inspect(pk)}")

        pk
    end
  end

  defp stringify(row), do: Map.new(row, fn {k, v} -> {Atom.to_string(k), v} end)

  @doc """
  Applies `changes` to the SQLite file at `path`, in order and in a single transaction. Each change
  is a map in the shape capture records, described above, with values as SQLite stores them.
  Applying the changes captured on a shard to an older copy of it, with the same schema, brings the
  copy up to date, `sqlite_sequence` included.

  An insert or update writes the change's `row`, as a new row or over the row with the same key,
  and a delete removes the row with that key if there is one. The key is the table's primary key
  or, in a table without one, a unique index on exactly the change's `pk` columns, the same keys
  capture accepts. Foreign keys aren't enforced while the changes are applied.

  SQLite returns TEXT and BLOB values both as binaries, so a binary goes back in as a BLOB when its
  column's declared type contains `BLOB`, and as TEXT otherwise. So a BLOB in a column whose
  declared type doesn't say `BLOB`, which only an `ANY` column or a table that isn't STRICT allows,
  comes back as TEXT, and the other way around.

  A few writes can't be replayed exactly.

  - An update that changes a key is captured as the new row only, so the old row stays.
  - An insert that conflicts after SQLite gave it an AUTOINCREMENT id, like an upsert that updates
    or an `INSERT OR IGNORE` that ignores, still advances `sqlite_sequence`, and nothing records
    that.
  - Tables with generated columns aren't supported. Their captured rows hold the generated
    columns, which can't be written, so applying a change to one raises.

  It raises without applying any change when the file doesn't exist or a change can't be applied,
  for example because its table, key or columns don't match the file.

  It uses a connection of its own instead of the shard's `Repo.Manager`, and closes it before
  returning. It never flushes the file to disk, so a power cut can lose the changes or corrupt the
  file. To keep them, copy the file with `Feeb.DB.Snapshot.write!/3` and `fsync: true`.
  """
  @spec apply!(String.t(), [map()]) :: :ok
  def apply!(path, changes) do
    if not File.exists?(path),
      do: raise("Unable to apply changes to #{path}: the file does not exist")

    SQLite.with_file!(path, :readwrite, &apply_to!(&1, changes))
  end

  @doc """
  Applies `changes` like `apply!/2` does, but on `conn`, a connection the caller already has open.
  It leaves `foreign_keys` and `synchronous` off on `conn`, and releases every statement it
  prepared before returning, so `conn` can be closed right after.
  """
  @spec apply_to!(SQLite.conn(), [map()]) :: :ok
  def apply_to!(conn, changes) do
    :ok = SQLite.exec(conn, "PRAGMA foreign_keys=OFF")
    :ok = SQLite.exec(conn, "PRAGMA synchronous=OFF")
    exec!(conn, "BEGIN IMMEDIATE")

    try do
      Enum.reduce(changes, %{}, &apply_change!(conn, &1, &2))
      exec!(conn, "COMMIT")
    catch
      kind, reason ->
        SQLite.exec(conn, "ROLLBACK")
        :erlang.raise(kind, reason, __STACKTRACE__)
    after
      release_statements(conn)
    end
  end

  @doc false
  def unique_indexes(table, run_sql) do
    table = table |> to_string() |> String.replace("'", "''")

    """
    SELECT il.name, ii.name
    FROM pragma_index_list('#{table}') AS il
    JOIN pragma_index_info(il.name) AS ii
    WHERE il."unique" = 1 AND il.partial = 0
    ORDER BY il.name, ii.seqno
    """
    |> run_sql.()
    |> Enum.group_by(fn [index, _] -> index end, fn [_, column] -> column end)
    |> Map.values()
    |> Enum.reject(&(nil in &1))
  end

  defp apply_change!(conn, %{"t" => table, "op" => op} = change, tables) when op in @change_ops do
    tables = Map.put_new_lazy(tables, table, fn -> prepare_table!(conn, table) end)
    table_info = Map.fetch!(tables, table)
    {pk, key} = fetch_key!(table_info, change)

    case op do
      "delete" ->
        values = Enum.map(key.columns, &bind_value(&1, Map.fetch!(pk, &1.name)))
        run!(conn, key.delete, values, change)

      _insert_or_update ->
        row = fetch_row!(table_info, change)
        values = Enum.map(table_info.columns, &bind_value(&1, Map.fetch!(row, &1.name)))
        run!(conn, key.upsert, values, change)
    end

    tables
  end

  defp apply_change!(_conn, change, _tables), do: raise("Invalid change: #{inspect(change)}")

  defp prepare_table!(conn, table) do
    columns = table_columns!(conn, table)

    if columns == [],
      do: raise("Table #{inspect(table)} does not exist")

    columns_by_name = Map.new(columns, &{&1.name, &1})

    keys =
      conn
      |> key_names(table, columns)
      |> Map.new(fn names ->
        key_columns = Enum.map(names, &Map.fetch!(columns_by_name, &1))
        {Enum.sort(names), prepare_key!(conn, table, columns, key_columns)}
      end)

    if keys == %{},
      do: raise("Table #{inspect(table)} has no primary key or unique index")

    %{columns: columns, column_names: columns |> Enum.map(& &1.name) |> Enum.sort(), keys: keys}
  end

  defp key_names(conn, table, columns) do
    case columns |> Enum.filter(&(&1.pk > 0)) |> Enum.sort_by(& &1.pk) do
      [_ | _] = pk_columns -> [Enum.map(pk_columns, & &1.name)]
      [] -> unique_indexes(table, &SQLite.raw!(conn, &1))
    end
  end

  defp prepare_key!(conn, table, columns, key_columns) do
    %{
      columns: key_columns,
      upsert: prepare!(conn, upsert_sql(table, columns, key_columns)),
      delete: prepare!(conn, delete_sql(table, key_columns))
    }
  end

  defp table_columns!(conn, table) do
    stmt = prepare!(conn, "SELECT name, type, pk FROM pragma_table_info(?) ORDER BY cid")
    :ok = SQLite.bind(stmt, [table])
    {:ok, rows} = SQLite.all(conn, stmt)

    Enum.map(rows, fn [name, type, pk] ->
      %{name: name, blob?: type |> String.upcase() |> String.contains?("BLOB"), pk: pk}
    end)
  end

  defp upsert_sql(table, columns, key_columns) do
    names = Enum.map(columns, & &1.name)
    key_names = Enum.map(key_columns, & &1.name)
    placeholders = Enum.map_join(names, ", ", fn _ -> "?" end)

    on_conflict =
      case names -- key_names do
        [] -> "DO NOTHING"
        other_names -> "DO UPDATE SET " <> Enum.map_join(other_names, ", ", &set_excluded/1)
      end

    "INSERT INTO #{quote_name(table)} (#{join_names(names)}) VALUES (#{placeholders}) " <>
      "ON CONFLICT (#{join_names(key_names)}) #{on_conflict}"
  end

  defp delete_sql(table, key_columns) do
    conditions = Enum.map_join(key_columns, " AND ", &"#{quote_name(&1.name)} = ?")
    "DELETE FROM #{quote_name(table)} WHERE #{conditions}"
  end

  defp set_excluded(name), do: "#{quote_name(name)} = excluded.#{quote_name(name)}"

  defp join_names(names), do: Enum.map_join(names, ", ", &quote_name/1)

  defp quote_name(name), do: ~s("#{String.replace(name, ~s("), ~s(""))}")

  defp fetch_key!(%{keys: keys}, %{"pk" => pk} = change) when is_map(pk) do
    pk_names = pk |> Map.keys() |> Enum.sort()
    key = Map.get(keys, pk_names)
    nil_value? = pk |> Map.values() |> Enum.any?(&is_nil/1)

    if is_nil(key) or nil_value?,
      do: raise("Change without a usable primary key: #{inspect(change)}")

    {pk, key}
  end

  defp fetch_key!(_table_info, change),
    do: raise("Change without a usable primary key: #{inspect(change)}")

  defp fetch_row!(%{column_names: column_names}, %{"row" => row} = change) when is_map(row) do
    row_names = row |> Map.keys() |> Enum.sort()

    if row_names != column_names,
      do: raise("Change whose row doesn't match its table: #{inspect(change)}")

    row
  end

  defp fetch_row!(_table_info, change),
    do: raise("Change whose row doesn't match its table: #{inspect(change)}")

  defp bind_value(%{blob?: true}, value) when is_binary(value), do: {:blob, value}
  defp bind_value(_column, value), do: value

  defp prepare!(conn, sql) do
    case SQLite.prepare(conn, sql) do
      {:ok, stmt} ->
        statements = Process.get(@statements_key, [])
        Process.put(@statements_key, [stmt | statements])
        stmt

      {:error, reason} ->
        raise "Unable to prepare #{inspect(sql)}: #{inspect(reason)}"
    end
  end

  defp release_statements(conn) do
    @statements_key
    |> Process.delete()
    |> List.wrap()
    |> Enum.each(&SQLite.release(conn, &1))
  end

  defp run!(conn, stmt, values, %{"t" => table, "op" => op, "pk" => pk}) do
    with :ok <- SQLite.bind(stmt, values),
         :ok <- SQLite.perform(conn, stmt) do
      :ok
    else
      {:error, reason} ->
        raise "Unable to apply the #{op} of #{inspect(pk)} on #{table}: #{inspect(reason)}"
    end
  end

  defp exec!(conn, sql) do
    case SQLite.exec(conn, sql) do
      :ok -> :ok
      {:error, reason} -> raise "Unable to run #{sql}: #{inspect(reason)}"
    end
  end
end
