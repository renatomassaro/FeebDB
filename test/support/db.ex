defmodule Test.Feeb.DB do
  alias Feeb.DB.{Config, Hooks, Migrator, Repo, SQLite}

  def on_start do
    delete_all_dbs()
    File.mkdir_p!(props_path())
    File.mkdir_p!(test_dbs_path())

    contexts = Config.contexts()

    Enum.each(contexts, fn context ->
      File.mkdir_p!("#{test_dbs_path()}/#{context.name}")
    end)

    # Create all the props, which will be re-used for each test
    Enum.each(contexts, &Test.Feeb.DB.Prop.create/1)
  end

  def on_finish do
    delete_all_dbs()
  end

  @doc """
  Given the following shard_id, make sure it is migrated
  """
  def ensure_migrated(context, shard_id) do
    :ok = Migrator.migrate_shard(context, shard_id)
  end

  @doc """
  Migrates shard `shard_id` of `context` to the first migration of the context's domain, creating
  the shard if needed. The context must have a single domain, and the shard must have no migrations
  applied yet. Returns the shard's path.
  """
  def migrate_to_v1(context, shard_id) do
    [domain] = Config.context(context).domains
    path = Repo.get_path(context, shard_id)
    {:ok, conn} = SQLite.open(path)
    Migrator.Metadata.setup(conn)

    first_migration_only =
      Migrator.get_all_migrations()
      |> Map.update!(domain, &Map.take(&1, [1]))

    Migrator.cache_all_migrations(first_migration_only, :process)

    try do
      :ok = Migrator.migrate(conn, [{domain, 0, 1}])
    after
      Process.delete({:migrator, :all_migrations})
      :ok = SQLite.close(conn)
    end

    path
  end

  @doc """
  Returns the migrations applied to shard `shard_id` of `context`, per domain, reading them on a
  connection of its own.
  """
  def summarize_migrations(context, shard_id) do
    path = Repo.get_path(context, shard_id)
    {:ok, conn} = SQLite.open(path)
    summary = Migrator.Metadata.summarize_migrations(conn, context)
    :ok = SQLite.close(conn)
    summary
  end

  @doc """
  Runs `fun` in a transaction on `{context, shard_id}` and commits it. On a raise, throw or exit,
  rolls it back and re-raises. Raises a `MatchError` if the commit returns an error.
  """
  def with_write({context, shard_id}, fun), do: transaction(context, shard_id, :write, fun)
  def with_read({context, shard_id}, fun), do: transaction(context, shard_id, :read, fun)

  defp transaction(context, shard_id, type, fun) do
    Feeb.DB.with_context(fn ->
      Feeb.DB.begin(context, shard_id, type)

      {:ok, result} =
        try do
          result = fun.()

          with :ok <- Feeb.DB.commit(), do: {:ok, result}
        catch
          kind, reason ->
            Feeb.DB.rollback()
            :erlang.raise(kind, reason, __STACKTRACE__)
        end

      result
    end)
  end

  @doc """
  Removes every registered hook.
  """
  def reset_hooks do
    Hooks.list()
    |> Enum.each(fn {type, id, _callback} -> Hooks.unregister(type, id) end)
  end

  @doc """
  Adds context `name`, configured with `config`, to the contexts until the test ends. Call it from
  the test process, since it registers the `on_exit/1` callback that puts the original contexts
  back.
  """
  def add_context(name, config) do
    original_contexts = Application.get_env(:feebdb, :contexts)
    ExUnit.Callbacks.on_exit(fn -> Application.put_env(:feebdb, :contexts, original_contexts) end)
    contexts = Map.put(original_contexts, name, config)
    Application.put_env(:feebdb, :contexts, contexts)
  end

  def props_path, do: "#{Test.tmp_path()}/db_props"
  def test_dbs_path, do: "#{Config.data_dir()}"
  def test_queries_path, do: "priv/test/queries"

  def random_autoincrement(schema) do
    table = schema.__table__()
    rand = :rand.uniform() |> Kernel.*(1_000_000) |> trunc()
    Feeb.DB.raw!("insert into #{table} (id) values (#{rand})")
    Feeb.DB.raw!("delete from #{table} where id = #{rand}")
  end

  @doc """
  Every test has the capability to create its own shard, which is fully isolated from any other
  test. As such, it's very common for me to not close/release/commit connections that were opened
  during the test, resulting in these shards being effectively locked.

  That's not a problem, since these shards are never to be used inside another test. However, when
  triggering `feeb_db.migrate`, we end up migrating every shard that is in the data directory,
  many of which are locked because the Repo has an open transaction.

  As a workaround, I'm simply deleting every shard (except the one passed as argument), which is why
  callers of this function need to run with `async: false`.

  Note, however, that _even_ if I closed the connections from every test, the callers of this
  function would probably have flakes if they were to run with `async: true`: it's possible (or,
  rather, certain) that some test would have its shard migrated midway, causing inconsistencies or
  unexpected locks.

  In the future, it may make sense to refactor the `feeb_db.migrate` task to accept arguments that
  specify a custom data directory. By using a custom data dir, I'd be able to "mock" the shards
  without affecting other tests, and then we could use `async: true` in such tests.
  """
  def delete_all_dbs_but_this_one(db) do
    "#{Config.data_dir()}/**/*.db"
    |> Path.wildcard()
    |> Enum.reject(fn path -> path == db end)
    |> Enum.each(fn path -> File.rm(path) end)
  end

  defp delete_all_dbs do
    path = test_dbs_path()
    false = String.contains?(path, "*")
    false = String.contains?(path, " ")

    "#{path}/**/*.db*"
    |> Path.wildcard()
    |> Stream.each(fn path -> File.rm(path) end)
    |> Stream.run()
  end
end
