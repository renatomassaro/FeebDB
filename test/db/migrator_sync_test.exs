defmodule Feeb.Db.MigratorSyncTest do
  # This is an `async: false` version of `Feeb.DB.MigratorTest` for specific tests
  use Test.Feeb.DBCase, async: false

  alias Feeb.DB.{MigrationError, Migrator, Repo, SQLite}
  alias Test.Feeb.DB, as: TestDB

  @moduletag db: :raw

  describe "migrate/2" do
    test "migrations are atomic (ACID)", %{db: db} do
      # CONTEXT: Please read `priv/test/migrations/will_fail/1_partially_correct_migration.sql` for
      # full context, but basically we are executing 2 DDL statements: a CREATE TABLE and a CREATE
      # INDEX. The first will succeed while the second will fail. We need to ensure that the
      # migration rolled back entirely (i.e. it was an "all or nothing" operation).
      Test.Feeb.DB.delete_all_dbs_but_this_one(db)

      {:ok, conn} = SQLite.open(db)

      # Another reason why this suite must run with `async: false`: we are hijacking the config
      original_contexts = Application.get_env(:feebdb, :contexts)
      new_contexts = Map.put(original_contexts, :will_fail, %{shard_type: :dedicated})
      Application.put_env(:feebdb, :contexts, new_contexts)

      assert {:needs_migration, migrations} = Migrator.get_migration_status(conn, :will_fail)

      # Attempt to migrate raised an error
      %{term: {:error, reason}} =
        assert_raise(MatchError, fn ->
          Migrator.migrate(conn, migrations)
        end)

      assert reason =~ "no such column: username"

      # NOTE: We need to re-open the connection because _technically_ we never really rolled back,
      # instead we simply never COMMITted. That's fine and harmless for now, but in the future we
      # would benefit from better error-handling. When that time comes, re-opening the connection
      # will no longer be necessary.
      SQLite.close(conn)
      {:ok, conn} = SQLite.open(db)

      # Even though `CREATE TABLE` succeeded, there's no table because `CREATE INDEX` failed
      assert [] == SQLite.raw!(conn, "pragma table_info(users)")

      # Restore the original contexts (other synchronous tests may be affected otherwise)
      Application.put_env(:feebdb, :contexts, original_contexts)
    end
  end

  describe "migrate_shard/2" do
    @tag capture_log: true
    test "rolls a failed migration back and releases the shard", %{shard_id: shard_id} do
      TestDB.add_context(:will_fail, %{shard_type: :dedicated})
      dir = Repo.get_context_dir(:will_fail)
      File.mkdir_p!(dir)
      path = Repo.get_path(:will_fail, shard_id)

      %{term: {:error, reason}} =
        assert_raise(MatchError, fn -> Migrator.migrate_shard(:will_fail, shard_id) end)

      assert reason =~ "no such column: username"

      {:ok, conn} = SQLite.open(path)
      assert [] == SQLite.raw!(conn, "pragma table_info(users)")
      assert :ok == SQLite.exec(conn, "BEGIN IMMEDIATE")
      assert :ok == SQLite.exec(conn, "ROLLBACK")
      :ok = SQLite.close(conn)
    end

    @tag capture_log: true
    test "leaves no file open once it returns" do
      open_files_before = count_open_files()

      Enum.each(1..20, fn _ ->
        shard_id = System.unique_integer([:positive])
        :ok = Migrator.migrate_shard(:lobby, shard_id)
      end)

      assert count_open_files() <= open_files_before
    end
  end

  describe "begin/4 on a shard whose migration fails" do
    @tag capture_log: true
    test "raises, keeps the manager up and tries again on the next begin", %{shard_id: shard_id} do
      TestDB.add_context(:will_fail, %{shard_type: :dedicated})
      dir = Repo.get_context_dir(:will_fail)
      File.mkdir_p!(dir)
      {:ok, manager} = Repo.Manager.Registry.fetch_or_create(:will_fail, shard_id)

      error = assert_raise(MigrationError, fn -> DB.begin(:will_fail, shard_id, :read) end)

      assert error.message =~ "Unable to migrate shard #{shard_id} of context :will_fail"
      assert error.message =~ "no such column: username"
      assert Process.alive?(manager)

      assert_raise(MigrationError, fn -> DB.begin(:will_fail, shard_id, :read) end)
      mark_as_migrated(:will_fail, shard_id, 1)

      assert :ok == DB.begin(:will_fail, shard_id, :read)
      assert :ok == DB.commit()
    end
  end

  defp count_open_files, do: "/proc/self/fd" |> File.ls!() |> length()

  defp mark_as_migrated(context, shard_id, version) do
    path = Repo.get_path(context, shard_id)
    {:ok, conn} = SQLite.open(path)
    Migrator.Metadata.insert_migration(conn, context, version)
    :ok = SQLite.close(conn)
  end
end
