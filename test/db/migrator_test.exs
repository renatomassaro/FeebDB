defmodule Feeb.DB.MigratorTest do
  use Test.Feeb.DBCase, async: true
  alias Feeb.DB.{Migrator, Repo, Snapshot, SQLite}
  alias Feeb.DB, as: DB
  alias Test.Feeb.DB, as: TestDB
  # TODO: Move metadata tests to its own module

  @moduletag db: :raw

  setup %{db: db} do
    {:ok, conn} = SQLite.open(db)
    SQLite.raw!(conn, "PRAGMA synchronous=0")
    {:ok, %{conn: conn}}
  end

  describe "migrate/2" do
    @tag capture_log: true
    test "migrates to latest (lobby migrations)", %{conn: conn} do
      Migrator.Metadata.setup(conn)

      latest_lobby_version = 2
      Migrator.cache_latest_version(:lobby, latest_lobby_version, :process)

      # This is a fresh DB, so we'll migrate from zero to latest
      migrations = [{:lobby, 0, latest_lobby_version}]
      assert :ok == Migrator.migrate(conn, migrations)

      # The `users` and `sessions` tables are present
      # FIXME: Once sessions are added
      refute [] == SQLite.raw!(conn, "pragma table_info(users)")
      refute [] == SQLite.raw!(conn, "pragma table_info(sessions)")

      # The migrations are stored in the internal metadata tables
      assert %{lobby: latest_lobby_version} == Migrator.Metadata.summarize_migrations(conn, :lobby)
    end

    test "migrates to latest (saas_prod_one)", %{conn: conn} do
      Migrator.Metadata.setup(conn)

      # Note: I'm using `String.to_integer/1` to avoid having 123_456_789 formatting (hard to read)
      latest_crm_version = "241020102902" |> String.to_integer()
      latest_events_version = "241020150100" |> String.to_integer()
      Migrator.cache_latest_version(:crm, latest_crm_version, :process)
      Migrator.cache_latest_version(:events, latest_events_version, :process)

      # This is a fresh DB, so we'll migrate from zero to latest
      migrations = [{:crm, 0, latest_crm_version}, {:events, 0, latest_events_version}]
      assert :ok == Migrator.migrate(conn, migrations)

      # The `crm_contacts`, `crm_contact_tags` and `events` tables are present
      refute [] == SQLite.raw!(conn, "pragma table_info(crm_contacts)")
      refute [] == SQLite.raw!(conn, "pragma table_info(crm_contact_tags)")
      refute [] == SQLite.raw!(conn, "pragma table_info(events)")

      # The migrations are stored in the internal metadata tables
      assert %{crm: latest_crm_version, events: latest_events_version} ==
               Migrator.Metadata.summarize_migrations(conn, :saas_prod_one)
    end
  end

  describe "migrates automatically the first time a shard is opened (lobby)" do
    @tag capture_log: true
    test "lobby - with readwrite connection", %{shard_id: shard_id} do
      :ok = DB.begin(:lobby, shard_id, :write)

      # The `users` and `sessions` tables are present!
      refute {:ok, []} == DB.raw("pragma table_info(users)")
      refute {:ok, []} == DB.raw("pragma table_info(sessions)")
    end

    @tag capture_log: true
    test "lobby - with readonly connection", %{shard_id: shard_id} do
      :ok = DB.begin(:lobby, shard_id, :read)

      # The `users` and `sessions` tables are present!
      refute {:ok, []} == DB.raw("pragma table_info(users)")
      refute {:ok, []} == DB.raw("pragma table_info(sessions)")
    end

    @tag capture_log: true
    test "lobby - with readonly connection, on an outdated shard", %{shard_id: shard_id} do
      TestDB.migrate_to_v1(:lobby, shard_id)

      :ok = DB.begin(:lobby, shard_id, :read)

      refute {:ok, []} == DB.raw("pragma table_info(sessions)")
      assert {:ok, [["lobby", 2]]} == DB.raw("select * from __db_migrations_summary")
      assert :ok == DB.commit()
    end

    @tag capture_log: true
    test "read succeeds when migration takes longer than the repo timeout", %{shard_id: shard_id} do
      path = TestDB.migrate_to_v1(:lobby, shard_id)
      {:ok, manager} = Repo.Manager.Registry.fetch_or_create(:lobby, shard_id)
      {:ok, lock} = SQLite.open(path)
      :ok = SQLite.exec(lock, "BEGIN EXCLUSIVE")

      read =
        Task.async(fn ->
          TestDB.with_read({:lobby, shard_id}, fn ->
            DB.raw!("select * from __db_migrations_summary")
          end)
        end)

      Process.sleep(1_200)
      :ok = SQLite.close(lock)

      assert [["lobby", 2]] == Task.await(read)
      assert Process.alive?(manager)
    end

    @tag capture_log: true
    test "callers waiting for the migration don't spend their timeouts on it",
         %{shard_id: shard_id} do
      path = TestDB.migrate_to_v1(:lobby, shard_id)
      {:ok, manager} = Repo.Manager.Registry.fetch_or_create(:lobby, shard_id)
      {:ok, lock} = SQLite.open(path)
      :ok = SQLite.exec(lock, "BEGIN EXCLUSIVE")
      opts = [timeout: 100, queue_timeout: 100]

      writes =
        Enum.map(1..3, fn _ ->
          Task.async(fn ->
            DB.begin(:lobby, shard_id, :write, opts)
            DB.commit()
          end)
        end)

      await_waiting_callers(manager, 2)

      read =
        Task.async(fn ->
          DB.begin(:lobby, shard_id, :read, opts)
          DB.commit()
        end)

      await_waiting_callers(manager, 3)
      Process.sleep(200)
      :ok = SQLite.close(lock)

      assert [:ok, :ok, :ok] == Task.await_many(writes)
      assert :ok == Task.await(read)
    end

    test "saas_prod_two", %{shard_id: shard_id} do
      :ok = DB.begin(:saas_prod_two, shard_id, :write)

      # The `erp_sales_orders` table was created
      assert {:ok, []} == DB.raw("pragma table_info(servers)")

      # No tables from `crm` domain were created
      assert {:ok, []} == DB.raw("pragma table_info(crm_contacts)")
    end
  end

  describe "migrate_file!/2" do
    test "creates and migrates a missing file, then finds it current", %{db: db} do
      path = db <> ".migrated"
      refute File.exists?(path)

      assert :migrated == Migrator.migrate_file!(path, :test)
      assert [] == open_files(path)
      refute File.exists?(path <> "-wal")

      assert :current == Migrator.migrate_file!(path, :test)
      assert [] == open_files(path)

      latest_version = Migrator.get_latest_version(:test)
      summary_sql = "SELECT domain, version FROM __db_migrations_summary"
      assert [["test", latest_version]] == Snapshot.query!(path, summary_sql, [])
      assert [["wal"]] == Snapshot.query!(path, "PRAGMA journal_mode", [])
      assert [[0]] == Snapshot.query!(path, "SELECT count(*) FROM posts", [])
    end

    test "returns :current for a file migrated by newer code", %{db: db} do
      path = db <> ".migrated"
      Migrator.migrate_file!(path, :test)
      bump_sql = "UPDATE __db_migrations_summary SET version = version + 1"
      SQLite.with_file!(path, :readwrite, &SQLite.raw!(&1, bump_sql))

      assert :current == Migrator.migrate_file!(path, :test)
    end

    test "raises in the caller when the file can't be opened", %{db: db} do
      path = db <> ".missing_dir/shard.db"

      assert_raise RuntimeError, ~r/its directory does not exist/, fn ->
        Migrator.migrate_file!(path, :test)
      end

      refute File.exists?(Path.dirname(path))
    end
  end

  describe "get_migration_status/2" do
    @tag capture_log: true
    test "returns the expected status", %{conn: conn} do
      # The lobby DB is at the zeroth migration and needs to be migrated
      assert {:needs_migration, [{:lobby, 0, 2}]} == Migrator.get_migration_status(conn, :lobby)

      # Let's migrate it
      assert :ok == Migrator.migrate(conn, [{:lobby, 0, 2}])

      # We are now fully migrated at v2
      assert %{lobby: 2} == Migrator.Metadata.summarize_migrations(conn, :lobby)
      assert :migrated == Migrator.get_migration_status(conn, :lobby)
    end
  end

  describe "migrate_shard/2" do
    @tag capture_log: true
    test "sets up a new shard, applies every migration and leaves it in WAL mode",
         %{shard_id: shard_id} do
      assert :ok == Migrator.migrate_shard(:lobby, shard_id)

      assert %{lobby: 2} == TestDB.summarize_migrations(:lobby, shard_id)

      path = Repo.get_path(:lobby, shard_id)
      {:ok, conn} = SQLite.open(path)
      assert [["wal"]] == SQLite.raw!(conn, "PRAGMA journal_mode")
      :ok = SQLite.close(conn)
    end

    @tag capture_log: true
    test "leaves a shard that is ahead of the code as it is", %{shard_id: shard_id} do
      :ok = Migrator.migrate_shard(:lobby, shard_id)
      Migrator.cache_latest_version(:lobby, 1, :process)

      assert :ok == Migrator.migrate_shard(:lobby, shard_id)
      assert %{lobby: 2} == TestDB.summarize_migrations(:lobby, shard_id)
    end
  end

  describe "calculate_all_migrations/0" do
    @tag unit: true
    @tag capture_log: true
    test "maps all the migrations" do
      migrations = Migrator.calculate_all_migrations()

      # Mapped all the existing domains/contexts in the migrations folder
      assert [:crm, :erp, :events, :lobby, :test, :will_fail] =
               migrations |> Map.keys() |> Enum.sort()

      # There are multiple migrations in lobby
      assert Enum.count(migrations.lobby) == 2

      # Lobby's first migration
      assert {:sql_only, "priv/test/migrations/lobby/0001_add_users.sql"} ==
               migrations.lobby[1]
    end
  end

  describe "calculate_latest_version/2" do
    @tag unit: true
    @tag capture_log: true
    test "returns the last version for each domain" do
      migrations = %{
        core: %{1 => {:sql_only, "priv/test/migrations/core/0001_add_users.sql"}},
        lobby: %{1 => {:sql_only, "priv/test/migrations/lobby/0001_add_accounts.sql"}}
      }

      assert Migrator.calculate_latest_version(:core, migrations) == 1
      assert Migrator.calculate_latest_version(:lobby, migrations) == 1
    end
  end

  describe "[calculate/cache/get]_all_migrations" do
    @tag unit: true
    test "works as expected" do
      migrations_key = {:migrator, :all_migrations}
      real_migrations = DB.Migrator.calculate_all_migrations()
      mock_migrations = %{mi: :gs}

      # Before, nothing on Process KV
      refute Process.get(migrations_key)

      # We'll save the migrations
      Migrator.cache_all_migrations(real_migrations, :persistent_term)
      Migrator.cache_all_migrations(mock_migrations, :process)

      # The mock migrations are in the process
      assert mock_migrations == Process.get(migrations_key)

      # The real migrations are in the PT (global, shared across tests)
      assert real_migrations == :persistent_term.get(migrations_key)

      # And when calling `get_all_migrations`, we get the mock migrations, since
      # they have precedence over persistent term (in tests)
      assert mock_migrations == Migrator.get_all_migrations()
    end
  end

  describe "[calculate/cache/get]_latest_version" do
    @tag unit: true
    test "works as expected" do
      version_key = {:migrator, :latest_version, :lobby}
      mock_migrations = %{lobby: %{1 => {:sql_only, []}, 2 => {:sql_only, []}}}

      # Calculates the latest version correctly
      latest_version = DB.Migrator.calculate_latest_version(:lobby, mock_migrations)

      assert latest_version == 2

      # Nothing in the process
      refute Process.get(version_key)

      # Let's save them (process only, as I don't want to mess with other tests)
      DB.Migrator.cache_latest_version(:lobby, latest_version, :process)

      # It is now in the process
      assert Process.get(version_key) == 2

      # And also in the actual function
      assert DB.Migrator.get_latest_version(:lobby) == 2
    end
  end

  defp await_waiting_callers(manager, count) do
    case Process.info(manager, :message_queue_len) do
      {:message_queue_len, ^count} ->
        :ok

      _ ->
        Process.sleep(5)
        await_waiting_callers(manager, count)
    end
  end
end
