defmodule Feeb.DB.BootTest do
  use Test.Feeb.DBCase, async: false
  alias Feeb.DB.{Boot, Migrator, Query, Repo, SQLite}
  alias Feeb.DB, as: DB
  alias Test.Feeb.DB, as: TestDB

  @moduletag db: :raw

  setup %{db: db} do
    {:ok, conn} = SQLite.open(db)
    SQLite.raw!(conn, "PRAGMA synchronous=0")
    {:ok, %{conn: conn}}
  end

  describe "boot" do
    @tag unit: true
    test "stores migrations in persistent term" do
      assert [:crm, :erp, :events, :lobby, :test, :will_fail] ==
               Migrator.get_all_migrations() |> Map.keys() |> Enum.sort()
    end

    @tag unit: true
    test "stores latest versions in persistent term" do
      all_migrations = Migrator.get_all_migrations()

      # Test migrations rarely change and thus can be hard-coded here (string because it gets
      # formatted to 123_456_789_012 otherwise, which is hard to read).
      expected_test_latest = "261129120000" |> String.to_integer()
      test_latest = Migrator.get_latest_version(:test)

      assert test_latest == expected_test_latest
      assert test_latest == Migrator.calculate_latest_version(:test, all_migrations)
    end
  end

  describe "run/0" do
    # Boot.run/0 warns while it recompiles the queries
    @tag capture_log: true
    test "compiles the queries" do
      # Pretend the queries were never compiled
      :persistent_term.erase({:db_sql_queries, {:test, :friends}})

      Boot.run()

      assert Query.fetch!({:test, :friends, :get_by_id})
    end

    @tag capture_log: true
    test "creates the directory of each context" do
      TestDB.add_context(:booted_dir, %{shard_type: :dedicated})
      dir = Repo.get_context_dir(:booted_dir)
      File.rm_rf!(dir)

      assert :ok == Boot.run()
      assert File.dir?(dir)
    end

    @tag capture_log: true
    test "migrates outdated setup shards and leaves the application shards alone",
         %{shard_id: shard_id} do
      TestDB.add_context(:booted, %{shard_type: :dedicated, domains: [:lobby]})
      dir = Repo.get_context_dir(:booted)
      File.mkdir_p!(dir)
      TestDB.migrate_to_v1(:booted, -1)
      TestDB.migrate_to_v1(:lobby, shard_id)

      assert :ok == Boot.run()

      assert %{lobby: 2} == TestDB.summarize_migrations(:booted, -1)
      assert %{lobby: 1} == TestDB.summarize_migrations(:lobby, shard_id)
    end
  end

  describe "validate_database/2" do
    @tag db: :test
    test "raises when the column order does not match the schema",
         %{shard_id: shard_id} do
      DB.begin(:test, shard_id, :write)

      # The uncaptured context includes the test domain, so Friend gets checked too
      assert :ok == Boot.validate_database(Boot.get_all_models(), :uncaptured)

      DB.raw!("DROP TABLE friends")
      DB.raw!("CREATE TABLE friends (name TEXT, id INTEGER PRIMARY KEY, sibling_count INTEGER)")

      e =
        assert_raise RuntimeError, fn ->
          Boot.validate_database(Boot.get_all_models(), :uncaptured)
        end

      assert e.message ==
               "Column order mismatch: [:name, :id, :sibling_count]/[:id, :name, :sibling_count] " <>
                 "@ Elixir.Sample.Friend"

      DB.rollback()
    end

    @tag db: :test
    test "checks the context's models, even when domains don't list it", %{shard_id: shard_id} do
      DB.begin(:test, shard_id, :write)
      DB.raw!("DROP TABLE friends")
      DB.raw!("CREATE TABLE friends (name TEXT, id INTEGER PRIMARY KEY, sibling_count INTEGER)")

      # Pretend that `Sample.Friend` is ia model in the `uncaptured` context. Boot should validate
      # models for both `:test` and `:uncaptured`.
      friend = {:uncaptured, Sample.Friend, :friends, Sample.Friend.__schema__()}

      e =
        assert_raise RuntimeError, fn ->
          Boot.validate_database([{:uncaptured, [friend]}], :uncaptured)
        end

      assert e.message =~ "Column order mismatch"

      DB.rollback()
    end

    @tag db: :test
    test "raises when table has generated column not listed in the schema", %{shard_id: shard_id} do
      DB.begin(:test, shard_id, :write)
      DB.raw!("DROP TABLE friends")

      DB.raw!("""
      CREATE TABLE friends (
        id INTEGER PRIMARY KEY, shadow GENERATED ALWAYS AS ('bad'), name TEXT, sibling_count INTEGER
      )
      """)

      e = assert_raise RuntimeError, fn -> Boot.validate_database(Boot.get_all_models(), :test) end
      assert e.message =~ "fields do not match: [:shadow]"

      DB.rollback()
    end

    @tag db: :test
    test "raises when the primary key does not match the schema", %{shard_id: shard_id} do
      DB.begin(:test, shard_id, :write)
      DB.raw!("DROP TABLE friends")
      DB.raw!("CREATE TABLE friends (id INTEGER, name TEXT, sibling_count INTEGER)")

      e =
        assert_raise RuntimeError, fn ->
          Boot.validate_database(Boot.get_all_models(), :test)
        end

      assert e.message == ~s(Primary key mismatch: ["id"]/[] @ Elixir.Sample.Friend)

      # Only contexts with capture enabled check the primary key
      assert :ok == Boot.validate_database(Boot.get_all_models(), :uncaptured)

      # A UNIQUE index on the schema's keys works in place of a primary key
      DB.raw!("CREATE UNIQUE INDEX friends_id_idx ON friends (id)")
      assert :ok == Boot.validate_database(Boot.get_all_models(), :test)

      # Index names that need quoting work too
      DB.raw!("DROP INDEX friends_id_idx")
      DB.raw!(~s|CREATE UNIQUE INDEX "friends-id" ON friends (id)|)
      assert :ok == Boot.validate_database(Boot.get_all_models(), :test)

      # Partial unique indexes don't count
      DB.raw!(~s|DROP INDEX "friends-id"|)
      DB.raw!("CREATE UNIQUE INDEX friends_id_partial_idx ON friends (id) WHERE id > 0")
      assert_raise RuntimeError, fn -> Boot.validate_database(Boot.get_all_models(), :test) end

      DB.rollback()
    end

    @tag skip: true
    @tag db: :lobby
    test "crashes if the model does not match the code", %{shard_id: shard_id} do
      all_models = Boot.get_all_models()
      context = :saas_prod_one

      DB.begin(context, shard_id, :write)

      # Reason for skipping: schema should support @context and @domain module attrs
      # And then, we group every relevant model in the given context based on the
      # domains used by the context.
      # For example, the saas_prod_one should group every model from the :events and
      # :crm domains
      # In fact, I actually think that the Schema should define EITHER @context or @domain
      # If it defines the @domain, it means that domain is actually shared. If it defines
      # the context, then it is used in a "single-domain context".

      # Let's insert a column in `crm_contacts`
      {:ok, _} = DB.raw("ALTER TABLE crm_contacts ADD COLUMN should_not_exist_1 TEXT;")

      IO.inspect(all_models)

      e =
        assert_raise RuntimeError, fn ->
          Boot.validate_database(all_models, context)
        end

      assert e.message =~ "fields do not match: [:should_not_exist_1]"

      DB.rollback()

      # With the changed rolled back, it works as expected
      DB.begin(context, shard_id, :read)
      Boot.validate_database(all_models, context)
      DB.commit()

      # Now we'll insert a column in `events_dql` (from the `events` domain)
      DB.begin(context, shard_id, :write)
      {:ok, _} = DB.raw("ALTER TABLE events_dlq ADD COLUMN should_not_exist_2 TEXT;")

      e =
        assert_raise RuntimeError, fn ->
          Boot.validate_database(all_models, context)
        end

      # This ensures that every domain from a context is being checked on boot
      assert e.message =~ "fields do not match: [:should_not_exist_2]"

      DB.rollback()
    end
  end
end
