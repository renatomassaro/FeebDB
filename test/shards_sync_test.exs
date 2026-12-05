defmodule Feeb.ShardsSyncTest do
  use Test.Feeb.DBCase, async: false
  alias Feeb.DB.{Hooks, MigrationError, Repo}
  alias Feeb.DB.Repo.Manager
  alias Feeb.Shards
  alias Test.Feeb.DB, as: TestDB

  @moduletag db: :test

  describe "list/1" do
    test "returns the ids of the shards on disk, except the setup shard" do
      dir = Repo.get_context_dir(:listed)
      File.mkdir_p!(dir)

      ["-1.db", "-2.db", "1.db", "30.db", "30.db-wal", "30.db-shm", "abc.db", "1.5.db", "01.db"]
      |> Enum.map(&Path.join(dir, &1))
      |> Enum.each(&File.touch!/1)

      assert [-2, 1, 30] == :listed |> Shards.list() |> Enum.sort()
    end

    test "reads the directory only when the stream is enumerated" do
      dir = Repo.get_context_dir(:listed_later)
      File.rm_rf!(dir)

      shards = Shards.list(:listed_later)

      File.mkdir_p!(dir)
      dir |> Path.join("1.db") |> File.touch!()

      assert [1] == Enum.to_list(shards)
    end

    test "is empty for a context without a directory" do
      assert [] == :never_created |> Shards.list() |> Enum.to_list()
    end
  end

  describe "migrate/0" do
    test "migrates the shards in order through their managers, without starting any repo" do
      replace_contexts(%{
        migrated_dedicated: %{shard_type: :dedicated, domains: [:lobby]},
        migrated_global: %{shard_type: :global, domains: [:lobby]}
      })

      dir = Repo.get_context_dir(:migrated_dedicated)
      File.mkdir_p!(dir)
      TestDB.migrate_to_v1(:migrated_dedicated, 7)
      internal_test_db = Repo.get_path(:migrated_dedicated, -99)
      File.touch!(internal_test_db)

      test_pid = self()
      open_event = [:feebdb, :driver_op, :open]
      on_exit(fn -> :telemetry.detach(__MODULE__) end)
      :telemetry.attach(__MODULE__, open_event, &__MODULE__.send_opener/4, test_pid)

      assert :ok == Shards.migrate()

      {:messages, messages} = Process.info(self(), :messages)
      openers = Enum.map(messages, fn {:opened_by, pid} -> :sys.get_state(pid) end)

      assert [
               %Manager{context: :migrated_dedicated, shard_id: -1},
               %Manager{context: :migrated_dedicated, shard_id: 7},
               %Manager{context: :migrated_global, shard_id: -1},
               %Manager{context: :migrated_global, shard_id: 1}
             ] = openers

      assert %{lobby: 2} == TestDB.summarize_migrations(:migrated_dedicated, 7)
      assert %{lobby: 2} == TestDB.summarize_migrations(:migrated_global, 1)
    end

    @tag capture_log: true
    test "raises when a migration fails" do
      replace_contexts(%{will_fail: %{shard_type: :dedicated}})

      error = assert_raise(MigrationError, fn -> Shards.migrate() end)

      assert error.message =~ "Unable to migrate shard -1 of context :will_fail"
      assert error.message =~ "no such column: username"
    end

    test "raises the error of an :on_shard_open hook, before migrating the shard" do
      replace_contexts(%{hooked: %{shard_type: :dedicated, domains: [:lobby]}})
      on_exit(&TestDB.reset_hooks/0)
      Hooks.register(:on_shard_open, :failing, fn _ -> raise "hook failed" end)

      assert_raise RuntimeError, "hook failed", fn -> Shards.migrate() end
      refute File.exists?(Repo.get_path(:hooked, -1))
    end
  end

  def send_opener(_event, _measurements, _metadata, test_pid),
    do: send(test_pid, {:opened_by, self()})

  defp replace_contexts(contexts) do
    original_contexts = Application.get_env(:feebdb, :contexts)
    on_exit(fn -> Application.put_env(:feebdb, :contexts, original_contexts) end)
    Application.put_env(:feebdb, :contexts, contexts)
  end
end
