defmodule Feeb.DB.HooksTest do
  # Not async because hooks are global and run on every commit
  use Test.Feeb.DBCase, async: false
  alias Feeb.DB.{Hooks, LocalState, Repo, SQLite}
  alias Feeb.DB.Repo.Manager
  alias Sample.Post
  alias Test.Feeb.DB, as: TestDB

  @context :test

  setup do
    on_exit(&TestDB.reset_hooks/0)
  end

  describe "register/3" do
    test "run in order, with the changes and assigns", %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:before_commit, :first, &send(test_pid, {:first, &1}))

      # It runs inside the transaction, so it can still query the shard and set assigns
      Hooks.register(:before_commit, :second, fn _ ->
        send(test_pid, {:second, DB.all(Post)})
        DB.assign(:seen_by, :second)
      end)

      Hooks.register(:after_commit, :third, &send(test_pid, {:third, &1}))

      DB.begin(@context, shard_id, :write)
      insert_post(1)
      DB.assign(:note, "hello")
      DB.commit()

      assert {:messages, [{:first, before}, {:second, [%Post{id: 1}]}, {:third, after_commit}]} =
               Process.info(self(), :messages)

      assert %{context: @context, shard_id: ^shard_id, capture?: true, assigns: %{note: "hello"}} =
               before

      assert [%{"t" => "posts", "op" => "insert", "pk" => %{"id" => 1}}] = before.changes

      # after_commit sees the assigns set by the before_commit hooks
      assert after_commit == %{before | assigns: %{note: "hello", seen_by: :second}}
    end

    test "run on every write, even without changes, but not on reads", %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:before_commit, :before, &send(test_pid, {:before, &1}))
      Hooks.register(:after_commit, :after, &send(test_pid, {:after, &1}))

      DB.begin(@context, shard_id, :write)
      DB.commit()

      DB.begin(@context, shard_id, :write, capture: false)
      insert_post(1)
      DB.commit()

      DB.begin(@context, shard_id, :read)
      DB.commit()

      assert {:messages,
              [
                {:before, %{capture?: true, changes: []}},
                {:after, %{capture?: true, changes: []}},
                {:before, %{capture?: false, changes: []}},
                {:after, %{capture?: false, changes: []}}
              ]} = Process.info(self(), :messages)
    end

    test "writes made inside before_commit are not captured", %{shard_id: shard_id} do
      test_pid = self()

      Hooks.register(:before_commit, :writer, fn _ ->
        insert_post(2)
        send(test_pid, {:in_hook, LocalState.get_current_context!()})
      end)

      Hooks.register(:after_commit, :after, &send(test_pid, {:after, &1}))

      TestDB.with_write({@context, shard_id}, fn -> insert_post(1) end)

      # Capture is off inside the hook, so its insert added no change. We can't see this in the
      # payload because it is built before the hooks run
      assert_received {:in_hook, %{capture?: false, changes: [[%{"pk" => %{"id" => 1}}]]}}
      assert_received {:after, %{changes: [%{"pk" => %{"id" => 1}}]}}

      # But the hook's insert was still committed
      assert [%Post{id: 1}, %Post{id: 2}] = TestDB.with_read({@context, shard_id}, &all_posts/0)
    end

    test "do not run when a read migrates the shard", %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:before_commit, :before, fn _ -> send(test_pid, :before) end)
      Hooks.register(:after_commit, :after, fn _ -> send(test_pid, :after) end)

      assert [] == TestDB.with_read({@context, shard_id + 1_000_000}, &all_posts/0)

      refute_received :before
      refute_received :after
    end

    test "do not run when the write disables them", %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:before_commit, :before, fn _ -> send(test_pid, :before) end)
      Hooks.register(:after_commit, :after, fn _ -> send(test_pid, :after) end)

      DB.begin(@context, shard_id, :write, hooks: false)
      insert_post(1)
      assert %{capture?: false, hooks?: false, changes: []} = LocalState.get_current_context!()
      DB.commit()

      refute_received :before
      refute_received :after
    end

    test "registering an existing id replaces the hook in place", %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:after_commit, :a, fn _ -> send(test_pid, :old_a) end)
      Hooks.register(:after_commit, :b, fn _ -> send(test_pid, :b) end)
      Hooks.register(:after_commit, :a, fn _ -> send(test_pid, :new_a) end)

      commit_post(shard_id, 1)

      assert {:messages, [:new_a, :b]} == Process.info(self(), :messages)
    end

    test "concurrent registrations keep every hook", %{shard_id: shard_id} do
      test_pid = self()

      1..20
      |> Enum.map(fn id ->
        Task.async(fn -> Hooks.register(:after_commit, id, fn _ -> send(test_pid, id) end) end)
      end)
      |> Task.await_many()

      commit_post(shard_id, 1)

      {:messages, ids} = Process.info(self(), :messages)
      assert Enum.sort(ids) == Enum.to_list(1..20)
    end
  end

  describe "list/0" do
    test "returns every hook, grouped by type, in the order they run" do
      first = fn _ -> :first end
      second = fn _ -> :second end
      later = fn _ -> :later end

      Hooks.register(:after_commit, :later, later)
      Hooks.register(:before_commit, :first, first)
      Hooks.register(:before_commit, :second, second)

      assert Hooks.list() == [
               {:before_commit, :first, first},
               {:before_commit, :second, second},
               {:after_commit, :later, later}
             ]
    end

    test "returns an empty list when no hooks are registered" do
      assert Hooks.list() == []
    end
  end

  describe "unregister/2" do
    test "removes only the given hook", %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:after_commit, :a, fn _ -> send(test_pid, :a) end)
      Hooks.register(:after_commit, :b, fn _ -> send(test_pid, :b) end)
      Hooks.register(:before_commit, :a, fn _ -> send(test_pid, :before_a) end)

      assert :ok == Hooks.unregister(:after_commit, :a)

      assert [{:before_commit, :a, _}, {:after_commit, :b, _}] = Hooks.list()

      commit_post(shard_id, 1)

      assert {:messages, [:before_a, :b]} == Process.info(self(), :messages)
    end

    test "no-ops when the hook isn't registered" do
      Hooks.register(:after_commit, :a, fn _ -> :a end)

      assert :ok == Hooks.unregister(:after_commit, :unknown)
      assert :ok == Hooks.unregister(:before_commit, :a)

      assert [{:after_commit, :a, _}] = Hooks.list()
    end
  end

  describe "before_commit errors" do
    test "raise, throw and exit bubble up and keep the transaction open", %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:before_commit, :failing, fn _ -> fail(Process.get(:fail_with)) end)
      Hooks.register(:before_commit, :later, fn _ -> send(test_pid, :later) end)
      Hooks.register(:after_commit, :after, fn _ -> send(test_pid, :after) end)

      Enum.each([raise: RuntimeError, throw: :boom, exit: :boom], fn {kind, expected} ->
        Process.put(:fail_with, kind)
        DB.begin(@context, shard_id, :write)
        insert_post(1)

        assert catch_kind(kind, fn -> DB.commit() end) == expected
        assert %{context: @context, shard_id: ^shard_id} = LocalState.get_current_context!()
        DB.rollback()
      end)

      refute_received :later
      refute_received :after
      assert [] == TestDB.with_read({@context, shard_id}, &all_posts/0)
    end
  end

  describe "before_release" do
    test "runs before after_commit, with the same payload", %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:before_commit, :before, fn _ -> DB.assign(:seen_by, :before) end)
      Hooks.register(:after_commit, :after, &send(test_pid, {:after, &1}))
      Hooks.register(:before_release, :before_release, &send(test_pid, {:before_release, &1}))

      DB.begin(@context, shard_id, :write)
      insert_post(1)
      DB.assign(:note, "hello")
      DB.commit()

      assert {:messages, [{:before_release, before_release}, {:after, after_commit}]} =
               Process.info(self(), :messages)

      assert before_release == after_commit
      assert %{context: @context, shard_id: ^shard_id, capture?: true} = before_release
      assert before_release.assigns == %{note: "hello", seen_by: :before}
      assert [%{"t" => "posts", "op" => "insert", "pk" => %{"id" => 1}}] = before_release.changes
    end

    test "sees the committed data on the held connection, outside a transaction",
         %{shard_id: shard_id} do
      test_pid = self()

      Hooks.register(:before_release, :before_release, fn _ ->
        %{repo_pid: repo_pid} = LocalState.get_current_context!()
        other_reader = Task.async(fn -> TestDB.with_read({@context, shard_id}, &all_posts/0) end)
        transaction_id = :sys.get_state(repo_pid).transaction_id

        send(
          test_pid,
          {:before_release, repo_pid, transaction_id, all_posts(), Task.await(other_reader)}
        )
      end)

      DB.begin(@context, shard_id, :write)
      %{repo_pid: repo_pid} = LocalState.get_current_context!()
      insert_post(1)

      assert "" == capture_log(fn -> assert :ok == DB.commit() end)
      assert_received {:before_release, ^repo_pid, nil, [%Post{id: 1}], [%Post{id: 1}]}
    end

    test "no other write can commit on the shard until it returns", %{shard_id: shard_id} do
      test_pid = self()
      {:ok, manager} = Manager.Registry.fetch_or_create(@context, shard_id)

      Hooks.register(:before_release, :before_release, fn
        _ when self() == test_pid ->
          writer =
            Task.async(fn ->
              DB.begin(@context, shard_id, :write, queue_warning_threshold: :infinity)
              insert_post(2)
              DB.commit()
            end)

          wait_for_write_queue(manager)
          send(test_pid, {:before_release, writer, Task.yield(writer, 0), all_posts()})

        _ ->
          :ok
      end)

      commit_post(shard_id, 1)

      assert_received {:before_release, writer, nil, [%Post{id: 1}]}
      assert :ok == Task.await(writer)
      assert [%Post{id: 1}, %Post{id: 2}] = TestDB.with_read({@context, shard_id}, &all_posts/0)
    end

    test "runs on writes without capture", %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:before_release, :before_release, &send(test_pid, {:before_release, &1}))

      DB.begin(@context, shard_id, :write, capture: false)
      insert_post(1)
      DB.commit()

      assert_received {:before_release, %{capture?: false, changes: []}}
    end

    test "doesn't run on rollbacks, reads, writes without hooks or a failed COMMIT",
         %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:before_release, :before_release, fn _ -> send(test_pid, :before_release) end)

      DB.begin(@context, shard_id, :write)
      insert_post(1)
      DB.rollback()

      DB.begin(@context, shard_id, :read)
      DB.commit()

      DB.begin(@context, shard_id, :write, hooks: false)
      insert_post(1)
      DB.commit()

      DB.begin(@context, shard_id, :write)
      insert_post(2)
      Repo.flag_capture_failed(LocalState.get_current_context!().repo_pid)
      assert {{:error, :capture_failed}, _log} = with_log(&DB.commit/0)

      refute_received :before_release
    end

    test "raise, throw and exit release the connection, run after_commit, then raise",
         %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:before_release, :failing, fn _ -> fail(Process.get(:fail_with)) end)
      Hooks.register(:before_release, :later, fn _ -> send(test_pid, :later) end)
      Hooks.register(:after_commit, :after, fn _ -> send(test_pid, :after) end)

      [
        raise: {:error, %RuntimeError{message: "boom"}},
        throw: {:throw, :boom},
        exit: {:exit, :boom}
      ]
      |> Enum.with_index(1)
      |> Enum.each(fn {{fail_with, {kind, reason}}, id} ->
        Process.put(:fail_with, fail_with)

        DB.begin(@context, shard_id, :write, queue_timeout: 0)
        insert_post(id)

        {error, stacktrace} =
          try do
            DB.commit()
          rescue
            error in DB.AfterCommitError -> {error, __STACKTRACE__}
          end

        assert %DB.AfterCommitError{kind: ^kind, reason: ^reason} = error
        assert error.stacktrace == stacktrace
        assert Enum.any?(stacktrace, &match?({__MODULE__, :fail, 1, _}, &1))
        assert Exception.message(error) =~ "boom"
        refute LocalState.has_current_context?()
        assert_received :after
      end)

      refute_received :later
      assert [%{id: 1}, %{id: 2}, %{id: 3}] = TestDB.with_read({@context, shard_id}, &all_posts/0)
    end

    test "when the caller dies while it runs, the write stays and the connection is released",
         %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:after_commit, :after, fn _ -> send(test_pid, :after) end)

      Hooks.register(:before_release, :before_release, fn _ ->
        send(test_pid, {:before_release, self()})
        Process.sleep(:infinity)
      end)

      caller = spawn(fn -> commit_post(shard_id, 1) end)
      assert_receive {:before_release, ^caller}
      {:ok, manager} = Manager.Registry.fetch_or_create(@context, shard_id)
      Process.exit(caller, :kill)
      wait_for_release(manager)

      Hooks.unregister(:before_release, :before_release)
      commit_post(shard_id, 2)

      assert {:messages, [:after]} == Process.info(self(), :messages)
      assert [%Post{id: 1}, %Post{id: 2}] = TestDB.with_read({@context, shard_id}, &all_posts/0)
    end

    test "when the lease times out while it runs, the write stays and the connection is released",
         %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:after_commit, :after, fn _ -> send(test_pid, :after) end)

      Hooks.register(:before_release, :before_release, fn _ ->
        send(test_pid, {:before_release, self()})
        Process.sleep(:infinity)
      end)

      {caller, monitor_ref} =
        spawn_monitor(fn ->
          DB.begin(@context, shard_id, :write, timeout: 500)
          insert_post(1)
          DB.commit()
        end)

      assert_receive {:before_release, ^caller}, 1_000
      assert_receive {:DOWN, ^monitor_ref, :process, ^caller, :feebdb_repo_timeout}, 5_000

      Hooks.unregister(:before_release, :before_release)
      DB.begin(@context, shard_id, :write, queue_timeout: 0)
      insert_post(2)
      DB.commit()

      assert {:messages, [:after]} == Process.info(self(), :messages)
      assert [%Post{id: 1}, %Post{id: 2}] = TestDB.with_read({@context, shard_id}, &all_posts/0)
    end

    test "a release that fails because the manager died still removes the context, then raises",
         %{shard_id: outer_shard_id} do
      test_pid = self()
      {:ok, inner_shard_id, _} = Test.Feeb.DB.Setup.new_test_db(@context)
      Hooks.register(:after_commit, :after, &send(test_pid, {:after, &1.shard_id}))

      Hooks.register(:before_release, :stop_manager, fn
        %{shard_id: ^inner_shard_id} -> stop_manager()
        _ -> :ok
      end)

      DB.begin(@context, outer_shard_id, :write)
      insert_post(1)
      DB.begin(@context, inner_shard_id, :write)
      insert_post(1)

      error = assert_raise(DB.AfterCommitError, &DB.commit/0)
      assert %DB.AfterCommitError{kind: :exit, reason: {:noproc, {GenServer, :call, _}}} = error
      assert Exception.message(error) =~ "the transaction committed"

      assert %{shard_id: ^outer_shard_id} = LocalState.get_current_context!()
      assert 1 == LocalState.count_open_contexts()
      insert_post(2)
      assert :ok == DB.commit()

      assert {:messages, [{:after, ^inner_shard_id}, {:after, ^outer_shard_id}]} =
               Process.info(self(), :messages)

      {inner_posts, _log} =
        with_log(fn -> TestDB.with_read({@context, inner_shard_id}, &all_posts/0) end)

      assert [%Post{id: 1}] = inner_posts

      assert [%Post{id: 1}, %Post{id: 2}] =
               TestDB.with_read({@context, outer_shard_id}, &all_posts/0)
    end
  end

  describe "after_commit" do
    test "errors are logged and do not stop other hooks or the commit", %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:after_commit, :failing, fn _ -> raise "boom" end)
      Hooks.register(:after_commit, :working, fn _ -> send(test_pid, :working) end)

      log = capture_log(fn -> commit_post(shard_id, 1) end)

      assert log =~ "FeebDB after_commit hook :failing failed"
      assert log =~ "boom"
      assert_received :working
      assert [%Post{id: 1}] = TestDB.with_read({@context, shard_id}, &all_posts/0)
    end

    test "the write connection is released before they run", %{shard_id: shard_id} do
      test_pid = self()

      # Only for the test's commit, since the task's commit runs the hooks too
      Hooks.register(:after_commit, :take_connection, fn
        %{shard_id: shard_id} when self() == test_pid ->
          task =
            Task.async(fn ->
              # Fails right away if the connection is still held
              DB.begin(@context, shard_id, :write, queue_timeout: 0)
              DB.commit()
            end)

          send(test_pid, {:other_process, Task.await(task)})

        _ ->
          :ok
      end)

      commit_post(shard_id, 1)

      assert_received {:other_process, :ok}
    end

    test "hooks don't run when the commit fails", %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:after_commit, :after, fn _ -> send(test_pid, :after) end)

      DB.begin(@context, shard_id, :write)
      insert_post(1)

      # Flag the Repo as if a change couldn't be captured
      Repo.flag_capture_failed(LocalState.get_current_context!().repo_pid)

      {result, log} = with_log(&DB.commit/0)
      assert {:error, :capture_failed} == result
      assert log =~ "Refusing to COMMIT: a change in this transaction was not captured"
      refute_received :after
      assert [] == TestDB.with_read({@context, shard_id}, &all_posts/0)
    end
  end

  describe "on_shard_open" do
    test "runs once per load, with the shard's path", %{shard_id: shard_id} = ctx do
      test_pid = self()
      on_shard_open(shard_id, &send(test_pid, {:open, &1}))

      commit_post(shard_id, 1)
      assert [%Post{id: 1}] = TestDB.with_read({@context, shard_id}, &all_posts/0)
      commit_post(shard_id, 2)

      assert {:messages, [{:open, payload}]} = Process.info(self(), :messages)
      assert payload == %{context: @context, shard_id: shard_id, path: ctx.db}
    end

    test "runs again after an eviction", %{shard_id: shard_id} do
      test_pid = self()
      on_shard_open(shard_id, fn _ -> send(test_pid, :open) end)

      commit_post(shard_id, 1)
      assert :ok == DB.evict(@context, shard_id, fn _path -> :ok end)
      assert [%Post{id: 1}] = TestDB.with_read({@context, shard_id}, &all_posts/0)

      assert {:messages, [:open, :open]} == Process.info(self(), :messages)
    end

    test "runs before the shard is migrated, also through ensure_migrated/1",
         %{shard_id: shard_id} = ctx do
      test_pid = self()
      File.rm!(ctx.db)
      {:ok, manager} = Manager.Registry.fetch_or_create(@context, shard_id)
      on_shard_open(shard_id, &send(test_pid, {:open, File.exists?(&1.path)}))

      assert :ok == Manager.ensure_migrated(manager)
      assert %{loaded?: true, migrated?: true} = :sys.get_state(manager)
      assert [] == TestDB.with_read({@context, shard_id}, &all_posts/0)

      assert {:messages, [{:open, false}]} == Process.info(self(), :messages)
    end

    @tag capture_log: true
    test "a migration that fails after the hook doesn't run the hook again",
         %{shard_id: shard_id} = ctx do
      test_pid = self()
      File.rm!(ctx.db)
      File.mkdir!(ctx.db)
      {:ok, manager} = Manager.Registry.fetch_or_create(@context, shard_id)
      on_shard_open(shard_id, fn _ -> send(test_pid, :open) end)

      assert_raise DB.MigrationError, fn -> DB.begin(@context, shard_id, :write) end
      refute LocalState.has_current_context?()
      assert %{loaded?: true, migrated?: false} = :sys.get_state(manager)

      File.rmdir!(ctx.db)
      commit_post(shard_id, 1)

      assert %{loaded?: true, migrated?: true} = :sys.get_state(manager)
      assert {:messages, [:open]} == Process.info(self(), :messages)
    end

    test "raise, throw and exit fail the begin, and the next begin runs it again",
         %{shard_id: shard_id} do
      test_pid = self()
      {:ok, manager} = Manager.Registry.fetch_or_create(@context, shard_id)

      Enum.each([raise: RuntimeError, throw: :boom, exit: :boom], fn {kind, expected} ->
        on_shard_open(shard_id, fn _ ->
          send(test_pid, {:opening, kind})
          fail(kind)
        end)

        assert catch_kind(kind, fn -> DB.begin(@context, shard_id, :write) end) == expected
        assert_received {:opening, ^kind}
        refute LocalState.has_current_context?()
        refute :sys.get_state(manager).loaded?
      end)

      on_shard_open(shard_id, fn _ -> send(test_pid, :opened) end)
      commit_post(shard_id, 1)

      assert_received :opened
      assert :sys.get_state(manager).loaded?
      assert {:ok, manager} == Manager.Registry.fetch(@context, shard_id)
    end

    test "callers waiting while it fails run it again in turn, and fail the same way",
         %{shard_id: shard_id} do
      test_pid = self()
      {:ok, manager} = Manager.Registry.fetch_or_create(@context, shard_id)

      on_shard_open(shard_id, fn _ ->
        send(test_pid, {:opening, self()})
        receive do: (:fail -> raise "boom")
      end)

      callers =
        Enum.map(1..3, fn _ ->
          Task.async(fn -> catch_kind(:raise, fn -> DB.begin(@context, shard_id, :read) end) end)
        end)

      Enum.each([2, 1, 0], fn waiting ->
        assert_receive {:opening, hook_pid}
        wait_for_fetches(manager, waiting)
        send(hook_pid, :fail)
      end)

      assert [RuntimeError, RuntimeError, RuntimeError] == Task.await_many(callers)
      refute :sys.get_state(manager).loaded?

      on_shard_open(shard_id, fn _ -> send(test_pid, :opened) end)
      commit_post(shard_id, 1)
      assert_received :opened
    end

    test "when its process dies, the begin exits with the same reason and the manager survives",
         %{shard_id: shard_id} do
      test_pid = self()
      {:ok, manager} = Manager.Registry.fetch_or_create(@context, shard_id)

      on_shard_open(shard_id, fn _ ->
        spawn_link(fn -> exit(:linked_crash) end)
        Process.sleep(:infinity)
      end)

      assert :linked_crash == catch_exit(DB.begin(@context, shard_id, :read))

      on_shard_open(shard_id, fn _ ->
        send(test_pid, {:opening, self()})
        Process.sleep(:infinity)
      end)

      caller = Task.async(fn -> catch_exit(DB.begin(@context, shard_id, :read)) end)
      assert_receive {:opening, hook_pid}
      Process.exit(hook_pid, :kill)

      assert :killed == Task.await(caller)
      assert {:ok, manager} == Manager.Registry.fetch(@context, shard_id)
      refute :sys.get_state(manager).loaded?

      on_shard_open(shard_id, fn _ -> send(test_pid, :opened) end)
      commit_post(shard_id, 1)
      assert_received :opened
    end

    test "a begin that arrives during an eviction waits for it, then reloads the shard",
         %{shard_id: shard_id} do
      test_pid = self()
      on_shard_open(shard_id, fn _ -> send(test_pid, :open) end)

      commit_post(shard_id, 1)
      {:ok, manager} = Manager.Registry.fetch(@context, shard_id)

      eviction =
        Task.async(fn ->
          DB.evict(@context, shard_id, fn _path ->
            send(test_pid, {:evicting, self()})
            receive do: (:finish_eviction -> :ok)
          end)
        end)

      assert_receive {:evicting, evicting_pid}
      reader = Task.async(fn -> TestDB.with_read({@context, shard_id}, &all_posts/0) end)
      wait_for_fetches(manager, 1)

      refute Task.yield(reader, 0)
      send(evicting_pid, :finish_eviction)

      assert :ok == Task.await(eviction)
      assert [%Post{id: 1}] = Task.await(reader)
      assert {:messages, [:open, :open]} == Process.info(self(), :messages)
    end
  end

  describe "assigns" do
    test "are dropped on rollback", %{shard_id: shard_id} do
      test_pid = self()
      Hooks.register(:before_commit, :before, &send(test_pid, {:before, &1.assigns}))

      DB.begin(@context, shard_id, :write)
      DB.assign(:note, "dropped")
      DB.rollback()

      DB.begin(@context, shard_id, :write)
      assert DB.assigns() == %{}
      DB.commit()

      # Only the second transaction ran the hook, since rollbacks don't run hooks
      assert {:messages, [{:before, assigns}]} = Process.info(self(), :messages)
      assert assigns == %{}
    end

    test "need a write transaction", %{shard_id: shard_id} do
      assert_raise DB.NoWriteTransactionError, fn -> DB.assign(:note, 1) end
      assert_raise DB.NoWriteTransactionError, fn -> DB.assigns() end

      DB.begin(@context, shard_id, :read)
      assert_raise DB.NoWriteTransactionError, fn -> DB.assign(:note, 1) end
      DB.commit()
    end
  end

  describe "on_connection_open" do
    test "runs on each Repo connection, after FeebDB's pragmas", %{shard_id: shard_id, db: db} do
      test_pid = self()

      Hooks.register(:on_connection_open, :tune, fn %{conn: conn} = payload ->
        :ok = SQLite.exec(conn, "PRAGMA wal_autocheckpoint=64")
        :ok = SQLite.exec(conn, "PRAGMA cache_size=100")
        send(test_pid, {:opened, payload})
      end)

      Enum.each([:readwrite, :readonly], fn mode ->
        {:ok, pid} = start_supervised({Repo, {@context, shard_id, db, mode, nil}}, id: mode)
        conn = :sys.get_state(pid).conn

        assert_receive {:opened,
                        %{context: @context, shard_id: ^shard_id, mode: ^mode, conn: ^conn}}

        assert [[64]] == SQLite.raw!(conn, "PRAGMA wal_autocheckpoint")
        assert [[100]] == SQLite.raw!(conn, "PRAGMA cache_size")
      end)
    end

    @tag capture_log: true
    test "one that fails crashes its Repo, and with it the shard's manager and other Repos" do
      shard_id = System.unique_integer([:positive])

      Hooks.register(:on_connection_open, :failing, fn
        %{shard_id: ^shard_id, mode: :readonly} -> raise "boom"
        _ -> :ok
      end)

      TestDB.with_write({@context, shard_id}, fn -> :ok end)

      {:ok, manager} = Manager.Registry.fetch_or_create(@context, shard_id)
      %{write_1: %{pid: writer}} = :sys.get_state(manager)
      manager_ref = Process.monitor(manager)
      writer_ref = Process.monitor(writer)

      reader = Task.async(fn -> catch_exit(DB.begin(@context, shard_id, :read)) end)

      assert {{%RuntimeError{message: "boom"}, _}, _} = Task.await(reader)
      assert_receive {:DOWN, ^manager_ref, :process, ^manager, _}
      assert_receive {:DOWN, ^writer_ref, :process, ^writer, _}
    end
  end

  defp insert_post(id), do: Post.new(%{id: id, title: "Post #{id}", body: "Body"}) |> DB.insert!()
  defp all_posts, do: DB.all(Post) |> Enum.sort_by(& &1.id)

  defp commit_post(shard_id, id) do
    DB.begin(@context, shard_id, :write)
    insert_post(id)
    DB.commit()
  end

  defp on_shard_open(shard_id, callback) do
    Hooks.register(:on_shard_open, :test, fn
      %{shard_id: ^shard_id} = payload -> callback.(payload)
      _ -> :ok
    end)
  end

  defp wait_for_write_queue(manager) do
    if :queue.is_empty(:sys.get_state(manager).write_queue) do
      :timer.sleep(1)
      wait_for_write_queue(manager)
    end
  end

  defp stop_manager do
    %{manager_pid: manager_pid, repo_pid: repo_pid} = LocalState.get_current_context!()
    repo_ref = Process.monitor(repo_pid)
    :ok = DynamicSupervisor.terminate_child(Manager.Supervisor, manager_pid)
    receive do: ({:DOWN, ^repo_ref, :process, _, _} -> :ok)
  end

  defp wait_for_release(manager) do
    if :sys.get_state(manager).write_1.busy? do
      :timer.sleep(1)
      wait_for_release(manager)
    end
  end

  defp wait_for_fetches(manager, count) do
    {:messages, messages} = Process.info(manager, :messages)

    if Enum.count(messages, &match?({:"$gen_call", _, {:fetch, _, _}}, &1)) < count do
      :timer.sleep(1)
      wait_for_fetches(manager, count)
    end
  end

  defp fail(:raise), do: raise("boom")
  defp fail(:throw), do: throw(:boom)
  defp fail(:exit), do: exit(:boom)

  defp catch_kind(:raise, fun), do: assert_raise(RuntimeError, fun).__struct__
  defp catch_kind(:throw, fun), do: catch_throw(fun.())
  defp catch_kind(:exit, fun), do: catch_exit(fun.())
end
