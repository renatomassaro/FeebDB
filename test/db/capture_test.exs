defmodule Feeb.DB.CaptureTest do
  use Test.Feeb.DBCase, async: true
  alias Feeb.DB.{Capture, LocalState, Migrator, Schema, Snapshot, SQLite}
  alias Test.Feeb.DB, as: TestDB
  alias Sample.{BinaryPK, Friend, OrderItems, Post, Revision, User}

  @context :test

  describe "insert" do
    test "captures the row of a templated insert", %{shard_id: shard_id} do
      DB.begin(@context, shard_id, :write)

      post = new_post(1, is_draft: true) |> DB.insert!()

      assert [%{"t" => "posts", "op" => "insert", "pk" => %{"id" => 1}, "row" => row}] =
               last_changes()

      # Values are captured as they are stored in SQLite
      assert row == %{
               "id" => 1,
               "title" => "Post 1",
               "body" => "Body",
               "is_draft" => 1,
               "inserted_at" => to_string(post.inserted_at),
               "updated_at" => to_string(post.updated_at)
             }

      # Same thing when using the `returning` option
      assert {:ok, _} = new_post(2) |> DB.insert(returning: true)

      assert [%{"pk" => %{"id" => 2}, "row" => %{"title" => "Post 2", "body" => "Body"}}] =
               last_changes()
    end

    @tag db: :lobby
    test "captures the row of a hand-written insert", %{shard_id: shard_id} do
      DB.begin(:lobby, shard_id, :write)

      user =
        %{
          external_id: "ext_1",
          username: "phoebe",
          email: "phoebe@central.perk",
          password: "smelly_cat",
          inserted_at: "2024-01-01"
        }
        |> User.new()
        |> DB.insert!()

      assert [%{"t" => "users", "op" => "insert", "pk" => %{"id" => id}, "row" => row}] =
               last_changes()

      assert id == user.id

      assert row == %{
               "id" => id,
               "external_id" => "ext_1",
               "username" => "phoebe",
               "email" => "phoebe@central.perk",
               "password" => "smelly_cat",
               "inserted_at" => "2024-01-01"
             }
    end

    @tag :capture_log
    test "captures INSERT OR IGNORE only when the row was inserted", %{shard_id: shard_id} do
      DB.begin(@context, shard_id, :write)
      new_post(1) |> DB.insert!()

      # Post 1 already exists, so nothing is inserted and nothing is captured
      insert_or_ignore([1, "Other", "Body"])

      assert [[%{"pk" => %{"id" => 1}, "row" => %{"title" => "Post 1"}}]] =
               LocalState.get_current_context!().changes

      insert_or_ignore([2, "Post 2", "Body"])

      assert [%{"t" => "posts", "op" => "insert", "pk" => %{"id" => 2}, "row" => row}] =
               last_changes()

      # The whole row as stored, including the columns the insert left out
      assert row == %{
               "id" => 2,
               "title" => "Post 2",
               "body" => "Body",
               "is_draft" => nil,
               "inserted_at" => nil,
               "updated_at" => nil
             }
    end

    test "captures the primary key SQLite assigns, and returns it", %{shard_id: shard_id} do
      DB.begin(@context, shard_id, :write)
      {:ok, post} = %{title: "No id", body: "Body"} |> Post.new() |> DB.insert()

      assert [%{"pk" => %{"id" => id}, "row" => %{"id" => id}}] = last_changes()
      assert is_integer(id) and id == post.id
    end

    test "returns an error when it writes several rows", %{shard_id: shard_id} do
      DB.begin(@context, shard_id, :write)
      repo_pid = LocalState.get_current_context!().repo_pid
      bindings = [1, "Post 1", "Body", 2, "Post 2", "Body"]

      # An INSERT with multiple VALUES being inserted isn't supported
      assert {:error, :multiple_results} ==
               Feeb.DB.Repo.insert(repo_pid, {:posts, :insert_two_values}, bindings, [])

      assert Process.alive?(repo_pid)
    end
  end

  test "raises and rolls back when the change can't be captured", %{shard_id: shard_id} do
    shard = {@context, shard_id}

    assert_raise Feeb.DB.CaptureError, ~r/without primary key/, fn ->
      TestDB.with_write(shard, fn ->
        send(self(), {:repo_pid, LocalState.get_current_context!().repo_pid})
        break_posts_table!()
        DB.update_all({:posts, :publish_posts_by_title}, ["Post"])
      end)
    end

    # The Repo is still alive, and everything was rolled back
    assert_received {:repo_pid, repo_pid}
    assert Process.alive?(repo_pid)
    assert [] == TestDB.with_read(shard, fn -> DB.all(Post) end)
  end

  test "refuses to commit once a change couldn't be captured", %{shard_id: shard_id} do
    shard = {@context, shard_id}

    DB.begin(@context, shard_id, :write)
    break_posts_table!()

    # The caller rescues the capture error and tries to commit anyways
    assert_raise Feeb.DB.CaptureError, ~r/without primary key/, fn ->
      DB.update_all({:posts, :publish_posts_by_title}, ["Post"])
    end

    {result, log} = with_log(&DB.commit/0)
    assert {:error, :capture_failed} == result
    assert log =~ "Refusing to COMMIT: a change in this transaction was not captured"

    # Connection was released and the transaction rolled back
    refute LocalState.has_current_context?()
    assert [] == TestDB.with_read(shard, fn -> DB.all(Post) end)

    # The flag doesn't carry over to the next transaction
    TestDB.with_write(shard, fn -> new_post(1) |> DB.insert!() end)
    assert [%Post{id: 1}] = TestDB.with_read(shard, fn -> DB.all(Post) end)
  end

  test "captures updates", %{shard_id: shard_id} do
    DB.begin(@context, shard_id, :write)

    new_post(1) |> DB.insert!() |> Post.change_title("New title") |> DB.update!()

    assert [%{"t" => "posts", "op" => "update", "pk" => %{"id" => 1}, "row" => row}] =
             last_changes()

    assert %{"id" => 1, "title" => "New title", "body" => "Body"} = row
  end

  test "captures update_all and delete_all", %{shard_id: shard_id} do
    DB.begin(@context, shard_id, :write)

    new_post(1, title: "Post", is_draft: true) |> DB.insert!()
    new_post(2, title: "Post", is_draft: true) |> DB.insert!()
    new_post(3, title: "Other", is_draft: true) |> DB.insert!()

    assert {:ok, nil} == DB.update_all({:posts, :publish_posts_by_title}, ["Post"])

    assert [
             %{"op" => "update", "pk" => %{"id" => 1}, "row" => %{"is_draft" => 0}},
             %{"op" => "update", "pk" => %{"id" => 2}, "row" => %{"is_draft" => 0}}
           ] = Enum.sort_by(last_changes(), & &1["pk"]["id"])

    assert {:ok, nil} == DB.delete_all({:posts, :delete_all_drafts}, [])

    assert [%{"op" => "delete", "pk" => %{"id" => 3}, "row" => %{"title" => "Other"}}] =
             last_changes()
  end

  test "captures deletes, with and without RETURNING", %{shard_id: shard_id} do
    DB.begin(@context, shard_id, :write)

    friend = DB.one({:friends, :get_by_id}, [1])
    assert {:ok, nil} == DB.delete(friend, returning: false)

    assert [%{"t" => "friends", "op" => "delete", "pk" => %{"id" => 1}, "row" => row}] =
             last_changes()

    assert row == %{"id" => 1, "name" => "Phoebe", "sibling_count" => nil}

    friend = DB.one({:friends, :get_by_id}, [2])
    assert {:ok, ^friend} = DB.delete(friend)
    assert [%{"op" => "delete", "pk" => %{"id" => 2}}] = last_changes()
  end

  @tag capture_log: true
  test "does not capture failed queries", %{shard_id: shard_id} do
    DB.begin(@context, shard_id, :write)

    new_post(1) |> DB.insert!()
    assert {:error, _} = new_post(1) |> DB.insert()

    # Only the first insert was captured
    assert [[%{"op" => "insert", "pk" => %{"id" => 1}}]] = LocalState.get_current_context!().changes
  end

  describe "capture is off" do
    @tag db: :uncaptured
    test "when the context does not enable it", %{shard_id: shard_id} do
      DB.begin(:uncaptured, shard_id, :write)
      new_post(1) |> DB.insert!()
      # Without capture, `returning: true` still gets `RETURNING <params>`
      assert {:ok, %{id: 2, title: "Post 2"}} = new_post(2) |> DB.insert(returning: true)
      assert %{capture?: false, changes: []} = LocalState.get_current_context!()
    end

    test "when the write disables it, and on reads", %{shard_id: shard_id} do
      DB.begin(@context, shard_id, :write, capture: false)
      new_post(1) |> DB.insert!()
      assert %{capture?: false, changes: []} = LocalState.get_current_context!()
      DB.commit()

      DB.begin(@context, shard_id, :read)
      assert %{capture?: false, changes: []} = LocalState.get_current_context!()
    end
  end

  describe "apply!/2" do
    @tag :capture_log
    test "reproduces the shard its changes were captured on", %{shard_id: shard_id, db: db} do
      File.rm!(db)
      assert :migrated == Migrator.migrate_file!(db, @context)

      DB.begin(@context, shard_id, :write)

      post_1 = new_post(1, is_draft: true) |> DB.insert!()
      new_post(2, title: "Draft", is_draft: true) |> DB.insert!()
      new_post(3, title: "Post", is_draft: true) |> DB.insert!()
      post_5 = new_post(5) |> DB.insert!()
      post_1 |> Post.change_title("Post") |> DB.update!()
      DB.update_all({:posts, :publish_posts_by_title}, ["Post"])
      DB.delete_all({:posts, :delete_all_drafts}, [])
      DB.delete!(post_5)
      upsert([1, "Upserted", "Body"])
      upsert([4, "Post 4", "Body"])

      phoebe = %{id: 1, name: "Phoebe"} |> Friend.new() |> DB.insert!()
      joey = %{id: 2, name: "Joey"} |> Friend.new() |> DB.insert!()
      phoebe |> Friend.update(%{name: "Phoebe Buffay"}) |> DB.update!()
      DB.delete!(joey)

      item_1 = %{order_id: 1, product_id: 1, quantity: 1, price: 10} |> OrderItems.new()
      item_2 = %{order_id: 1, product_id: 2, quantity: 1, price: 20} |> OrderItems.new()
      item_1 |> DB.insert!() |> OrderItems.update(%{quantity: 5}) |> DB.update!()
      item_2 |> DB.insert!() |> DB.delete!()

      invalid_utf8 = %{id: <<0, 159, 255>>, name: "Invalid UTF-8"} |> BinaryPK.new() |> DB.insert!()
      %{id: "abc", name: "Valid UTF-8"} |> BinaryPK.new() |> DB.insert!()
      invalid_utf8 |> Schema.update(%{name: "Renamed"}) |> DB.update!()

      changes = LocalState.get_current_context!().changes |> Enum.reverse() |> List.flatten()
      DB.commit()

      replica = db <> ".replica"
      assert :migrated == Migrator.migrate_file!(replica, @context)
      assert :ok == Capture.apply!(replica, changes)
      assert [] == open_files(replica)

      replica_dump = dump(replica)
      assert dump(db) == replica_dump

      assert %{
               "posts" => [["1", "'Upserted'" | _], ["3", "'Post'" | _], ["4", "'Post 4'" | _]],
               "friends" => [["1", "'Phoebe Buffay'", "NULL"]],
               "order_items" => [["1", "1", "5", "10" | _]],
               "binary_pks" => [["X'009FFF'", "'Renamed'"], ["X'616263'", "'Valid UTF-8'"]]
             } = replica_dump
    end

    test "reproduces a table keyed by a unique index", %{shard_id: shard_id, db: db} do
      File.rm!(db)
      Migrator.migrate_file!(db, @context)

      DB.begin(@context, shard_id, :write)
      first = %{entry_id: 1, revision_id: 1, body: "First"} |> Revision.new() |> DB.insert!()
      second = %{entry_id: 1, revision_id: 2, body: "Second"} |> Revision.new() |> DB.insert!()
      %{entry_id: 2, revision_id: 1, body: "Other"} |> Revision.new() |> DB.insert!()
      first |> Revision.update(%{body: "First, edited"}) |> DB.update!()
      DB.delete!(second)

      changes = LocalState.get_current_context!().changes |> Enum.reverse() |> List.flatten()
      DB.commit()

      assert [%{"pk" => %{"entry_id" => 1, "revision_id" => 1}} | _] = changes

      replica = db <> ".replica"
      Migrator.migrate_file!(replica, @context)
      assert :ok == Capture.apply!(replica, changes)

      replica_dump = dump(replica)
      assert dump(db) == replica_dump
      assert [["1", "1", "'First, edited'"], ["2", "1", "'Other'"]] == replica_dump["revisions"]
    end

    test "reproduces sqlite_sequence and every storage class", %{db: db} do
      source = db <> ".source"
      replica = db <> ".replica"

      create_table =
        "CREATE TABLE counters (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, score REAL, " <>
          "data blob, total INTEGER)"

      run_sql!(source, [
        create_table,
        "INSERT INTO counters (name, score, data, total) VALUES ('a', 1.5, x'00ff', 1)",
        "INSERT INTO counters (name, score, data, total) VALUES ('b', 2, x'74657874', NULL)",
        "INSERT INTO counters (name, score, data, total) VALUES (NULL, NULL, NULL, 3)"
      ])

      run_sql!(replica, [create_table])

      columns = ["id", "name", "score", "data", "total"]

      inserts =
        source
        |> Snapshot.query!("SELECT * FROM counters ORDER BY id", [])
        |> Enum.map(fn [id | _] = row ->
          %{"t" => "counters", "op" => "insert", "pk" => %{"id" => id}, "row" => zip(columns, row)}
        end)

      run_sql!(source, ["DELETE FROM counters WHERE id = 3"])
      delete = %{"t" => "counters", "op" => "delete", "pk" => %{"id" => 3}, "row" => %{}}

      assert :ok == Capture.apply!(replica, inserts ++ [delete])

      replica_dump = dump(replica)
      counters = [["1", "'a'", "1.5", "X'00FF'", "1"], ["2", "'b'", "2.0", "X'74657874'", "NULL"]]

      assert dump(source) == replica_dump
      assert [["'counters'", "3"]] == replica_dump["sqlite_sequence"]
      assert counters == replica_dump["counters"]
    end

    test "keeps edge values exactly, through upserts and deletes of missing rows", %{db: db} do
      replica = db <> ".replica"
      create_table = "CREATE TABLE edges (id INTEGER PRIMARY KEY, n INTEGER, t TEXT, b BLOB) STRICT"
      run_sql!(replica, [create_table])

      integers = [-9_223_372_036_854_775_808, -1, 0, 9_223_372_036_854_775_807]
      texts = ["", "007", "1e3", "NULL", ~s({"a": 1}), "a" <> <<0>> <> "b", "日本語", "🙂"]
      blobs = [<<>>, <<0>>, :crypto.strong_rand_bytes(16), :crypto.strong_rand_bytes(1_000)]

      rows =
        [texts, integers ++ integers, blobs ++ blobs]
        |> Enum.zip()
        |> Enum.with_index(1)
        |> Enum.map(fn {{t, n, b}, id} -> %{"id" => id, "n" => n, "t" => t, "b" => b} end)

      insert = fn row ->
        %{"t" => "edges", "op" => "insert", "pk" => %{"id" => row["id"]}, "row" => row}
      end

      upserted = %{"id" => 2, "n" => 42, "t" => "🙂", "b" => <<0>>}
      delete_missing = %{"t" => "edges", "op" => "delete", "pk" => %{"id" => 99}}
      delete_existing = %{"t" => "edges", "op" => "delete", "pk" => %{"id" => 3}}
      changes = Enum.map(rows, insert) ++ [insert.(upserted), delete_missing, delete_existing]

      assert :ok == Capture.apply!(replica, changes)

      expected =
        rows
        |> Map.new(&{&1["id"], &1})
        |> Map.put(2, upserted)
        |> Map.delete(3)
        |> Map.values()
        |> Enum.sort_by(& &1["id"])
        |> Enum.map(&[&1["id"], "integer", &1["n"], "text", &1["t"], "blob", &1["b"]])

      sql = "SELECT id, typeof(n), n, typeof(t), t, typeof(b), b FROM edges ORDER BY id"
      assert expected == SQLite.with_file!(replica, :readonly, &SQLite.raw!(&1, sql))
    end

    test "raises on a change without a usable primary key", %{db: db} do
      replica = db <> ".replica"
      Migrator.migrate_file!(replica, @context)
      row = post_row(1)

      [
        %{"t" => "posts", "op" => "insert", "row" => row},
        %{"t" => "posts", "op" => "insert", "pk" => %{"id" => nil}, "row" => row},
        %{"t" => "posts", "op" => "update", "pk" => %{}, "row" => row},
        %{"t" => "posts", "op" => "delete", "pk" => %{"id" => 1, "title" => "Post 1"}},
        %{"t" => "order_items", "op" => "delete", "pk" => %{"order_id" => 1}},
        %{"t" => "revisions", "op" => "delete", "pk" => %{"entry_id" => 1}},
        %{"t" => "foo", "op" => "delete", "pk" => %{"id" => 1}}
      ]
      |> Enum.each(fn change ->
        assert_raise RuntimeError, ~r/primary key/, fn -> Capture.apply!(replica, [change]) end
      end)

      assert [] == open_files(replica)
    end

    test "raises when an insert's or update's row doesn't hold exactly the table's columns",
         %{db: db} do
      replica = db <> ".replica"
      Migrator.migrate_file!(replica, @context)
      pk = %{"id" => 1}

      [
        %{"t" => "posts", "op" => "insert", "pk" => pk},
        %{"t" => "posts", "op" => "insert", "pk" => pk, "row" => Map.delete(post_row(1), "body")},
        %{"t" => "posts", "op" => "update", "pk" => pk, "row" => Map.put(post_row(1), "x", 1)}
      ]
      |> Enum.each(fn change ->
        assert_raise RuntimeError, ~r/row doesn't match/, fn ->
          Capture.apply!(replica, [change])
        end
      end)
    end

    test "raises on an unknown table or operation", %{db: db} do
      replica = db <> ".replica"
      Migrator.migrate_file!(replica, @context)

      assert_raise RuntimeError, ~r/does not exist/, fn ->
        Capture.apply!(replica, [%{"t" => "missing", "op" => "delete", "pk" => %{"id" => 1}}])
      end

      assert_raise RuntimeError, ~r/Invalid change/, fn ->
        Capture.apply!(replica, [%{"t" => "posts", "op" => "upsert", "pk" => %{"id" => 1}}])
      end
    end

    test "rolls back every change when one fails", %{db: db} do
      replica = db <> ".replica"
      Migrator.migrate_file!(replica, @context)
      before = dump(replica)

      insert = %{"t" => "posts", "op" => "insert", "pk" => %{"id" => 1}, "row" => post_row(1)}
      not_an_integer = put_in(insert, ["row", "is_draft"], "yes")
      no_pk = Map.delete(insert, "pk")

      assert_raise RuntimeError, ~r/cannot store TEXT value in INTEGER column/, fn ->
        Capture.apply!(replica, [insert, not_an_integer])
      end

      assert_raise RuntimeError, ~r/primary key/, fn -> Capture.apply!(replica, [insert, no_pk]) end

      assert before == dump(replica)
      assert [] == open_files(replica)
    end

    test "raises on a missing file, without creating it", %{db: db} do
      path = db <> ".missing"

      assert_raise RuntimeError, ~r/does not exist/, fn -> Capture.apply!(path, []) end
      refute File.exists?(path)
    end
  end

  describe "apply_to!/2" do
    test "applies changes on the caller's connection and leaves it ready to close", %{db: db} do
      replica = db <> ".replica"
      Migrator.migrate_file!(replica, @context)
      {:ok, conn} = SQLite.open(replica)
      :ok = SQLite.exec(conn, "PRAGMA foreign_keys=1")
      :ok = SQLite.exec(conn, "PRAGMA synchronous=FULL")

      insert = %{"t" => "posts", "op" => "insert", "pk" => %{"id" => 1}, "row" => post_row(1)}
      assert :ok == Capture.apply_to!(conn, [insert])

      assert [[0]] == SQLite.raw!(conn, "PRAGMA foreign_keys")
      assert [[0]] == SQLite.raw!(conn, "PRAGMA synchronous")
      assert [[1, "Post 1"]] == SQLite.raw!(conn, "SELECT id, title FROM posts")

      assert :ok == SQLite.close(conn)
      assert [] == open_files(replica)
    end
  end

  defp new_post(id, attrs \\ []) do
    %{id: id, title: "Post #{id}", body: "Body"}
    |> Map.merge(Map.new(attrs))
    |> Post.new()
  end

  # DB.insert/2 only runs the templated insert, so we call the Repo directly
  defp insert_or_ignore(bindings) do
    repo_pid = LocalState.get_current_context!().repo_pid
    {:ok, _} = Feeb.DB.Repo.insert(repo_pid, {:posts, :insert_or_ignore}, bindings, [])
  end

  defp upsert(bindings) do
    repo_pid = LocalState.get_current_context!().repo_pid
    {:ok, _} = Feeb.DB.Repo.insert(repo_pid, {:posts, :upsert}, bindings, [])
  end

  defp post_row(id) do
    %{
      "id" => id,
      "title" => "Post #{id}",
      "body" => "Body",
      "is_draft" => 0,
      "inserted_at" => nil,
      "updated_at" => nil
    }
  end

  defp zip(columns, values), do: columns |> Enum.zip(values) |> Map.new()

  defp run_sql!(path, statements) do
    SQLite.with_file!(path, :readwrite, fn conn ->
      Enum.each(statements, fn sql -> :ok = SQLite.exec(conn, sql) end)
    end)
  end

  defp dump(path) do
    SQLite.with_file!(path, :readonly, fn conn ->
      conn
      |> SQLite.raw!("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
      |> Map.new(fn [table] -> {table, dump_table(conn, table)} end)
    end)
  end

  defp dump_table(conn, table) do
    columns =
      conn
      |> SQLite.raw!("SELECT name FROM pragma_table_info('#{table}') ORDER BY cid")
      |> Enum.map_join(", ", fn [name] -> "quote(\"#{name}\")" end)

    conn
    |> SQLite.raw!("SELECT #{columns} FROM \"#{table}\"")
    |> Enum.sort()
  end

  # Changes from the last captured query
  defp last_changes, do: hd(LocalState.get_current_context!().changes)

  # Recreates `posts`, within the current transaction, with an extra first column (so we can bypass
  # the boot validation). As a result, `RETURNING *` returns NULL where `Post` expect its `id`.
  # This causes an error that is caught on `Capture.changes`.
  # This is async friendly because it runs in a dedicated test shard.
  defp break_posts_table! do
    DB.raw!("DROP TABLE posts")

    DB.raw!("""
    CREATE TABLE posts (extra TEXT, id INTEGER PRIMARY KEY, title TEXT, body TEXT, is_draft INTEGER,
      inserted_at TEXT, updated_at TEXT) STRICT
    """)

    DB.raw!("INSERT INTO posts (id, title, body, is_draft) VALUES (1, 'Post', 'Body', 1)")
  end
end
