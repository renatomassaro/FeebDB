defmodule Feeb.DB.SnapshotTest do
  use Test.Feeb.DBCase, async: true
  alias Feeb.DB.Snapshot
  alias Sample.{OrderItems, Post}

  @context :test

  describe "write!/3" do
    test "copies what is committed while FeebDB writes to the source",
         %{shard_id: shard_id, db: db} do
      dest = db <> ".snapshot"
      commit_post(shard_id, 1)

      DB.begin(@context, shard_id, :write)
      DB.insert!(Post.new(%{id: 2, title: "Post 2", body: "Body"}))
      assert :ok == Snapshot.write!(db, dest)
      DB.commit()

      assert [[1]] == Snapshot.query!(dest, "SELECT id FROM posts", [])
      assert [[6]] == Snapshot.query!(dest, "SELECT count(*) FROM friends", [])
      assert [["delete"]] == Snapshot.query!(dest, "PRAGMA journal_mode", [])
      assert [Path.basename(dest)] == files_starting_with(dest)
      assert [] == open_files(dest)
    end

    test "every copy holds whole transactions while another process commits",
         %{shard_id: shard_id, db: db} do
      dest = db <> ".snapshot"
      test_pid = self()
      writer = spawn_link(fn -> write_until_stopped(shard_id, 1, test_pid) end)

      assert_receive :writing, 5_000
      counts = take_snapshots(db, dest, [])
      send(writer, :stop)

      assert length(counts) >= 20
      assert length(Enum.uniq(counts)) > 1
    end

    test "replaces the destination, also when it fsyncs", %{shard_id: shard_id, db: db} do
      dest = db <> ".snapshot"
      commit_post(shard_id, 1)
      Snapshot.write!(db, dest)

      commit_post(shard_id, 2)
      assert :ok == Snapshot.write!(db, dest, fsync: true)

      assert [[1], [2]] == Snapshot.query!(dest, "SELECT id FROM posts ORDER BY id", [])
      assert [Path.basename(dest)] == files_starting_with(dest)
      assert [] == open_files(dest)
    end

    test "raises on a missing source, and creates nothing", %{db: db} do
      source = db <> ".missing"
      dest = db <> ".snapshot"

      assert_raise RuntimeError, ~r/does not exist/, fn -> Snapshot.write!(source, dest) end

      refute File.exists?(source)
      assert [] == files_starting_with(dest)
    end

    test "removes the temporary file when the copy can't replace the destination", %{db: db} do
      dest = db <> ".snapshot"
      File.mkdir_p!("#{dest}/not_empty")
      on_exit(fn -> File.rm_rf!(dest) end)

      assert_raise File.RenameError, fn -> Snapshot.write!(db, dest) end

      assert [Path.basename(dest)] == files_starting_with(dest)
      assert [] == open_files(db)
    end
  end

  describe "write_bytes!/3" do
    test "writes a copy from its bytes, replacing the destination, also when it fsyncs",
         %{shard_id: shard_id, db: db} do
      dest = db <> ".snapshot"
      copy = db <> ".copy"
      commit_post(shard_id, 1)
      Snapshot.write!(db, copy)
      File.write!(dest, "not a database")

      assert :ok == Snapshot.write_bytes!(File.read!(copy), dest)
      assert [[1]] == Snapshot.query!(dest, "SELECT id FROM posts", [])

      commit_post(shard_id, 2)
      Snapshot.write!(db, copy)
      assert :ok == Snapshot.write_bytes!(File.read!(copy), dest, fsync: true)

      assert [[1], [2]] == Snapshot.query!(dest, "SELECT id FROM posts ORDER BY id", [])
      assert [Path.basename(dest)] == files_starting_with(dest)
    end

    test "removes the temporary file when it can't replace the destination", %{db: db} do
      dest = db <> ".snapshot"
      File.mkdir_p!("#{dest}/not_empty")
      on_exit(fn -> File.rm_rf!(dest) end)

      assert_raise File.RenameError, fn -> Snapshot.write_bytes!(File.read!(db), dest) end

      assert [Path.basename(dest)] == files_starting_with(dest)
    end
  end

  describe "query!/3" do
    test "runs one query on a file that FeebDB hasn't opened", %{db: db} do
      assert [["Phoebe"]] == Snapshot.query!(db, "SELECT name FROM friends WHERE id = ?", [1])

      assert [["blob", "text"]] ==
               Snapshot.query!(db, "SELECT typeof(?), typeof(?)", [{:blob, "a"}, "a"])

      assert [] == open_files(db)
    end

    test "raises on a missing file, without creating it", %{db: db} do
      path = db <> ".missing"

      assert_raise RuntimeError, ~r/does not exist/, fn -> Snapshot.query!(path, "SELECT 1", []) end

      refute File.exists?(path)
    end

    test "raises when the query fails", %{db: db} do
      assert_raise RuntimeError, ~r/no such table/, fn ->
        Snapshot.query!(db, "SELECT * FROM missing_table", [])
      end

      assert [] == open_files(db)
    end
  end

  defp write_until_stopped(shard_id, id, test_pid) do
    receive do
      :stop -> :ok
    after
      0 ->
        DB.begin(@context, shard_id, :write)
        DB.insert!(Post.new(%{id: id, title: "Post #{id}", body: "Body"}))
        DB.insert!(OrderItems.new(%{order_id: id, product_id: id, quantity: 1, price: 1}))
        DB.commit()

        if id == 10,
          do: send(test_pid, :writing)

        write_until_stopped(shard_id, id + 1, test_pid)
    end
  end

  defp take_snapshots(db, dest, counts) do
    if length(counts) >= 20 and length(Enum.uniq(counts)) > 1 do
      counts
    else
      Snapshot.write!(db, dest)
      sql = "SELECT (SELECT count(*) FROM posts), (SELECT count(*) FROM order_items)"
      [[posts, order_items]] = Snapshot.query!(dest, sql, [])
      assert posts == order_items
      take_snapshots(db, dest, [posts | counts])
    end
  end

  defp commit_post(shard_id, id) do
    DB.begin(@context, shard_id, :write)
    DB.insert!(Post.new(%{id: id, title: "Post #{id}", body: "Body"}))
    DB.commit()
  end

  defp files_starting_with(path) do
    path
    |> Path.dirname()
    |> File.ls!()
    |> Enum.filter(&String.starts_with?(&1, Path.basename(path)))
  end
end
