defmodule Feeb.DB.SQLiteTest do
  use Test.Feeb.DBCase, async: true
  alias Feeb.DB.{Capture, Snapshot, SQLite}

  setup %{db: path} do
    conn = Test.Feeb.DB.Setup.test_conn(path)
    {:ok, %{c: conn}}
  end

  describe "prepare/2" do
    test "prepares an statement", %{c: c} do
      assert {:ok, _} = SQLite.prepare(c, "SELECT * FROM friends WHERE id = ?")
      assert {:ok, _} = SQLite.prepare(c, "BEGIN")
      assert {:ok, _} = SQLite.prepare(c, "PRAGMA journal_mode")
      assert {:error, _} = SQLite.prepare(c, "invalidquery")
    end
  end

  describe "bind/3" do
    test "binds variables to a prepared statement", %{c: c} do
      {:ok, stmt} = SQLite.prepare(c, "SELECT * FROM friends WHERE id = ?")
      assert :ok = SQLite.bind(stmt, [1])
      {:ok, stmt} = SQLite.prepare(c, "BEGIN")
      assert :ok = SQLite.bind(stmt, [])
    end

    @tag :capture_log
    test "fails when the number of arguments is wrong", %{c: c} do
      {:ok, stmt} = SQLite.prepare(c, "SELECT * FROM friends WHERE id = ?")
      assert {:error, :arguments_wrong_length} = SQLite.bind(stmt, [1, 2, 3])
      assert {:error, :arguments_wrong_length} = SQLite.bind(stmt, [])
    end
  end

  describe "one/2" do
    test "returns an entry if found", %{c: c} do
      {:ok, stmt} = SQLite.prepare(c, "SELECT * FROM friends WHERE id = ?")
      :ok = SQLite.bind(stmt, [1])
      assert {:ok, [1, "Phoebe", nil]} == SQLite.one(c, stmt)
    end

    test "returns nil if not found", %{c: c} do
      {:ok, stmt} = SQLite.prepare(c, "SELECT * FROM friends WHERE id = ?")
      :ok = SQLite.bind(stmt, [999])
      assert {:ok, nil} == SQLite.one(c, stmt)
    end

    test "raises if multiple entries are found", %{c: c} do
      {:ok, stmt} = SQLite.prepare(c, "SELECT * FROM friends WHERE id <= 2")

      assert_raise RuntimeError, fn ->
        SQLite.one(c, stmt)
      end
    end
  end

  describe "all/2" do
    test "always works", %{c: c} do
      # With zero results
      {:ok, stmt} = SQLite.prepare(c, "SELECT * FROM friends WHERE id = 0")
      assert {:ok, []} == SQLite.all(c, stmt)

      # With one result
      {:ok, stmt} = SQLite.prepare(c, "SELECT * FROM friends WHERE id = 1")
      assert {:ok, [_]} = SQLite.all(c, stmt)

      # With multiple results
      {:ok, stmt} = SQLite.prepare(c, "SELECT * FROM friends LIMIT 3")
      assert {:ok, [_, _, _]} = SQLite.all(c, stmt)
    end
  end

  describe "raw/2" do
    test "works as expected", %{c: c} do
      assert {:ok, [[1]]} = SQLite.raw(c, "SELECT id FROM friends WHERE id = 1")
      assert {:ok, [[0]]} = SQLite.raw(c, "PRAGMA synchronous")
      assert {:error, _} = SQLite.raw(c, "invalidquery")
    end
  end

  describe "raw!/2" do
    test "works as expected", %{c: c} do
      assert [[1], [2]] = SQLite.raw!(c, "SELECT id FROM friends WHERE id <= 2")
      assert [["memory"]] = SQLite.raw!(c, "PRAGMA journal_mode")

      # Raises if something goes wrong
      assert_raise MatchError, fn ->
        SQLite.raw!(c, "invalidquery")
      end
    end
  end

  describe "perform/2" do
    test "works as expected", %{c: c} do
      # This makes no sense, but `perform` is meant for queries with no results
      {:ok, stmt} = SQLite.prepare(c, "SELECT * FROM friends LIMIT 3")
      assert :ok = SQLite.perform(c, stmt)

      # No results here
      {:ok, stmt} = SQLite.prepare(c, "UPDATE friends SET name = ? WHERE id = ?")

      SQLite.bind(stmt, ["Jessie", 1])
      assert :ok = SQLite.perform(c, stmt)

      # But the update did go through
      {:ok, stmt} = SQLite.prepare(c, "SELECT name FROM friends WHERE id = 1")
      assert {:ok, ["Jessie"]} == SQLite.one(c, stmt)
    end
  end

  describe "with_file!/3" do
    test "returns what fun returns, with the connection fully closed", %{db: db} do
      path = db <> ".other"

      result =
        SQLite.with_file!(path, :readwrite, fn conn ->
          :ok = SQLite.exec(conn, "PRAGMA journal_mode=wal")
          :ok = SQLite.exec(conn, "CREATE TABLE numbers (n INTEGER)")
          :ok = SQLite.exec(conn, "INSERT INTO numbers (n) VALUES (1)")
          assert File.exists?(path <> "-wal")
          SQLite.raw!(conn, "SELECT n FROM numbers")
        end)

      assert [[1]] == result
      assert [] == open_files(path)
      refute File.exists?(path <> "-wal")
      assert [[1]] == SQLite.with_file!(path, :readonly, &SQLite.raw!(&1, "SELECT n FROM numbers"))
    end

    test "raises, throws and exits in the caller like fun did", %{db: db} do
      path = db <> ".other"

      {error, stacktrace} =
        try do
          SQLite.with_file!(path, :readwrite, fn _ -> raise "boom" end)
        rescue
          error -> {error, __STACKTRACE__}
        end

      assert %RuntimeError{message: "boom"} == error
      assert [{__MODULE__, _, _, _} | _] = stacktrace
      assert :boom == catch_throw(SQLite.with_file!(path, :readwrite, fn _ -> throw(:boom) end))
      assert :boom == catch_exit(SQLite.with_file!(path, :readwrite, fn _ -> exit(:boom) end))
      assert [] == open_files(path)
    end

    test "raises on a missing file opened read-only, without creating it", %{db: db} do
      path = db <> ".missing"

      assert_raise RuntimeError, ~r/does not exist/, fn ->
        SQLite.with_file!(path, :readonly, fn _ -> :ok end)
      end

      refute File.exists?(path)
    end
  end

  describe "deserialize/2" do
    test "loads a file's bytes into a database that lives in memory", %{db: db} do
      copy = db <> ".copy"
      Snapshot.write!(db, copy)
      {:ok, conn} = SQLite.open(":memory:")

      row = %{
        "id" => 1,
        "title" => "Post 1",
        "body" => "Body",
        "is_draft" => 0,
        "inserted_at" => nil,
        "updated_at" => nil
      }

      try do
        assert :ok == SQLite.deserialize(conn, File.read!(copy))
        assert [[6]] == SQLite.raw!(conn, "SELECT count(*) FROM friends")

        Capture.apply_to!(conn, [
          %{"t" => "posts", "op" => "insert", "pk" => %{"id" => 1}, "row" => row}
        ])

        assert [[1]] == SQLite.raw!(conn, "SELECT id FROM posts")
      after
        SQLite.close(conn)
      end

      assert [] == Snapshot.query!(copy, "SELECT id FROM posts", [])
    end
  end

  describe "exec/2" do
    test "works as expected", %{c: c} do
      # NOTE: `exec/2` is the same as `perform/2` but with raw queries instead
      assert :ok == SQLite.exec(c, "SELECT * FROM friends LIMIT 3")

      # No results here
      assert :ok == SQLite.exec(c, "UPDATE friends SET name = 'X' WHERE id = 1")

      # But the update did go through
      {:ok, stmt} = SQLite.prepare(c, "SELECT name FROM friends WHERE id = 1")
      assert {:ok, ["X"]} == SQLite.one(c, stmt)
    end
  end
end
