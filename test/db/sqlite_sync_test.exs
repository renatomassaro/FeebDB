defmodule Feeb.DB.SQLiteSyncTest do
  use Test.Feeb.DBCase, async: false
  alias Feeb.DB.{Migrator, Snapshot, SQLite}
  alias Sample.Post

  @context :test

  setup do
    handler_id = {__MODULE__, make_ref()}
    events = [[:feebdb, :driver_op, :prepare], [:feebdb, :driver_op, :release]]
    :ok = :telemetry.attach_many(handler_id, events, &__MODULE__.handle_driver_op/4, self())
    on_exit(fn -> :telemetry.detach(handler_id) end)
  end

  def handle_driver_op([:feebdb, :driver_op, op], _measurements, _metadata, test_pid),
    do: send(test_pid, {:driver_op, op})

  test "migrate_file!/2 releases every statement it prepares", %{db: db} do
    path = db <> ".migrated"

    assert_balanced(fn -> Migrator.migrate_file!(path, @context) end)
    assert_balanced(fn -> Migrator.migrate_file!(path, @context) end)
  end

  test "Snapshot releases every statement it prepares", %{db: db} do
    dest = db <> ".snapshot"

    assert_balanced(fn -> Snapshot.write!(db, dest) end)
    assert_balanced(fn -> Snapshot.write!(db, dest, fsync: true) end)
    assert_balanced(fn -> Snapshot.query!(dest, "SELECT * FROM friends WHERE id = ?", [1]) end)

    assert_balanced(fn ->
      assert_raise RuntimeError, ~r/malformed JSON/, fn ->
        Snapshot.query!(dest, "SELECT json('not json')", [])
      end
    end)
  end

  test "a Repo releases the statement of every query", %{shard_id: shard_id} do
    assert_balanced(fn ->
      DB.begin(@context, shard_id, :write)
      post = DB.insert!(Post.new(%{id: 1, title: "Post", body: "Body"}))
      post |> Post.change_title("Other") |> DB.update!()
      DB.all(Post)
      DB.raw!("SELECT count(*) FROM posts")
      DB.commit()
    end)
  end

  test "with_file!/3 runs raw/2 without leaving statements behind", %{db: db} do
    assert_balanced(fn -> SQLite.with_file!(db, :readonly, &SQLite.raw!(&1, "SELECT 1")) end)
  end

  defp assert_balanced(fun) do
    fun.()
    {prepares, releases} = driver_op_counts({0, 0})

    assert prepares > 0
    assert prepares == releases
  end

  defp driver_op_counts({prepares, releases}) do
    receive do
      {:driver_op, :prepare} -> driver_op_counts({prepares + 1, releases})
      {:driver_op, :release} -> driver_op_counts({prepares, releases + 1})
    after
      0 -> {prepares, releases}
    end
  end
end
