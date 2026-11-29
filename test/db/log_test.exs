defmodule Feeb.DB.LogTest do
  # Changes the global Logger level, so it can't run async
  use Test.Feeb.DBCase, async: false
  alias Sample.Post

  @context :test

  setup do
    level = Logger.level()
    Logger.configure(level: :debug)
    on_exit(fn -> Logger.configure(level: level) end)
  end

  describe "log option" do
    test "skips logging for the whole transaction", %{shard_id: shard_id} do
      log =
        capture_log(fn ->
          DB.begin(@context, shard_id, :read, log: false)
          DB.all(Post)
          DB.commit()

          # The next transaction on this shard should be logged as usual
          DB.begin(@context, shard_id, :read)
          DB.all(Post)
          DB.commit()
        end)

      assert count(log, "[test@#{shard_id}] BEGIN") == 1
      assert count(log, "[test@#{shard_id}] COMMIT") == 1
      assert count(log, "SELECT") == 1
    end

    test "skips logging for a single query", %{shard_id: shard_id} do
      log =
        capture_log(fn ->
          DB.begin(@context, shard_id, :read)
          DB.all(Post, [], log: false)
          DB.all(Post)
          DB.commit()
        end)

      assert count(log, "[test@#{shard_id}] BEGIN") == 1
      assert count(log, "SELECT") == 1
    end
  end

  defp count(log, text), do: length(String.split(log, text)) - 1
end
