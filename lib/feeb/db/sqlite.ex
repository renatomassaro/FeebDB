defmodule Feeb.DB.SQLite do
  @moduledoc """
  - Useful link:
    - List of error codes and their meaning: https://www.sqlite.org/rescode.html
  """

  require Logger

  alias Exqlite.Sqlite3, as: Driver
  alias Feeb.DB.Isolated

  @type conn :: reference()
  @type stmt :: reference()

  @default_chunk_size 50

  def open(path, opts \\ []) when is_binary(path), do: traced_driver_operation(:open, [path, opts])

  def close(conn), do: traced_driver_operation(:close, [conn])

  @doc """
  Opens the SQLite file at `path` in a new process, calls `fun` there with the connection, closes
  the connection and returns what `fun` returned. Whatever `fun` raises, throws or exits with is
  raised again in the caller with its original stacktrace, and exit signals sent to the new process
  never reach the caller.

  `mode` is `:readwrite`, which creates the file if it's missing, or `:readonly`, which raises
  instead.

  `fun` must release every statement it prepares, or the file stays open after this returns, until
  the garbage collector finalizes them. `raw/2` and `run_and_release/3` release their own
  statements.
  """
  @spec with_file!(String.t(), :readwrite | :readonly, (conn() -> result)) :: result
        when result: term()
  def with_file!(path, mode, fun) when mode in [:readwrite, :readonly] do
    run = fn ->
      conn = open_file!(path, mode)

      try do
        fun.(conn)
      after
        close(conn)
      end
    end

    case Isolated.run(run) do
      {:ok, result} -> result
      {:error, {kind, reason, stacktrace}} -> :erlang.raise(kind, reason, stacktrace)
    end
  end

  defp open_file!(path, mode) do
    case open(path, mode: mode) do
      {:ok, conn} ->
        conn

      {:error, reason} ->
        raise "Unable to open #{path} (#{mode}): #{open_error(path, reason)}"
    end
  end

  defp open_error(path, reason) do
    cond do
      File.exists?(path) -> inspect(reason)
      File.dir?(Path.dirname(path)) -> "the file does not exist"
      :else -> "its directory does not exist"
    end
  end

  @doc """
  Replaces the main database of `conn` with an in-memory copy of `bytes`, the full contents of a
  SQLite file, which the connection can then read and write. Nothing is written back to a file.
  """
  def deserialize(conn, bytes), do: traced_driver_operation(:deserialize, [conn, "main", bytes])

  def exec(conn, sql), do: traced_driver_operation(:execute, [conn, sql])

  def raw(conn, sql) do
    with {:ok, stmt} <- prepare(conn, sql) do
      try do
        all(conn, stmt)
      after
        release(conn, stmt)
      end
    end
  end

  @doc """
  Finalizes a prepared statement. SQLite doesn't fully close a connection until every statement
  prepared on it is finalized.
  """
  def release(conn, stmt), do: traced_driver_operation(:release, [conn, stmt])

  def raw!(conn, sql) do
    {:ok, r} = raw(conn, sql)
    r
  end

  def raw2(sql, conn), do: raw(conn, sql)
  def raw2!(sql, conn), do: raw!(conn, sql)

  # TODO: What is the error type? Add typespecs and review Repo code
  def prepare(conn, sql) do
    traced_driver_operation(:prepare, [conn, sql])
  end

  @doc """
  Binds `bindings` to `stmt`, runs it and returns `{:ok, rows}` or `{:error, reason}`. The
  statement is always released afterwards, even when something fails, so it can't keep the
  connection open after the connection is closed.
  """
  def run_and_release(conn, stmt, bindings) do
    with :ok <- bind(stmt, bindings) do
      all(conn, stmt)
    end
  after
    release(conn, stmt)
  end

  def bind(_, _, []),
    do: :ok

  def bind(stmt, bindings) when is_list(bindings) do
    try do
      traced_driver_operation(:bind, [stmt, bindings])
    rescue
      e in ArgumentError ->
        Logger.error(e)
        {:error, :arguments_wrong_length}
    end
  end

  @doc """
  Convenience wrapper for functions that do not expect a return value
  """
  def perform(conn, stmt) do
    case step_all(conn, stmt) do
      {:ok, _} -> :ok
      {:error, _} = error -> error
    end
  end

  def all(conn, stmt) do
    step_all(conn, stmt)
  end

  def one(conn, stmt) do
    case step_chunk(conn, stmt, 2) do
      {:ok, :not_done, _} -> raise "MultipleResultsError"
      {:ok, :done, [row]} -> {:ok, row}
      {:ok, :done, []} -> {:ok, nil}
      {:error, _} = error -> error
    end
  end

  defp step_all(conn, stmt, acc \\ []) do
    case step_chunk(conn, stmt, @default_chunk_size) do
      {:ok, :not_done, rows} -> step_all(conn, stmt, acc ++ rows)
      {:ok, :done, rows} -> {:ok, acc ++ rows}
      {:error, _} = error -> error
    end
  end

  defp step_chunk(conn, stmt, chunk_size) do
    case traced_driver_operation(:multi_step, [conn, stmt, chunk_size]) do
      {:rows, rows} -> {:ok, :not_done, rows}
      {:done, rows} -> {:ok, :done, rows}
      {:error, _} = error -> error
    end
  end

  defp traced_driver_operation(operation, args) do
    {duration, result} = :timer.tc(fn -> apply(Driver, operation, args) end)
    :telemetry.execute([:feebdb, :driver_op, operation], %{duration: duration}, %{})
    result
  end
end
