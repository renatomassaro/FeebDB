defmodule Feeb.DB.Snapshot do
  @moduledoc """
  Copies and reads SQLite files directly, without going through a shard's `Repo.Manager`.

  Each function that reads a file opens its own read-only connection and closes it before
  returning. A missing file raises instead of being created. Reading a file in WAL mode creates its
  `-wal` and `-shm` files if they're missing, and leaves them behind.
  """

  alias Feeb.DB.SQLite

  @doc """
  Writes a consistent copy of the SQLite file at `source_path` to `dest_path`, replacing whatever
  is there.

  The copy is made with `VACUUM INTO`, which reads the source in a single read transaction, so it
  holds exactly what was committed when it started, even while other connections keep writing. It
  is written to a temporary file next to `dest_path` and then renamed over it, so `dest_path` never
  holds a partial copy. The temporary file is removed when the copy fails, but a process killed
  mid-copy leaves it behind. The copy is a single file in rollback journal mode, without `-wal` or
  `-shm`.

  With `fsync: true`, the copy is flushed to disk before the rename and its directory after it, so
  the copy survives a power cut once this returns. By default nothing is flushed.
  """
  @spec write!(String.t(), String.t(), fsync: boolean()) :: :ok
  def write!(source_path, dest_path, opts \\ []) do
    replace!(dest_path, opts, fn tmp_path ->
      SQLite.with_file!(source_path, :readonly, &vacuum_into!(&1, source_path, tmp_path))
    end)
  end

  @doc """
  Writes `bytes` to `dest_path`, where `bytes` is the full contents of a SQLite file, such as a copy
  `write!/3` made. It replaces the file the same way `write!/3` does, through a temporary file and
  a rename, and takes the same `fsync` option. It opens no SQLite connection, so it only costs a
  file write.
  """
  @spec write_bytes!(binary(), String.t(), fsync: boolean()) :: :ok
  def write_bytes!(bytes, dest_path, opts \\ []),
    do: replace!(dest_path, opts, &File.write!(&1, bytes))

  defp replace!(dest_path, opts, write_tmp) do
    fsync? = opts |> Keyword.validate!(fsync: false) |> Keyword.fetch!(:fsync)
    tmp_path = "#{dest_path}.#{Utils.UUID.random()}.tmp"

    try do
      write_tmp.(tmp_path)

      if fsync?,
        do: fsync!(tmp_path, [])

      File.rename!(tmp_path, dest_path)

      if fsync?,
        do: fsync!(Path.dirname(dest_path), [:directory])

      :ok
    catch
      kind, reason ->
        File.rm(tmp_path)
        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end

  @doc """
  Runs one query on the SQLite file at `path` and returns its rows, each a list of the values the
  query selects, in order. `bindings` fill the query's `?` placeholders in order, and a
  `{:blob, binary}` binding is bound as a BLOB instead of TEXT. Raises if the query fails.
  """
  @spec query!(String.t(), String.t(), list()) :: [list()]
  def query!(path, sql, bindings) do
    SQLite.with_file!(path, :readonly, &run!(&1, path, sql, bindings))
  end

  defp vacuum_into!(conn, source_path, tmp_path) do
    :ok = SQLite.exec(conn, "PRAGMA synchronous=OFF")
    run!(conn, source_path, "VACUUM INTO ?", [tmp_path])
  end

  defp run!(conn, path, sql, bindings) do
    with {:ok, stmt} <- SQLite.prepare(conn, sql),
         {:ok, rows} <- SQLite.run_and_release(conn, stmt, bindings) do
      rows
    else
      {:error, reason} -> raise "Query #{inspect(sql)} failed on #{path}: #{inspect(reason)}"
    end
  end

  defp fsync!(path, modes) do
    {:ok, fd} = :file.open(path, [:read, :raw | modes])

    try do
      :ok = :file.sync(fd)
    after
      :file.close(fd)
    end
  end
end
