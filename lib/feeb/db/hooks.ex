defmodule Feeb.DB.Hooks do
  @moduledoc """
  Hooks let an application or library run its own code when something happens to a shard, a
  connection or a transaction.

  ## Registering a hook

      Feeb.DB.Hooks.register(:after_commit, :my_app_wake, &MyApp.Outbox.on_commit/1)

  - Several hooks per type, each under an id. They run in registration order. Registering an id
    again replaces the hook.
  - A hook is only applied after it is registered.
  - Hooks run in the calling process, except `:on_shard_open` and `:on_connection_open`.
  - A hook that opens a transaction must commit or roll it back itself, including when it raises:
    FeebDB doesn't clean it up. Left open, it stays the current context, and the next commit or
    rollback acts on it instead.

  Use `list/0` to see the registered hooks and `unregister/2` to remove one.

  ## `:before_commit`

  Runs for every write transaction committed with `DB.commit/0`, except those passing the
  `hooks: false` flag. It runs inside the transaction, after the caller's last statement and before
  COMMIT.

  - It may run queries on the shard; the transaction is still the current context.
  - Nothing it writes is captured: capture is turned off before the hooks run.
  - It may call `Feeb.DB.assign/2`, for example to hand the id of a row it wrote to an
    `:after_commit` hook.
  - Every before_commit hook gets the same payload. Assigns set by an earlier hook are visible
    through `Feeb.DB.assigns/0`, not in the payload's `assigns`.
  - It must not commit or roll back the transaction, nor modify to a different context.
  - If it raises, throws or exits, the error propagates from `Feeb.DB.commit/0` and the transaction
    stays open, as after a failed query. It is up to the caller to roll it back.
  - Currently only supported for write transactions.

  Payload:

      %{
        context: atom,
        shard_id: integer,
        capture?: boolean,
        changes: [map],
        assigns: map
      }

  ## `:before_release`

  Runs right after a successful COMMIT, while the caller still holds the shard's write connection,
  so no other write can commit on that shard until it returns. That makes it the place for side
  effects that must follow commit order, like appending each commit to a log. It runs for the same
  writes as `:before_commit` and gets the same payload as `:after_commit`. Assigns it sets don't
  reach the `:after_commit` hooks.

  - The data is already committed. Queries run on the held connection outside any transaction, so
    SQLite runs each one in a transaction of its own, and a write made here commits right away,
    isn't captured and runs no hooks.
  - It must not commit, roll back or begin another write on the same shard. That write would wait
    for the connection this process is holding.
  - The lease timeout still applies. It counts from when `Feeb.DB.begin/4` got the connection, and
    is 1 s unless the begin was given a `:timeout`. If the caller dies while the hook runs, the
    shard's `Repo.Manager` takes the connection back, the write stays committed and the
    `:after_commit` hooks don't run. A caller that traps exits keeps running past its lease, so
    another write can commit before its hook returns.
  - It doesn't run when COMMIT fails or the transaction is rolled back.
  - If it raises, throws or exits, the remaining `:before_release` hooks are skipped, and
    `Feeb.DB.commit/0` raises `Feeb.DB.AfterCommitError` once it has released the connection,
    removed the write's context and run the `:after_commit` hooks.

  ## `:after_commit`

  Runs after COMMIT, after the `:before_release` hooks and after the connection is released
  (so it doesn't hold the shard's write lock). Writes made in this hook are, naturally, a new
  transaction, and might trigger other hooks.

  - If COMMIT itself fails, `Feeb.DB.commit/0` rolls back and returns the error, and the
    `:after_commit` hooks don't run.
  - Currently only supported for write transactions. This might change in the future, just waiting
    for an use-case to show up.

  ## `:on_shard_open`

  Runs before a shard's first connection, and again before the first connection after each
  `Feeb.DB.evict/3`. Use it to put the shard's file in place, for example by restoring it from a
  backup. It may leave the file missing or behind on migrations, because FeebDB migrates whatever
  is there once the hooks return. `Feeb.Shards.migrate/0` runs it too before migrating a shard that
  isn't loaded, but it only finds shards whose files are already on disk.

  - The hook must handle a file that is already in place and up to date, which happens after the
    shard's `Repo.Manager` restarts or after an eviction whose `fun` failed. It also runs for each
    context's setup shard (-1) while FeebDB boots.
  - The manager runs it in a new process and waits for it, so the shard's other callers wait too,
    for as long as it takes. Their queue timeout only starts once the manager serves them, and no
    lease timeout applies. It must not open transactions on the same shard.
  - What it returns is ignored. If it raises, throws or exits, or its process dies, the hooks after
    it don't run and the `Feeb.DB.begin/4` that triggered it fails the same way. The shard stays
    unloaded, so the next begin, even one that was already waiting, runs the hooks again.
  - If the hooks succeed but the migration after them fails, the next begin only retries the
    migration.

  Payload: `%{context: atom, shard_id: integer, path: String.t()}`, where `path` is the shard's
  database file.

  ## `:on_connection_open`

  Runs each time a Repo opens a connection to a shard, after FeebDB's own pragmas and before the
  connection runs any query. Use it to tune SQLite for some contexts, like giving a context with
  many small shards a lower `wal_autocheckpoint` and a `journal_size_limit`. It runs for read-only
  connections too, after `PRAGMA query_only=1`. Connections FeebDB opens outside a Repo, like the
  one it migrates a shard on, don't run it.

  The hook gets the raw connection, so nothing FeebDB enforces on queries applies to what it runs.

  - It runs in the Repo's process, which owns the connection.
  - It should only change connection settings. `Feeb.DB.SQLite.exec/2` suits that, since it leaves
    no statement behind. A write it makes isn't captured and runs no hooks, and on a read-only
    connection it fails.
  - It must release every statement it prepares. A statement left to the garbage collector keeps the
    shard's files open after the Repo closes, until it's collected.
  - It must not leave a transaction open, or the Repo's first `BEGIN` fails.
  - If it raises, throws or exits, the hooks after it don't run and the Repo crashes, which takes
    down the shard's `Repo.Manager` and its other connections. The `Feeb.DB.begin/4` that got that
    Repo exits.

  Payload:

      %{
        context: atom,
        shard_id: integer,
        mode: :readwrite | :readonly,
        conn: Feeb.DB.SQLite.conn()
      }
  """

  require Logger

  @types [:before_commit, :before_release, :after_commit, :on_shard_open, :on_connection_open]

  @type type ::
          :before_commit
          | :before_release
          | :after_commit
          | :on_shard_open
          | :on_connection_open

  @doc """
  Registers `callback` as the `type` hook under `id`.

  If `id` is new, the hook will be registered after previously registered ones under the same
  `type`. Otherwise, it will replace the position of the previously registered `id`.
  """
  @spec register(type(), term(), (map() -> term())) :: :ok
  def register(type, id, callback) when type in @types and is_function(callback, 1),
    do: update_hooks(type, &List.keystore(&1, id, 0, {id, callback}))

  @doc """
  Removes the `type` hook registered under `id`. No-ops if there is no such hook.
  """
  @spec unregister(type(), term()) :: :ok
  def unregister(type, id) when type in @types,
    do: update_hooks(type, &List.keydelete(&1, id, 0))

  # Serialize changes on this node, so concurrent calls don't drop each other's hooks
  defp update_hooks(type, change) do
    :global.trans(
      {{__MODULE__, type}, self()},
      fn -> :persistent_term.put({__MODULE__, type}, change.(get_hooks(type))) end,
      [node()]
    )
  end

  @doc """
  Lists every registered hook as `{type, id, callback}`, grouped by type, in the order they run.
  """
  @spec list() :: [{type(), term(), (map() -> term())}]
  def list do
    Enum.flat_map(@types, fn type ->
      type
      |> get_hooks()
      |> Enum.map(fn {id, callback} -> {type, id, callback} end)
    end)
  end

  @doc false
  def run(type, payload)
      when type in [:before_commit, :before_release, :on_shard_open, :on_connection_open],
      do: run_raising(type, payload)

  def run(type, payload), do: run_rescuing(type, payload)

  defp run_raising(type, payload),
    do: Enum.each(get_hooks(type), fn {_id, callback} -> callback.(payload) end)

  defp run_rescuing(type, payload) do
    Enum.each(get_hooks(type), fn {id, callback} ->
      try do
        callback.(payload)
      catch
        kind, reason ->
          error = Exception.format(kind, reason, __STACKTRACE__)
          Logger.error("FeebDB #{type} hook #{inspect(id)} failed: #{error}")
      end
    end)
  end

  defp get_hooks(type), do: :persistent_term.get({__MODULE__, type}, [])
end
