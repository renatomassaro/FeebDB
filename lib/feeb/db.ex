defmodule Feeb.DB do
  @moduledoc """
  NOTE: When calling Feeb.DB functions, we assume a previous setup step has been
  made. More specifically, we expect the process to hold a `:repo_pid` variable.
  """

  require Logger
  alias Feeb.DB.{AfterCommitError, Config, Hooks, LocalState, MigrationError, Query, Repo, Schema}

  ##################################################################################################
  # Transaction management
  ##################################################################################################

  @doc """
  Starts a transaction.

  It will fetch (or create) the Repo.Manager for the corresponding {context, shard_id}, and it will
  also fetch the Repo connection (upon availability; blocking until a connection is made available).
  Once returned, the caller process can perform requests against the shard.

  The first time the shard is opened, and the first time after each `evict/3`, its manager runs the
  `:on_shard_open` hooks and then migrates the shard before handing out the connection. If a hook
  raises, throws or exits, this fails the same way. If a migration fails, this raises
  `Feeb.DB.MigrationError`. Either way the next `begin/4` on the shard tries again.

  If `access_type` is `:env`, skip the set up process described above and rely on Context (Process
  state) instead.

  Writes in a context with capture enabled captures its changes, unless `capture: false` is passed.
  A write with `hooks: false` runs no commit hooks and disables capture.

  Pass `log: false` to skip the debug logs for this transaction (BEGIN, COMMIT and every query in
  between). It also works on individual queries. Errors are logged either way.
  """
  def begin(context, shard_id, access_type, opts \\ []) do
    transaction_type = opts[:type] || :exclusive

    # For now, only write transactions are hook-able. This is likely to change in the future.
    hooks? = access_type == :write and opts[:hooks] != false

    # `changes` from capture is only accessible to an application via hooks. If hooks are disabled,
    # it doesn't make sense to have capture enabled.
    capture? = hooks? and opts[:capture] != false and Config.context(context).capture?

    setup_env(context, shard_id, access_type, opts, capture?: capture?, hooks?: hooks?)

    # We can't BEGIN EXCLUSIVE in a read-only database
    txn_type = if(access_type == :read, do: :deferred, else: transaction_type)
    :ok = Repo.begin(get_pid!(), txn_type, opts)
  end

  @doc """
  Evicts the shard so its files can be moved or removed. It closes the shard's connections, calls
  `fun` with the shard's path and marks the shard as unloaded, so the next transaction on the shard
  runs the `:on_shard_open` hooks (see `Feeb.DB.Hooks`) and migrates it again.

  The shard's `Repo.Manager` runs `fun` in a new process and waits for it, so a transaction that
  begins on the shard meanwhile waits too, for as long as `fun` takes. `fun` must not open
  transactions on this shard. What it returns is ignored. Evicting a shard that is already unloaded
  still calls `fun`, so a cleanup that failed can be retried.

  Returns `:ok`, or an error tuple in these cases.

  - `{:error, :not_open}` when the shard has no live manager, because it was never opened or its
    manager died.
  - `{:error, :busy}` when a connection is in use or a caller is waiting for one. Nothing is closed
    and `fun` doesn't run.
  - `{:error, {kind, reason, stacktrace}}` when `fun` raises, throws or exits. If its process dies,
    `kind` is `:exit` and the stacktrace is empty. The shard is unloaded and its connections closed
    anyway.
  """
  @spec evict(atom(), integer(), (String.t() -> term())) ::
          :ok
          | {:error, :not_open | :busy | {:error | :exit | :throw, term(), Exception.stacktrace()}}
  def evict(context, shard_id, fun) do
    case Repo.Manager.Registry.fetch(context, shard_id) do
      {:ok, manager_pid} -> Repo.Manager.evict(manager_pid, fun)
      :error -> {:error, :not_open}
    end
  catch
    :exit, {:noproc, _} -> {:error, :not_open}
  end

  @doc """
  Specifies the context (database context and shard_id) that the process should use. Changing
  contexts will allow the caller process to interact with multiple databases at the same time.

  Raises an error if the given context has not been registered yet. A context is registered when
  `begin/4` is called.
  """
  def set_context(context, shard_id) do
    LocalState.set_current_context(context, shard_id)
  end

  @doc """
  Allow `callback` to switch context but resume previous context when `callback` finishes executing.
  """
  def with_context(callback) when is_function(callback) do
    current_ctx = LocalState.get_current_context()
    result = callback.()
    current_ctx && LocalState.set_current_context(current_ctx.context, current_ctx.shard_id)
    result
  end

  @doc """
  Commits a transaction.

  A write runs the `:before_commit` hooks inside the transaction first, the `:before_release`
  hooks right after COMMIT while it still holds the connection, and the `:after_commit` hooks once
  the connection is released. If a before_commit hook raises, throws or exits, the error
  propagates and the transaction stays open. It is up to the caller to roll it back.

  Something can also fail after a successful COMMIT. A before_release hook can raise, throw or
  exit, and releasing the connection can fail, for example when the shard's `Repo.Manager` died.
  FeebDB then still removes the transaction's context and runs the `:after_commit` hooks, and
  `commit/0` raises `Feeb.DB.AfterCommitError`. The data is committed by then, so don't roll back
  in response.

  It will also release the lock in the Repo connection, allowing other processes to grab it.

  `commit/0` will return an error tuple when:
  - There is no open transaction (`:not_in_transaction`).
  - Capture mode is enabled and some changes couldn't be captured (`:capture_failed`).

  Once it returns or raises `Feeb.DB.AfterCommitError`, the transaction is over and its context is
  removed. When it returns an error tuple, the transaction was rolled back.
  """
  def commit do
    state = LocalState.get_current_context!()

    # Run before_commit hooks
    hooks_payload = before_commit(state)

    # Commit
    case Repo.commit(state.repo_pid) do
      :ok ->
        before_release_result = before_release(hooks_payload)

        # Release the connection and remove current context
        release_result = delete_committed_env()

        # Run after_commit hooks
        after_commit(hooks_payload)
        reraise_after_commit_failure(before_release_result, release_result)

      {:error, _} = error ->
        # Release the connection on error too, which will trigger a rollback
        delete_env()
        error
    end
  end

  # Reads, and writes begun with `hooks: false`
  defp before_commit(%{hooks?: false}), do: nil

  defp before_commit(state) do
    payload = %{
      context: state.context,
      shard_id: state.shard_id,
      capture?: state.capture?,
      changes: state.changes |> Enum.reverse() |> List.flatten(),
      assigns: state.assigns
    }

    # Hook writes are not captured
    LocalState.disable_capture()

    Hooks.run(:before_commit, payload)

    # Carry along any new assigns added by the before_commit hook
    %{payload | assigns: LocalState.get_current_context!().assigns}
  end

  defp before_release(nil), do: :ok

  defp before_release(payload) do
    Hooks.run(:before_release, payload)
  catch
    kind, reason -> {kind, reason, __STACKTRACE__}
  end

  defp after_commit(nil), do: :ok
  defp after_commit(payload), do: Hooks.run(:after_commit, payload)

  defp reraise_after_commit_failure(before_release_result, release_result) do
    with :ok <- before_release_result,
         :ok <- release_result do
      :ok
    else
      {kind, reason, stacktrace} ->
        reraise AfterCommitError, [kind: kind, reason: reason, stacktrace: stacktrace], stacktrace
    end
  end

  @doc """
  Rolls back a transaction.

  It will also release the lock in the Repo connection, allowing other processes to grab it.
  """
  def rollback do
    :ok = Repo.rollback(get_pid!())
    delete_env()
    :ok
  end

  @doc """
  Stores `key: value` in the `assigns` accumulator of the current write transaction. It is relayed
  to commit hooks and dropped on commit or rollback.

  Raises `Feeb.DB.NoWriteTransactionError` if outside a write transaction.
  """
  def assign(key, value) do
    case LocalState.get_current_context() do
      %{access_type: :write} -> LocalState.put_assign(key, value)
      _ -> raise Feeb.DB.NoWriteTransactionError
    end
  end

  @doc """
  Returns the assigns for the current transaction.

  Raises `Feeb.DB.NoWriteTransactionError` if outside a write transaction.
  """
  def assigns do
    case LocalState.get_current_context() do
      %{access_type: :write, assigns: assigns} -> assigns
      _ -> raise Feeb.DB.NoWriteTransactionError
    end
  end

  ##################################################################################################
  # Queries
  ##################################################################################################

  def raw(sql, bindings \\ []) do
    Repo.raw(get_pid!(), sql, bindings)
  end

  def raw!(sql, bindings \\ []) do
    {:ok, r} = raw(sql, bindings)
    r
  end

  def one(partial_or_full_query_id, bindings \\ [], opts \\ [])

  def one({domain, :fetch}, bindings, opts) when is_list(bindings) do
    target_fields = opts[:select] || [:*]

    {get_context!(), domain, :__fetch}
    |> Query.get_templated_query_id(target_fields, %{})
    |> one(bindings, opts)
  end

  def one({domain, :fetch}, value, opts), do: one({domain, :fetch}, [value], opts)

  def one({domain, query_name}, bindings, opts) when is_list(bindings) do
    {get_context!(), domain, query_name}
    |> get_query_id_for_select_query(opts)
    |> one(bindings, opts)
  end

  def one({domain, query_name}, value, opts), do: one({domain, query_name}, [value], opts)

  def one({_, domain, query_name}, bindings, opts) when is_list(bindings) do
    case Repo.one(get_pid!(), {domain, query_name}, bindings, opts) do
      {:ok, r} -> r
      {:error, :multiple_results} -> raise "MultipleResultsError"
    end
  end

  def one!(query_id, bindings \\ [], opts \\ []) do
    r = one(query_id, bindings, opts)
    true = not is_nil(r)
    r
  end

  def all(partial_or_full_query_id, bindings \\ [], opts \\ [])

  def all(schema, _bindings, opts) when is_atom(schema) do
    target_fields = opts[:select] || [:*]

    {get_context!(), schema.__table__(), :__all}
    |> Query.get_templated_query_id(target_fields, %{})
    |> all([], opts)
  end

  def all({domain, query_name}, bindings, opts) when is_list(bindings) do
    {get_context!(), domain, query_name}
    |> get_query_id_for_select_query(opts)
    |> all(bindings, opts)
  end

  def all({domain, query_name}, value, opts), do: all({domain, query_name}, [value], opts)

  def all({_, domain, query_name}, bindings, opts) do
    case Repo.all(get_pid!(), {domain, query_name}, bindings, opts) do
      {:ok, rows} -> rows
      {:error, reason} -> raise reason
    end
  end

  def insert(%schema{} = struct, opts \\ []) do
    {get_context!(), schema.__table__(), :__insert}
    |> Query.get_templated_query_id([:*], %{schema: schema})
    |> insert_sql(struct, opts)
  end

  def insert!(struct) do
    {:ok, r} = insert(struct)
    r
  end

  defp insert_sql({_, domain, query_name} = full_query_id, %_{} = struct, opts) do
    # TODO: Make it more friendly
    true = :application == struct.__meta__.origin

    if struct.__meta__.valid? do
      bindings = get_bindings(full_query_id, struct)
      Repo.insert(get_pid!(), {domain, query_name}, bindings, opts)
    else
      {:error, "Cast error: #{inspect(struct.__meta__.errors)}"}
    end
  end

  def update(%schema{} = struct, opts \\ []) do
    {get_context!(), schema.__table__(), :__update}
    |> Query.get_templated_query_id(struct.__meta__.target, %{})
    |> update_sql(struct, Keyword.merge(opts, returning: true))
  end

  def update!(struct) do
    {:ok, r} = update(struct)
    r
  end

  defp update_sql({_, domain, query_name} = full_query_id, %_{} = struct, opts) do
    # TODO: Make it more friendly
    true = :db == struct.__meta__.origin

    bindings = get_bindings(full_query_id, struct)
    Repo.update(get_pid!(), {domain, query_name}, bindings, opts)
  end

  def update_all(partial_or_full_query_id, bindings, opts \\ [])

  def update_all({domain, query_name}, bindings, opts) do
    update_all({get_context!(), domain, query_name}, bindings, opts)
  end

  def update_all({_, domain, query_name}, bindings, opts) do
    Repo.update_all(get_pid!(), {domain, query_name}, bindings, opts)
  end

  def update_all!(query_id, params, opts \\ []) do
    {:ok, r} = update_all(query_id, params, opts)
    r
  end

  def delete(%schema{} = struct, opts \\ []) do
    {get_context!(), schema.__table__(), :__delete}
    |> Query.get_templated_query_id([], %{})
    |> delete_sql(struct, Keyword.merge([returning: true], opts))
  end

  def delete!(struct) do
    {:ok, r} = delete(struct)
    r
  end

  defp delete_sql({_, domain, query_name} = full_query_id, %_{} = struct, opts) do
    # TODO: Make it more friendly
    true = :db == struct.__meta__.origin

    bindings = get_bindings(full_query_id, struct)
    Repo.delete(get_pid!(), {domain, query_name}, bindings, opts)
  end

  def delete_all(partial_or_full_query_id, bindings, opts \\ [])

  def delete_all({domain, query_name}, bindings, opts) do
    delete_all({get_context!(), domain, query_name}, bindings, opts)
  end

  def delete_all({_, domain, query_name}, bindings, opts) do
    Repo.delete_all(get_pid!(), {domain, query_name}, bindings, opts)
  end

  def delete_all!(query_id, params, opts \\ []) do
    {:ok, r} = delete_all(query_id, params, opts)
    r
  end

  def reload(%schema{} = struct) do
    bindings =
      Enum.map(schema.__primary_keys__() || [], fn col_name ->
        Schema.dump(struct, col_name)
      end)

    one({schema.__table__(), :fetch}, bindings)
  end

  def reload(schemas) when is_list(schemas),
    do: Enum.map(schemas, &reload/1)

  def reload!(%schema{} = struct) do
    case reload(struct) do
      %^schema{} = result ->
        result

      nil ->
        # TODO: Only log the PK of the struct
        raise "Unable to reload; entry not found: #{inspect(struct)}"
    end
  end

  def reload!(schemas) when is_list(schemas),
    do: Enum.map(schemas, &reload!/1)

  ##################################################################################################
  # Private
  ##################################################################################################

  defp setup_env(context, shard_id, type, opts, flags) when type in [:write, :read] do
    # TODO: shard-aware telemetry
    {:ok, manager_pid} = Repo.Manager.Registry.fetch_or_create(context, shard_id)

    case Repo.Manager.fetch_connection(manager_pid, type, opts) do
      {:ok, repo_pid} ->
        LocalState.add_context(context, shard_id, {manager_pid, repo_pid, type}, flags)

      {:error, %MigrationError{} = error} ->
        raise error

      {:error, {kind, reason, stacktrace}} ->
        :erlang.raise(kind, reason, stacktrace)
    end
  end

  defp delete_env do
    state = LocalState.get_current_context!()
    :ok = Repo.Manager.release_connection(state.manager_pid, state.repo_pid)

    LocalState.remove_current_context()
  end

  defp delete_committed_env do
    delete_env()
    :ok
  catch
    kind, reason ->
      LocalState.remove_current_context()
      {kind, reason, __STACKTRACE__}
  end

  defp get_pid! do
    LocalState.get_current_context!().repo_pid
  end

  defp get_context! do
    LocalState.get_current_context!().context
  end

  defp get_query_id_for_select_query(original_query_id, []), do: original_query_id

  defp get_query_id_for_select_query(original_query_id, opts) do
    target_fields = opts[:select] || [:*]

    if target_fields == [:*] do
      original_query_id
    else
      Query.compile_adhoc_query(original_query_id, target_fields)
    end
  end

  defp get_bindings(query_id, struct) do
    {_, _, {_, params_bindings}, _} = Query.fetch!(query_id)

    # Ensure we are handling all and only the casted fields
    # validate_bindings!(query_id, struct, params_bindings)

    Enum.map(params_bindings, fn field_name ->
      Schema.dump(struct, field_name)
    end)
  end

  # defp validate_bindings!(query_id, struct, bindings) do
  #   schema = struct.__struct__.__schema__()

  #   on_failure = fn ->
  #     expected =
  #       if struct.__meta__.target == :all do
  #         Map.keys(schema)
  #       else
  #         struct.__meta__.target
  #       end

  #     diff1 = MapSet.difference(MapSet.new(expected), MapSet.new(bindings))
  #     diff2 = MapSet.difference(MapSet.new(bindings), MapSet.new(expected))

  #     "Invalid bindings for #{inspect query_id}. Expected: #{inspect expected} " <> \
  #       "but got: #{inspect bindings}.\nDiff: #{inspect diff1} #{inspect diff2}" <> \
  #       "\nMaybe you need to update the SQL query?"
  #     |> raise()
  #   end

  #   case struct.__meta__.target do
  #     :all ->
  #       if map_size(schema) != length(bindings),
  #         do: on_failure.()

  #     tgt_fields when is_list(tgt_fields) ->
  #       if Enum.sort(tgt_fields) != Enum.sort(bindings),
  #         do: on_failure.()
  #   end
  # end
end
