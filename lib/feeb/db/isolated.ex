defmodule Feeb.DB.Isolated do
  @moduledoc false

  @doc """
  Runs `fun` in a new process and waits for its result, so exit signals sent to that process, like
  one from a linked process that crashed, never reach the caller.

  Returns `{:ok, result}`, or `{:error, {kind, reason, stacktrace}}` when `fun` raises, throws or
  exits. If the process dies before `fun` returns, `kind` is `:exit` and the stacktrace is empty.
  """
  @spec run((-> result)) ::
          {:ok, result} | {:error, {:error | :exit | :throw, term(), Exception.stacktrace()}}
        when result: term()
  def run(fun) do
    caller_pid = self()

    {pid, monitor_ref} =
      spawn_monitor(fn ->
        result =
          try do
            {:ok, fun.()}
          catch
            kind, reason -> {:error, {kind, reason, __STACKTRACE__}}
          end

        send(caller_pid, {self(), result})
      end)

    receive do
      {^pid, result} ->
        Process.demonitor(monitor_ref, [:flush])
        result

      {:DOWN, ^monitor_ref, :process, ^pid, reason} ->
        {:error, {:exit, reason, []}}
    end
  end
end
