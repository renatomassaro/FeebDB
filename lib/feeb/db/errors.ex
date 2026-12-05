defmodule Feeb.DB.NoWriteTransactionError do
  defexception message: "needs an open write transaction"
end

defmodule Feeb.DB.CaptureError do
  defexception [:message]
end

defmodule Feeb.DB.MigrationError do
  defexception [:message]
end

defmodule Feeb.DB.AfterCommitError do
  @moduledoc """
  Raised by `Feeb.DB.commit/0` when the transaction committed but something after COMMIT failed,
  either a `:before_release` hook or the release of the shard's connection, for example because
  its `Repo.Manager` died. The data is committed and the transaction's context is gone, so don't
  roll back in response. A rollback would act on whatever transaction was open before this one.

  `kind`, `reason` and `stacktrace` hold the original failure, as a `catch kind, reason` clause
  sees it, and the error is raised with that same stacktrace.
  """

  defexception [:kind, :reason, :stacktrace]

  @impl true
  def message(%{kind: kind, reason: reason}) do
    "the transaction committed, but something after COMMIT failed. " <>
      Exception.format_banner(kind, reason)
  end
end
