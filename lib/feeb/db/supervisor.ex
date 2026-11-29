defmodule Feeb.DB.Supervisor do
  @moduledoc false
  use Supervisor

  alias Feeb.DB.{Migrator, Repo}

  def start_link(_) do
    Supervisor.start_link(__MODULE__, [], name: __MODULE__)
  end

  def init(_) do
    # Fill the migration cache before anyone can open a shard
    Migrator.setup()

    children = [
      Repo.Manager.Supervisor,
      Repo.Manager.Registry,
      {Task, fn -> Feeb.DB.Boot.run() end}
    ]

    Supervisor.init(children, strategy: :one_for_one)
  end
end
