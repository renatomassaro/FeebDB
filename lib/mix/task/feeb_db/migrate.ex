defmodule Mix.Tasks.FeebDb.Migrate do
  use Mix.Task
  require Logger
  alias Feeb.DB.{Boot, Migrator, Repo}

  @requirements ["app.config"]

  @impl Mix.Task
  def run(_args) do
    # This task skips `Feeb.DB.Supervisor`, so it fills the migration cache itself
    Migrator.setup()

    Repo.Manager.Supervisor.start_link([])
    Repo.Manager.Registry.start_link([])

    Boot.migrate_shards()
  end
end
