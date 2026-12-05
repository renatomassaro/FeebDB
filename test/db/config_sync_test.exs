defmodule Feeb.DB.ConfigSyncTest do
  use ExUnit.Case, async: false
  alias Feeb.DB.Config
  alias Test.Feeb.DB, as: TestDB

  describe "contexts/0" do
    test "keeps the formatted contexts until the config changes" do
      TestDB.add_context(:cached, %{shard_type: :dedicated})
      contexts = Config.contexts()

      assert {Application.get_env(:feebdb, :contexts), contexts} ==
               :persistent_term.get({Config, :contexts})

      TestDB.add_context(:cached, %{shard_type: :global})
      assert %{shard_type: :global} = Config.context(:cached)
    end
  end
end
