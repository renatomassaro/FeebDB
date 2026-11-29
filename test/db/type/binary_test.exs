defmodule Feeb.DB.Type.BinaryTest do
  use Test.Feeb.DBCase, async: true
  alias Feeb.DB, as: DB
  alias Sample.AllTypes

  @context :test

  describe "binary type" do
    test "stores and loads correctly", %{shard_id: shard_id} do
      params = AllTypes.creation_params(%{binary: <<0, 159, 255>>, binary_nullable: <<1, 2>>})

      all_types = AllTypes.new(params)
      assert all_types.binary == <<0, 159, 255>>

      DB.begin(@context, shard_id, :write)
      assert {:ok, db_all_types} = DB.insert(all_types)
      assert db_all_types.binary == <<0, 159, 255>>
      assert db_all_types.binary_nullable == <<1, 2>>

      assert [["blob", "blob"]] ==
               DB.raw!("select typeof(binary), typeof(binary_nullable) from all_types")
    end

    test "supports nullable", %{shard_id: shard_id} do
      all_types = AllTypes.new(AllTypes.creation_params(%{binary_nullable: nil}))
      assert all_types.binary_nullable == nil

      DB.begin(@context, shard_id, :write)
      assert {:ok, db_all_types} = DB.insert(all_types)
      assert db_all_types.binary_nullable == nil
    end

    test "crashes if null value is passed into non-nullable field" do
      assert_raise FunctionClauseError, fn ->
        AllTypes.new(AllTypes.creation_params(%{binary: nil}))
      end
    end
  end
end
