defmodule Sample.BinaryPK do
  use Feeb.DB.Schema
  alias Feeb.DB.Schema

  @context :test
  @table :binary_pks

  @schema [
    {:id, :binary},
    {:name, :string}
  ]

  def new(params) do
    params
    |> Schema.cast(:all)
    |> Schema.create()
  end
end
