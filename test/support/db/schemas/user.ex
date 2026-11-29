defmodule Sample.User do
  use Feeb.DB.Schema
  alias Feeb.DB.Schema

  @context :lobby
  @table :users

  @schema [
    {:id, :integer},
    {:external_id, :string},
    {:username, :string},
    {:email, :string},
    {:password, :string},
    {:inserted_at, :string}
  ]

  @derived_fields [:id]

  def new(params) do
    params
    |> Schema.cast(:all)
    |> Schema.create()
  end
end
