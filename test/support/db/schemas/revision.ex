defmodule Sample.Revision do
  use Feeb.DB.Schema
  alias Feeb.DB.Schema

  @context :test
  @table :revisions

  @primary_keys [:entry_id, :revision_id]

  @schema [
    {:entry_id, :integer},
    {:revision_id, :integer},
    {:body, :string}
  ]

  def new(params) do
    params
    |> Schema.cast(:all)
    |> Schema.create()
  end

  def update(%_{} = row, changes) do
    row
    |> Schema.update(changes)
  end
end
