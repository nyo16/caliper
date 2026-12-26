defmodule Caliper.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      {Task.Supervisor, name: Caliper.TaskSupervisor}
    ]

    Supervisor.start_link(children, strategy: :one_for_one, name: Caliper.Supervisor)
  end
end
