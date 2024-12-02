defmodule Scraper do
  @moduledoc """
  Documentation for `Scraper`.
  """

  def work() do
    1..5
    |> Enum.random()
    |> :timer.seconds()
    |> Process.sleep()
  end

  def online?(_url) do
    # pretend we are checking if the service is online or not
    work()
    # randomly select a result
    Enum.random([false, true, true])
  end
end
