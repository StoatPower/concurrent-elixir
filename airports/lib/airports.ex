defmodule Airports do
  alias NimbleCSV.RFC4180, as: CSV

 def airports_csv() do
   Application.app_dir(:airports, "/priv/airports.csv")
 end

 def open_airports() do
  airports_csv()
  |> File.stream!()
  |> Flow.from_enumerable()
  |> Flow.map(fn row ->
    # move the parsing logic into Flow.map so it runs
    # concurrently with the rest of the code
    [row] = CSV.parse_string(row, skip_headers: false)
    %{
      id: Enum.at(row, 0),
      type: Enum.at(row, 2),
      name: Enum.at(row, 3),
      country: Enum.at(row, 8)
    }
  end)
  |> Flow.reject(&(&1.type == "closed"))
  |> Enum.to_list()
end


def open_airports_slow_or_infinite_flow() do
  window = Flow.Window.trigger_every(Flow.Window.global(), 1000)

  airports_csv()
  |> File.stream!()
  |> Stream.map(fn event ->
    # synthetically slow down the stream to simulate scenario
    # randomly delay some events by 1 ms, rest go thru normally
    Process.sleep(Enum.random([0, 0, 0, 1]))
    event
  end)
  |> Flow.from_enumerable()
  |> Flow.map(fn row ->
    [row] = CSV.parse_string(row, skip_headers: false)
    %{
      id: Enum.at(row, 0),
      type: Enum.at(row, 2),
      name: Enum.at(row, 3),
      country: Enum.at(row, 8)
    }
  end)
  |> Flow.reject(&(&1.type == "closed"))
  # limiting concurrency can be useful for example when debugging or you need all data in one place
  # |> Flow.partition(stages: 1, window: window)
  |> Flow.partition(window: window, key: {:key, :country})
  |> Flow.group_by(& &1.country)
  |> Flow.on_trigger(fn acc, _partition_info, {_type, _id, trigger} ->
    # Show progress in IEx, or use the data for something else
    events =
      acc
      |> Enum.map(fn {country, data} -> {country, Enum.count(data)} end)
      |> IO.inspect(label: inspect(self()))
    case trigger do
      # emit the final result as a list of tuples
      :done ->
        {events, acc}
      # do not emit anything since we haven't finished processing
      {:every, 1000} ->
        {[], acc}
    end
  end)
  |> Enum.to_list()
end

def open_airports_take_sort() do
  airports_csv()
  |> File.stream!()
  |> Flow.from_enumerable()
  |> Flow.map(fn row ->
    [row] = CSV.parse_string(row, skip_headers: false)
    %{
      id: Enum.at(row, 0),
      type: Enum.at(row, 2),
      name: Enum.at(row, 3),
      country: Enum.at(row, 8)
    }
  end)
  |> Flow.reject(&(&1.type == "closed"))
  |> Flow.partition(key: {:key, :country})
  |> Flow.group_by(& &1.country)
  |> flow_map(fn {country, data} -> {country, Enum.count(data)} end)
  |> Flow.take_sort(10, fn {_, a}, {_, b} -> a > b end)
  |> Enum.to_list()
  |> List.flatten()
end

def open_airports_group_by() do
  airports_csv()
  |> File.stream!()
  |> Flow.from_enumerable()
  |> Flow.map(fn row ->
    [row] = CSV.parse_string(row, skip_headers: false)
    %{
      id: Enum.at(row, 0),
      type: Enum.at(row, 2),
      name: Enum.at(row, 3),
      country: Enum.at(row, 8)
    }
  end)
  |> Flow.reject(&(&1.type == "closed"))
  |> Flow.partition(key: {:key, :country})
  |> Flow.group_by(& &1.country)
  |> flow_map(fn {country, data} -> {country, Enum.count(data)} end)
  # this is deprecated, use on_trigger
  #|> Flow.map(fn {country, data} -> {country, Enum.count(data)} end)
  |> Enum.to_list()
end

def flow_map(flow, map_fn) do
  flow
  |> Flow.on_trigger(fn batch ->
    result = Enum.map(batch, map_fn)
    {result, batch}
  end)
end

def open_airports_flow_good_reduce() do
  airports_csv()
  |> File.stream!()
  |> Flow.from_enumerable()
  |> Flow.map(fn row ->
    [row] = CSV.parse_string(row, skip_headers: false)
    %{
      id: Enum.at(row, 0),
      type: Enum.at(row, 2),
      name: Enum.at(row, 3),
      country: Enum.at(row, 8)
    }
  end)
  |> Flow.reject(&(&1.type == "closed"))
  # use Flow.partition to fix issues with routing and duplication
  |> Flow.partition(key: {:key, :country})
  |> Flow.reduce(fn -> %{} end, fn item, acc ->
    Map.update(acc, item.country, 1, &(&1 + 1))
  end)
  |> Enum.to_list()
end

def open_airports_flow_naive_reduce() do
  airports_csv()
  |> File.stream!()
  |> Flow.from_enumerable()
  |> Flow.map(fn row ->
    [row] = CSV.parse_string(row, skip_headers: false)
    %{
      id: Enum.at(row, 0),
      type: Enum.at(row, 2),
      name: Enum.at(row, 3),
      country: Enum.at(row, 8)
    }
  end)
  |> Flow.reject(&(&1.type == "closed"))
  # naively using standard Enum.reduce logic in Flow.reduce
  # will result in duplicates being inserted to the map!
  # use Enum.group_by(fn {country, _} -> country end) after
  # running this function to see the duplicates
  |> Flow.reduce(fn -> %{} end, fn item, acc ->
    Map.update(acc, item.country, 1, &(&1 + 1))
  end)
  |> Enum.to_list()
end

 def open_airports_flow_bottleneck() do
   airports_csv()
   |> File.stream!()
   # the bottleneck is here b/c the flow is based on
   # a single data source, the result of parse_stream, which
   # might have trouble keeping up
   |> CSV.parse_stream()
   |> Flow.from_enumerable()
   |> Flow.map(fn row ->
    %{
      id: :binary.copy(Enum.at(row, 0)),
      type: :binary.copy(Enum.at(row, 2)),
      name: :binary.copy(Enum.at(row, 3)),
      country: :binary.copy(Enum.at(row, 8))
    }
   end)
   |> Flow.reject(&(&1.type == "closed"))
   |> Enum.to_list()
 end

 def open_airports_stream() do
   airports_csv()
   |> File.stream!()
   |> CSV.parse_stream()
   |> Stream.map(fn row ->
    %{
      id: :binary.copy(Enum.at(row, 0)),
      type: :binary.copy(Enum.at(row, 2)),
      name: :binary.copy(Enum.at(row, 3)),
      country: :binary.copy(Enum.at(row, 8))
    }
   end)
   |> Stream.reject(&(&1.type == "closed"))
   |> Enum.to_list()
 end

 def open_airports_slow() do
   airports_csv()
   |> File.read!()
   |> CSV.parse_string()
   |> Enum.map(fn row ->
    %{
      id: Enum.at(row, 0),
      type: Enum.at(row, 2),
      name: Enum.at(row, 3),
      country: Enum.at(row, 8)
    }
   end)
   |> Enum.reject(&(&1.type == "closed"))
 end
end
