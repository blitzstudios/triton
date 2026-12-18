defmodule Triton.Paging.Tests do
  use ExUnit.Case, async: true

  alias Triton.Executor

  defp page(rows, paging_state) do
    {:ok,
     %Xandra.Page{
       columns: [
         {"triton_tests", "test_table", "id1", :text},
         {"triton_tests", "test_table", "id2", :bigint}
       ],
       content: rows,
       paging_state: paging_state
     }}
  end

  # Returns the scripted results in order and records the options each call received.
  defp scripted_fetch(results) do
    {:ok, agent} = Agent.start_link(fn -> {results, []} end)

    fetch = fn options ->
      Agent.get_and_update(agent, fn {[next | rest], calls} -> {next, {rest, calls ++ [options]}} end)
    end

    {fetch, fn -> Agent.get(agent, fn {_rest, calls} -> calls end) end}
  end

  test "pages are concatenated in order, threading the paging state and options" do
    {fetch, calls} =
      scripted_fetch([
        page([["a", 1]], "after-1"),
        page([["b", 2]], "after-2"),
        page([["c", 3]], nil)
      ])

    assert {:ok, [%{id1: "a", id2: 1}, %{id1: "b", id2: 2}, %{id1: "c", id2: 3}]} =
             Executor.fetch_pages([consistency: :one], fetch)

    assert [first, second, third] = calls.()
    refute Keyword.has_key?(first, :paging_state)
    assert second[:paging_state] == "after-1"
    assert third[:paging_state] == "after-2"
    assert Enum.all?(calls.(), &(&1[:consistency] == :one))
  end

  # The regression: an error on page 2+ raised MatchError, because the recursive page fetch
  # was consumed with {:ok, results} = ...
  test "an error on any page is returned instead of raising" do
    errors = [
      {:error, %Xandra.Error{reason: :read_timeout, message: "timed out"}},
      {:error, %Xandra.ConnectionError{action: "execute", reason: {:connection_crashed, :shutdown}}}
    ]

    for error <- errors do
      {fetch, calls} = scripted_fetch([error])
      assert ^error = Executor.fetch_pages([], fetch)
      assert length(calls.()) == 1

      {fetch, calls} = scripted_fetch([page([["a", 1]], "after-1"), error])
      assert ^error = Executor.fetch_pages([], fetch)
      assert length(calls.()) == 2
    end
  end
end
