defmodule Triton.ConnectionErrorIntegration.Tests do
  use ExUnit.Case, async: false
  @moduletag :integration

  import Triton.Query

  defmodule Keyspace do
    use Triton.Keyspace

    keyspace :triton_tests, conn: IsolatedConn do
      with_options [
        replication: "{'class' : 'SimpleStrategy', 'replication_factor': 3}"
      ]
    end
  end

  defmodule Rows do
    use Triton.Table

    table :test_table, [keyspace: Keyspace] do
      field :id1, :text
      field :id2, :bigint
      partition_key [:id1]
      cluster_columns [:id2]
    end
  end

  # One pool of one connection with one request slot makes saturation exact rather than racy.
  defp start_cluster!(opts \\ []) do
    {:ok, _} =
      Xandra.Cluster.start_link(
        name: IsolatedConn,
        nodes: Keyword.get(opts, :nodes, ["127.0.0.1"]),
        keyspace: "triton_tests",
        pool_size: 1,
        target_pools: 1,
        max_concurrent_requests_per_connection: 1,
        sync_connect: Keyword.get(opts, :sync_connect, 5_000)
      )

    # The cluster outlives the test process that linked it, so kill it or the name stays
    # registered and its saturated connections linger for the rest of the run.
    on_exit(fn ->
      case Process.whereis(IsolatedConn) do
        nil ->
          :ok

        pid ->
          ref = Process.monitor(pid)
          Process.exit(pid, :shutdown)

          receive do
            {:DOWN, ^ref, :process, ^pid, _reason} -> :ok
          after
            5_000 -> :ok
          end
      end
    end)

    if Keyword.get(opts, :await?, true), do: await_connection()
  end

  # The pool can still be connecting when start_link returns, so poll until its connection is up.
  defp await_connection(attempts_left \\ 50) do
    case Xandra.Cluster.run(IsolatedConn, fn conn -> conn end) do
      conn when is_pid(conn) ->
        conn

      _not_connected when attempts_left > 0 ->
        Process.sleep(100)
        await_connection(attempts_left - 1)

      not_connected ->
        flunk("the cluster never opened a connection: #{inspect(not_connected)}")
    end
  end

  defp saturate!(conn) do
    req_alias = Process.monitor(conn, alias: :reply_demonitor)
    {:ok, _state} = :gen_statem.call(conn, {:checkout_state_for_next_request, req_alias})
  end

  # Xandra.ConnectionError has no :message field, so these used to raise KeyError
  # instead of returning the error.
  test "a refused checkout returns a readable error instead of raising" do
    conn = start_cluster!()
    saturate!(conn)

    assert {:error, select_message} = Rows |> select(:all) |> where(id1: "nope") |> Rows.all()
    assert select_message == "check out connection: :too_many_concurrent_requests"

    assert {:error, save_message} = Rows |> insert(id1: "nope", id2: 1) |> Rows.save()
    assert save_message == "check out connection: :too_many_concurrent_requests"

    assert {:error, del_message} = Rows |> delete(:all) |> where(id1: "nope", id2: 1) |> Rows.del()
    assert del_message == "check out connection: :too_many_concurrent_requests"

    assert {:error, count_message} = Rows |> select(:all) |> where(id1: "nope") |> Rows.count()
    assert count_message == "check out connection: :too_many_concurrent_requests"

    prepared_stream = Rows |> prepared(id1: "nope") |> select(:all) |> where(id1: :id1) |> Rows.stream()
    assert {:error, stream_message} = prepared_stream
    assert stream_message == "check out connection: :too_many_concurrent_requests"

    # A failed prepare inside a batch used to raise MatchError.
    batch = [Rows |> prepared(id1: "nope", id2: 1) |> insert(id1: :id1, id2: :id2)]
    assert {:error, batch_message} = Rows.batch_execute(batch)
    assert batch_message == "check out connection: :too_many_concurrent_requests"
  end

  # An unprepared stream used to return {:ok, error_tuple}, which raised once enumerated.
  test "a cluster with no connected nodes returns an error from stream" do
    start_cluster!(nodes: ["127.0.0.1:1"], sync_connect: false, await?: false)

    assert {:error, message} = Rows |> select(:all) |> where(id1: "nope") |> Rows.stream()
    assert message =~ ":not_connected"
  end
end
