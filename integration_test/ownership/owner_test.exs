defmodule OwnerTest do
  use ExUnit.Case, async: true

  alias TestPool, as: P
  alias TestAgent, as: A
  alias DBConnection.Ownership

  import ExUnit.CaptureLog

  test "reports a closed holder during checkout when no deadline was set" do
    assert_closed_during_checkout(:infinity, ~r/closed it during checkout/)
  end

  test "reports an expired deadline when the holder was closed during checkout" do
    assert_closed_during_checkout(0, ~r/deadline reached/)
  end

  defp assert_closed_during_checkout(timeout, expected_message) do
    stack = [{:ok, :state}, {:idle, :state}, {:idle, :state}, :ok, {:ok, :state}]
    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, ownership_mode: :manual, queue_target: 5_000)
    :ok = Ownership.ownership_checkout(pool, [])
    {:owner, _, proxy} = Map.fetch!(:sys.get_state(pool).checkouts, self())
    monitor = Process.monitor(proxy)

    client =
      P.run(pool, fn _ ->
        task =
          Task.async(fn ->
            assert_raise DBConnection.ConnectionError, expected_message, fn ->
              P.run(pool, fn _ -> flunk("checkout unexpectedly succeeded") end, timeout: timeout)
            end
          end)

        TestHelpers.poll(fn ->
          assert %{checkout_queue_length: 1} = GenServer.call(proxy, :get_connection_metrics)
        end)

        # Let the proxy transfer the holder while the client cannot consume the message.
        :erlang.suspend_process(task.pid)
        task
      end)

    TestHelpers.poll(fn ->
      assert %{checkout_queue_length: 0, ready_conn_count: 0} =
               GenServer.call(proxy, :get_connection_metrics)
    end)

    :ok = Ownership.ownership_checkin(pool, [])
    assert_receive {:DOWN, ^monitor, :process, ^proxy, _}
    :erlang.resume_process(client.pid)
    Task.await(client)
  end

  test "reconnects when owner exits during a client checkout" do
    stack = [
      {:ok, :state},
      {:idle, :state},
      :ok,
      fn opts ->
        send(opts[:parent], :reconnected)
        {:ok, :state}
      end
    ]

    {:ok, agent} = A.start_link(stack)

    opts = [agent: agent, parent: self(), ownership_mode: :manual]
    {:ok, pool} = P.start_link(opts)

    parent = self()

    {:ok, owner} =
      Task.start(fn ->
        :ok = Ownership.ownership_checkout(pool, [])
        :ok = Ownership.ownership_allow(pool, self(), parent, [])
        send(parent, :allowed)
        Process.sleep(:infinity)
      end)

    assert_receive :allowed

    log =
      capture_log(fn ->
        assert P.run(pool, fn _ ->
                 Process.exit(owner, :shutdown)
                 assert_receive :reconnected
                 :ok
               end) == :ok
      end)

    assert log =~ ~r"owner #PID<\d+\.\d+\.\d+>(?<optional_pid_info>\s*\([^)]+\))?\s+exited"

    assert log =~
             ~r"Client #PID<\d+\.\d+\.\d+>(?<optional_pid_info>\s*\([^)]+\))?\s+is still using a connection from owner at location"

    assert log =~
             ~r"The connection itself was checked out by #PID<\d+\.\d+\.\d+>(?<optional_pid_info>\s*\([^)]+\))?"

    assert [
             {:connect, _},
             {:handle_status, _},
             {:disconnect, _},
             {:connect, _}
           ] = A.record(agent)
  end

  test "reconnects when ownership times out" do
    stack = [
      {:ok, :state},
      {:idle, :state},
      :ok,
      fn opts ->
        send(opts[:parent], :reconnected)
        {:ok, :state}
      end,
      {:idle, :state},
      {:idle, :state}
    ]

    {:ok, agent} = A.start_link(stack)

    parent = self()
    opts = [agent: agent, parent: parent]
    {:ok, pool} = P.start_link(opts)

    pid =
      spawn_link(fn ->
        assert_receive {:go, ^parent}
        assert P.run(pool, fn _ -> :result end, opts) == :result
        send(parent, {:done, self()})
      end)

    :ok = Ownership.ownership_checkout(pool, ownership_timeout: 100)

    assert capture_log(fn ->
             P.run(pool, fn _ ->
               assert_receive :reconnected
               send(pid, {:go, parent})
               assert_receive {:done, ^pid}
             end)
           end) =~
             ~r"timed out because it owned the connection for longer than 100ms"

    assert [
             {:connect, _},
             {:handle_status, _},
             {:disconnect, _},
             {:connect, _},
             {:handle_status, _},
             {:handle_status, _}
           ] = A.record(agent)
  end

  test "reconnects when client times out through owner" do
    stack = [
      {:ok, :state},
      {:idle, :state},
      :ok,
      fn opts ->
        send(opts[:parent], :reconnected)
        {:ok, :state}
      end
    ]

    {:ok, agent} = A.start_link(stack)

    parent = self()
    opts = [agent: agent, parent: parent]
    {:ok, pool} = P.start_link(opts)

    :ok = Ownership.ownership_checkout(pool, [])

    assert capture_log(fn ->
             P.run(
               pool,
               fn _ ->
                 assert_receive :reconnected
               end,
               timeout: 10
             )
           end) =~ ~r"timed out"

    assert [
             {:connect, _},
             {:handle_status, _},
             {:disconnect, _},
             {:connect, _}
           ] = A.record(agent)
  end

  test "ignores a late deadline timer for a previous holder" do
    stack = [{:ok, :state}] ++ List.duplicate({:idle, :state}, 2)
    {:ok, agent} = A.start_link(stack)

    opts = [agent: agent, ownership_mode: :manual]
    {:ok, pool} = P.start_link(opts)

    :ok = Ownership.ownership_checkout(pool, [])
    {:owner, _ref, proxy} = Map.fetch!(:sys.get_state(pool).checkouts, self())
    monitor_ref = Process.monitor(proxy)

    send(proxy, {:timeout, make_ref(), {make_ref(), make_ref(), self(), 15_000}})

    assert %{source: {:proxy, ^proxy}} = GenServer.call(proxy, :get_connection_metrics)
    refute_receive {:DOWN, ^monitor_ref, :process, ^proxy, _reason}
  end

  test "serves a queued client with a new connection after a disconnect" do
    stack = [
      {:ok, :first},
      {:idle, :first},
      {:disconnect, RuntimeError.exception("broken"), :first},
      :ok,
      {:ok, :replacement},
      fn _, :replacement -> {:idle, :replacement} end
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, ownership_mode: :manual, queue_target: 5_000)
    :ok = Ownership.ownership_checkout(pool, [])

    waiter =
      P.run(pool, fn conn ->
        task = Task.async(fn -> P.status(pool, agent: agent) end)

        TestHelpers.poll(fn ->
          assert [_, %{checkout_queue_length: 1}] =
                   P.get_connection_metrics(pool, pool: Ownership)
        end)

        assert P.status(conn) == :error
        task
      end)

    assert Task.await(waiter) == :idle
  end

  test "forgets the disconnected client when there are no waiters" do
    stack = [
      {:ok, :state},
      {:disconnect, RuntimeError.exception("broken"), :state},
      :ok,
      {:ok, :replacement}
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, ownership_mode: :manual)
    :ok = Ownership.ownership_checkout(pool, [])
    {:owner, _, proxy} = Map.fetch!(:sys.get_state(pool).checkouts, self())
    monitor = Process.monitor(proxy)

    assert P.status(pool) == :error
    assert %{ready_conn_count: 0} = GenServer.call(proxy, :get_connection_metrics)
    :ok = Ownership.ownership_checkin(pool, [])

    assert_receive {:DOWN, ^monitor, :process, ^proxy, {:shutdown, reason}}
    refute Exception.format_exit({:shutdown, reason}) =~ "is still using a connection"
  end
end
