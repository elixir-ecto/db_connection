defmodule DBConnection.WatcherTest do
  use ExUnit.Case, async: true

  alias TestConnection, as: C
  alias TestAgent, as: A

  test "does not start replacement connections after the pool dies during connect" do
    parent = self()

    connect = fn _opts ->
      send(parent, {:connecting, self()})

      receive do
        :connected -> {:ok, :state}
      end
    end

    {:ok, agent} = A.start_link([connect, :ok, connect])
    {pool, pool_ref} = spawn_monitor(fn -> Process.sleep(:infinity) end)

    # Start the worker supervisor directly so watcher cleanup cannot win the race.
    sup =
      start_supervised!({DBConnection.ConnectionPool.Pool, {pool, make_ref(), C, [agent: agent]}})

    assert_receive {:connecting, worker}
    worker_ref = Process.monitor(worker)
    Process.exit(pool, :kill)
    assert_receive {:DOWN, ^pool_ref, :process, ^pool, :killed}

    send(worker, :connected)
    assert_receive {:DOWN, ^worker_ref, :process, ^worker, {:shutdown, :no_more_pool}}

    TestHelpers.poll(fn ->
      assert [{_, :undefined, :worker, _}] = Supervisor.which_children(sup)
    end)

    refute_received {:connecting, _}
  end

  test "starting a new pool is not blocked by a slow-to-terminate pool" do
    {:ok, agent1} =
      A.start_link([
        {:ok, :state},
        fn _err, _state ->
          Process.sleep(10_000)
          :ok
        end
      ])

    pool1 =
      start_supervised!(%{
        id: :pool1,
        start:
          {DBConnection, :start_link,
           [
             TestConnection,
             [agent: agent1, pool_size: 1, idle_interval: 100_000, shutdown: 2_500]
           ]},
        restart: :temporary
      })

    # Find the pool sup for pool1 by matching the owner pid in child spec ids.
    pool_sup_ref =
      DBConnection.ConnectionPool.Supervisor
      |> DynamicSupervisor.which_children()
      |> Enum.find_value(fn {_, sup_pid, _, _} ->
        try do
          has_pool1? =
            sup_pid
            |> Supervisor.which_children()
            |> Enum.any?(fn {{_mod, owner, _id}, _, _, _} -> owner == pool1 end)

          if has_pool1?, do: sup_pid
        catch
          :exit, _ -> nil
        end
      end)
      |> Process.monitor()

    # Trigger pool termination
    stop_supervised!(:pool1)

    {:ok, agent2} = A.start_link([{:ok, :state}, {:ok, :state}])

    task =
      Task.async(fn ->
        C.start_link(agent: agent2, pool_size: 1, idle_interval: 100_000)
      end)

    # If the DynamicSupervisor or the watcher is blocked, this hangs
    assert {:ok, _pool2} = Task.await(task, 1_000)

    # Ensure the pool supervisor actually terminates
    assert_receive {:DOWN, ^pool_sup_ref, _, _, _}, 5_000
  end
end
