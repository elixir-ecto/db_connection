defmodule DBConnection.WatcherTest do
  use ExUnit.Case, async: true

  alias TestConnection, as: C
  alias TestAgent, as: A

  test "does not start replacement connections after the pool dies during connect" do
    assert_pool_death_during_connect({:ok, :state}, fn connect -> [connect, :ok, connect] end)
  end

  test "does not retry a failed connect after its pool has died" do
    error = RuntimeError.exception("connection refused")
    assert_pool_death_during_connect({:error, error}, fn connect -> [connect, connect] end)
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

  defp assert_pool_death_during_connect(result, actions) do
    parent = self()

    connect = fn _opts ->
      send(parent, {:connecting, self()})

      receive do
        {:finish_connect, result} -> result
      end
    end

    {:ok, agent} = A.start_link(actions.(connect))
    {pool, pool_ref} = spawn_monitor(fn -> Process.sleep(:infinity) end)

    # Start the worker supervisor directly so watcher cleanup cannot win the race.
    opts = %DBConnection.SensitiveData{data: [agent: agent, backoff_min: 1, backoff_max: 1]}
    sup = start_supervised!({DBConnection.ConnectionPool.Pool, {pool, make_ref(), C, opts}})

    assert_receive {:connecting, worker}
    worker_ref = Process.monitor(worker)
    Process.exit(pool, :kill)
    assert_receive {:DOWN, ^pool_ref, :process, ^pool, :killed}

    send(worker, {:finish_connect, result})

    receive do
      {:DOWN, ^worker_ref, :process, ^worker, reason} ->
        assert reason == {:shutdown, :no_more_pool}

      {:connecting, ^worker} ->
        flunk("the same worker retried connect after pool death")
    after
      1_000 -> flunk("the connection worker did not stop")
    end

    TestHelpers.poll(fn ->
      assert [{_, :undefined, :worker, _}] = Supervisor.which_children(sup)
    end)

    refute_received {:connecting, _}
  end
end
