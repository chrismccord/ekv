defmodule EKV.ScanTombstoneTest do
  use ExUnit.Case, async: false

  setup do
    name = :"ekv_scan_tombstone_#{System.unique_integer([:positive])}"
    data_dir = Path.join(System.tmp_dir!(), "ekv_scan_tombstone_#{name}")
    on_exit(fn -> File.rm_rf!(data_dir) end)

    {:ok, _pid} =
      start_supervised(
        {EKV,
         name: name,
         data_dir: data_dir,
         shards: 1,
         log: false,
         gc_interval: :timer.hours(1),
         tombstone_ttl: :timer.hours(24 * 7)}
      )

    %{name: name, data_dir: data_dir}
  end

  test "scan, scan_many, keys, paged RPCs, and Store live queries ignore tombstones with deleted_at > now",
       %{name: name} do
    # Seed > 500 keys so both first-chunk and next-chunk SQL queries execute.
    for i <- 1..520 do
      key = "item/#{String.pad_leading(Integer.to_string(i), 4, "0")}"
      :ok = EKV.put(name, key, i)
    end

    # Write tombstones whose deleted_at is ahead of local System.system_time(:nanosecond),
    # reproducing both a delete racing after `now` is captured and a replicated delete from
    # a peer with ahead clock skew. One lands in the first page and one in the second page.
    future_deleted_at = System.system_time(:nanosecond) + :timer.minutes(5) * 1_000_000
    tombstone_first_page = "item/0010"
    tombstone_second_page = "item/0510"

    shard_state = :sys.get_state(EKV.Replica.shard_name(name, 0))
    db = shard_state.db

    for key <- [tombstone_first_page, tombstone_second_page] do
      {:ok, stmt} =
        EKV.Sqlite3.prepare(
          db,
          "UPDATE kv SET value = NULL, deleted_at = ?1 WHERE key = ?2"
        )

      :ok = EKV.Sqlite3.bind(stmt, [future_deleted_at, key])
      :done = EKV.Sqlite3.step(db, stmt)
      :ok = EKV.Sqlite3.release(db, stmt)
    end

    # EKV.scan/2 must not crash with binary_to_term(nil) or return tombstones.
    scanned = name |> EKV.scan("item/") |> Enum.to_list()
    assert length(scanned) == 518
    scanned_keys = Enum.map(scanned, &elem(&1, 0))
    refute tombstone_first_page in scanned_keys
    refute tombstone_second_page in scanned_keys

    # EKV.scan_many/2 must match scan/2 across both pages.
    [many_scanned] = EKV.scan_many(name, ["item/"])
    assert many_scanned == scanned

    # EKV.keys/2 must exclude tombstones across both pages.
    listed_keys = name |> EKV.keys("item/") |> Enum.map(&elem(&1, 0))
    assert length(listed_keys) == 518
    refute tombstone_first_page in listed_keys
    refute tombstone_second_page in listed_keys

    # Paged RPC helpers (__scan_page__ and __keys_page__) must exclude tombstones too.
    assert {page1, cursor1} = EKV.__scan_page__(name, "item/", nil, 500)
    assert length(page1) == 500
    refute Enum.any?(page1, &(elem(&1, 0) == tombstone_first_page))
    assert {page2, _cursor2} = EKV.__scan_page__(name, "item/", cursor1, 500)
    assert length(page2) == 18
    refute Enum.any?(page2, &(elem(&1, 0) == tombstone_second_page))

    assert {kpage1, kcursor1} = EKV.__keys_page__(name, "item/", nil, 500)
    assert length(kpage1) == 500
    refute Enum.any?(kpage1, &(elem(&1, 0) == tombstone_first_page))
    assert {kpage2, _kcursor2} = EKV.__keys_page__(name, "item/", kcursor1, 500)
    assert length(kpage2) == 18
    refute Enum.any?(kpage2, &(elem(&1, 0) == tombstone_second_page))

    # EKV.Store helpers must also exclude tombstones with deleted_at > now.
    now = System.system_time(:nanosecond)
    store_rows = EKV.Store.scan_prefix(db, "item/", now)
    assert length(store_rows) == 518
    refute Enum.any?(store_rows, &(elem(&1, 0) == tombstone_first_page))
    refute Enum.any?(store_rows, &(elem(&1, 0) == tombstone_second_page))

    store_keys = EKV.Store.scan_prefix_keys(db, "item/", now)
    assert length(store_keys) == 518
    refute tombstone_first_page in store_keys
    refute tombstone_second_page in store_keys

    assert EKV.Store.count_live(db, now) == 518
  end

  test "concurrent deletes during scan, scan_many, and keys never crash or return tombstones",
       %{name: name} do
    keys = for i <- 1..40, do: "race/#{String.pad_leading(Integer.to_string(i), 3, "0")}"
    for k <- keys, do: :ok = EKV.put(name, k, :alive)

    stop = :atomics.new(1, [])

    writer =
      Task.async(fn ->
        Stream.repeatedly(fn -> :ok end)
        |> Enum.reduce_while(0, fn :ok, i ->
          if :atomics.get(stop, 1) == 1 do
            {:halt, i}
          else
            key = Enum.at(keys, rem(i, length(keys)))
            :ok = EKV.delete(name, key)
            :ok = EKV.put(name, key, {:v, i})
            {:cont, i + 1}
          end
        end)
      end)

    try do
      for _ <- 1..200 do
        for {_k, val, _vsn} <- EKV.scan(name, "race/") do
          refute is_nil(val)
        end

        [many] = EKV.scan_many(name, ["race/"])

        for {_k, val, _vsn} <- many do
          refute is_nil(val)
        end

        _ = name |> EKV.keys("race/") |> Enum.to_list()
      end
    after
      :atomics.put(stop, 1, 1)
      Task.await(writer, 10_000)
    end
  end
end
