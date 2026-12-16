#!/usr/bin/env python3
# Copyright (c) Facebook, Inc. and its affiliates. All Rights Reserved.

import os
import random
import sys
import tempfile
import types

from block_cache_pysim import (
    ARCCache,
    CacheEntry,
    create_cache,
    GDSizeCache,
    GDSizeEntry,
    HashTable,
    HyperbolicPolicy,
    kMicrosInSecond,
    kSampleSize,
    LFUPolicy,
    LinUCBCache,
    LRUCache,
    LRUPolicy,
    MissRatioStats,
    MRUPolicy,
    OPTCache,
    OPTCacheEntry,
    PolicyStats,
    report_stats,
    run,
    S3FIFOCache,
    ThompsonSamplingCache,
    TraceCache,
    TraceRecord,
)


def test_hash_table():
    print("Test hash table")
    table = HashTable()
    data_size = 10000
    for i in range(data_size):
        table.insert(f"k{i}", i, f"v{i}")
    for i in range(data_size):
        assert table.lookup(f"k{i}", i) is not None
    for i in range(data_size):
        table.delete(f"k{i}", i)
    for i in range(data_size):
        assert table.lookup(f"k{i}", i) is None

    truth_map = {}
    n = 1000000
    records = 100
    for i in range(n):
        key_id = random.randint(0, records)
        v = random.randint(0, records)
        key = f"k{key_id}"
        value = CacheEntry(v, v, v, v, v, v, v)
        action = random.randint(0, 10)
        assert len(truth_map) == table.elements, "{} {} {}".format(
            len(truth_map), table.elements, i
        )
        if action <= 8:
            if key in truth_map:
                assert table.lookup(key, key_id) is not None
                assert truth_map[key].value_size == table.lookup(key, key_id).value_size
            else:
                assert table.lookup(key, key_id) is None
            table.insert(key, key_id, value)
            truth_map[key] = value
        else:
            deleted = table.delete(key, key_id)
            if deleted:
                assert key in truth_map
            if key in truth_map:
                del truth_map[key]

    # Check all keys are unique in the sample set.
    for _i in range(10):
        samples = table.random_sample(kSampleSize)
        unique_keys = {}
        for sample in samples:
            unique_keys[sample.key] = True
        assert len(samples) == len(unique_keys)

    assert len(table) == len(truth_map)
    for key in truth_map:
        assert table.lookup(key, int(key[1:])) is not None
        assert truth_map[key].value_size == table.lookup(key, int(key[1:])).value_size
    print("Test hash table: Success")


def assert_metrics(cache, expected_value, expected_value_size=1, custom_hashtable=True):
    assert cache.used_size == expected_value[0], "Expected {}, Actual {}".format(
        expected_value[0], cache.used_size
    )
    assert (
        cache.miss_ratio_stats.num_accesses == expected_value[1]
    ), "Expected {}, Actual {}".format(
        expected_value[1], cache.miss_ratio_stats.num_accesses
    )
    assert (
        cache.miss_ratio_stats.num_misses == expected_value[2]
    ), "Expected {}, Actual {}".format(
        expected_value[2], cache.miss_ratio_stats.num_misses
    )
    assert len(cache.table) == len(expected_value[3]) + len(
        expected_value[4]
    ), "Expected {}, Actual {}".format(
        len(expected_value[3]) + len(expected_value[4]), cache.table.elements
    )
    for expeceted_k in expected_value[3]:
        if custom_hashtable:
            val = cache.table.lookup(f"b{expeceted_k}", expeceted_k)
        else:
            val = cache.table[f"b{expeceted_k}"]
        assert val is not None, "Expected {} Actual: Not Exist {}, Table: {}".format(
            expeceted_k, expected_value, cache.table
        )
        assert val.value_size == expected_value_size
    for expeceted_k in expected_value[4]:
        if custom_hashtable:
            val = cache.table.lookup(f"g0-{expeceted_k}", expeceted_k)
        else:
            val = cache.table[f"g0-{expeceted_k}"]
        assert val is not None
        assert val.value_size == expected_value_size


# Access k1, k1, k2, k3, k3, k3, k4
# When k4 is inserted,
#   LRU should evict k1.
#   LFU should evict k2.
#   MRU should evict k3.
def test_cache(cache, expected_value, custom_hashtable=True):
    k1 = TraceRecord(
        access_time=0,
        block_id=1,
        block_type=1,
        block_size=1,
        cf_id=0,
        cf_name="",
        level=0,
        fd=0,
        caller=1,
        no_insert=0,
        get_id=1,
        key_id=1,
        kv_size=5,
        is_hit=1,
        referenced_key_exist_in_block=1,
        num_keys_in_block=0,
        table_id=0,
        seq_number=0,
        block_key_size=0,
        key_size=0,
        block_offset_in_file=0,
        next_access_seq_no=0,
    )
    k2 = TraceRecord(
        access_time=1,
        block_id=2,
        block_type=1,
        block_size=1,
        cf_id=0,
        cf_name="",
        level=0,
        fd=0,
        caller=1,
        no_insert=0,
        get_id=1,
        key_id=1,
        kv_size=5,
        is_hit=1,
        referenced_key_exist_in_block=1,
        num_keys_in_block=0,
        table_id=0,
        seq_number=0,
        block_key_size=0,
        key_size=0,
        block_offset_in_file=0,
        next_access_seq_no=0,
    )
    k3 = TraceRecord(
        access_time=2,
        block_id=3,
        block_type=1,
        block_size=1,
        cf_id=0,
        cf_name="",
        level=0,
        fd=0,
        caller=1,
        no_insert=0,
        get_id=1,
        key_id=1,
        kv_size=5,
        is_hit=1,
        referenced_key_exist_in_block=1,
        num_keys_in_block=0,
        table_id=0,
        seq_number=0,
        block_key_size=0,
        key_size=0,
        block_offset_in_file=0,
        next_access_seq_no=0,
    )
    k4 = TraceRecord(
        access_time=3,
        block_id=4,
        block_type=1,
        block_size=1,
        cf_id=0,
        cf_name="",
        level=0,
        fd=0,
        caller=1,
        no_insert=0,
        get_id=1,
        key_id=1,
        kv_size=5,
        is_hit=1,
        referenced_key_exist_in_block=1,
        num_keys_in_block=0,
        table_id=0,
        seq_number=0,
        block_key_size=0,
        key_size=0,
        block_offset_in_file=0,
        next_access_seq_no=0,
    )
    sequence = [k1, k1, k2, k3, k3, k3]
    index = 0
    expected_values = []
    # Access k1, miss.
    expected_values.append([1, 1, 1, [1], []])
    # Access k1, hit.
    expected_values.append([1, 2, 1, [1], []])
    # Access k2, miss.
    expected_values.append([2, 3, 2, [1, 2], []])
    # Access k3, miss.
    expected_values.append([3, 4, 3, [1, 2, 3], []])
    # Access k3, hit.
    expected_values.append([3, 5, 3, [1, 2, 3], []])
    # Access k3, hit.
    expected_values.append([3, 6, 3, [1, 2, 3], []])
    access_time = 0
    for access in sequence:
        access.access_time = access_time
        cache.access(access)
        assert_metrics(
            cache,
            expected_values[index],
            expected_value_size=1,
            custom_hashtable=custom_hashtable,
        )
        access_time += 1
        index += 1
    k4.access_time = access_time
    cache.access(k4)
    assert_metrics(
        cache, expected_value, expected_value_size=1, custom_hashtable=custom_hashtable
    )


def test_lru_cache(cache, custom_hashtable):
    print("Test LRU cache")
    # Access k4, miss. evict k1
    test_cache(cache, [3, 7, 4, [2, 3, 4], []], custom_hashtable)
    print("Test LRU cache: Success")


def test_mru_cache():
    print("Test MRU cache")
    policies = []
    policies.append(MRUPolicy())
    # Access k4, miss. evict k3
    test_cache(
        ThompsonSamplingCache(3, False, policies, cost_class_label=None),
        [3, 7, 4, [1, 2, 4], []],
    )
    print("Test MRU cache: Success")


def test_lfu_cache():
    print("Test LFU cache")
    policies = []
    policies.append(LFUPolicy())
    # Access k4, miss. evict k2
    test_cache(
        ThompsonSamplingCache(3, False, policies, cost_class_label=None),
        [3, 7, 4, [1, 3, 4], []],
    )
    print("Test LFU cache: Success")


def test_mix(cache):
    print(f"Test Mix {cache.cache_name()} cache")
    n = 100000
    records = 100
    block_size_table = {}
    trace_num_misses = 0
    for i in range(n):
        key_id = random.randint(0, records)
        vs = random.randint(0, 10)
        now = i * kMicrosInSecond
        block_size = vs
        if key_id in block_size_table:
            block_size = block_size_table[key_id]
        else:
            block_size_table[key_id] = block_size
        is_hit = key_id % 2
        if is_hit == 0:
            trace_num_misses += 1
        k = TraceRecord(
            access_time=now,
            block_id=key_id,
            block_type=1,
            block_size=block_size,
            cf_id=0,
            cf_name="",
            level=0,
            fd=0,
            caller=1,
            no_insert=0,
            get_id=key_id,
            key_id=key_id,
            kv_size=5,
            is_hit=is_hit,
            referenced_key_exist_in_block=1,
            num_keys_in_block=0,
            table_id=0,
            seq_number=0,
            block_key_size=0,
            key_size=0,
            block_offset_in_file=0,
            next_access_seq_no=vs,
        )
        cache.access(k)
    assert cache.miss_ratio_stats.miss_ratio() > 0
    if cache.cache_name() == "Trace":
        assert cache.miss_ratio_stats.num_accesses == n
        assert cache.miss_ratio_stats.num_misses == trace_num_misses
    else:
        assert cache.used_size <= cache.cache_size
        all_values = cache.table.values()
        cached_size = 0
        for value in all_values:
            cached_size += value.value_size
        assert cached_size == cache.used_size, "Expeced {} Actual {}".format(
            cache.used_size, cached_size
        )
    print(f"Test Mix {cache.cache_name()} cache: Success")


def test_end_to_end():
    print("Test All caches")
    n = 100000
    nblocks = 1000
    block_size = 16 * 1024
    ncfs = 7
    nlevels = 6
    nfds = 100000
    trace_file_path = "test_trace"
    # All blocks are of the same size so that OPT must achieve the lowest miss
    # ratio.
    with open(trace_file_path, "w+") as trace_file:
        access_records = ""
        for i in range(n):
            key_id = random.randint(0, nblocks)
            cf_id = random.randint(0, ncfs)
            level = random.randint(0, nlevels)
            fd = random.randint(0, nfds)
            now = i * kMicrosInSecond
            access_record = ""
            access_record += f"{now},"
            access_record += f"{key_id},"
            access_record += f"{9},"  # block type
            access_record += f"{block_size},"  # block size
            access_record += f"{cf_id},"
            access_record += f"cf_{cf_id},"
            access_record += f"{level},"
            access_record += f"{fd},"
            access_record += f"{key_id % 3},"  # caller
            access_record += f"{0},"  # no insert
            access_record += f"{i},"  # get_id
            access_record += f"{i},"  # key_id
            access_record += f"{100},"  # kv_size
            access_record += f"{1},"  # is_hit
            access_record += f"{1},"  # referenced_key_exist_in_block
            access_record += f"{10},"  # num_keys_in_block
            access_record += f"{1},"  # table_id
            access_record += f"{0},"  # seq_number
            access_record += f"{10},"  # block key size
            access_record += f"{20},"  # key size
            access_record += f"{0},"  # block offset
            access_record = access_record[:-1]
            access_records += access_record + "\n"
        trace_file.write(access_records)

    print("Test All caches: Start testing caches")
    cache_size = block_size * nblocks / 10
    downsample_size = 1
    cache_ms = {}
    for cache_type in [
        "ts",
        "opt",
        "lru",
        "pylru",
        "linucb",
        "gdsize",
        "pyccbt",
        "pycctbbt",
        "s3fifo",
    ]:
        cache = create_cache(cache_type, cache_size, downsample_size)
        run(trace_file_path, cache_type, cache, 0, -1, "all")
        cache_ms[cache_type] = cache
        assert cache.miss_ratio_stats.num_accesses == n

    for cache_type in cache_ms:
        cache = cache_ms[cache_type]
        ms = cache.miss_ratio_stats.miss_ratio()
        assert ms <= 100.0 and ms >= 0.0
        # OPT should perform the best.
        assert cache_ms["opt"].miss_ratio_stats.miss_ratio() <= ms
        assert cache.used_size <= cache.cache_size
        all_values = cache.table.values()
        cached_size = 0
        for value in all_values:
            cached_size += value.value_size
        assert cached_size == cache.used_size, "Expeced {} Actual {}".format(
            cache.used_size, cached_size
        )
        print(f"Test All {cache.cache_name()}: Success")

    os.remove(trace_file_path)
    print("Test All: Success")


def test_hybrid(cache):
    print(f"Test {cache.cache_name()} cache")
    k = TraceRecord(
        access_time=0,
        block_id=1,
        block_type=1,
        block_size=1,
        cf_id=0,
        cf_name="",
        level=0,
        fd=0,
        caller=1,
        no_insert=0,
        get_id=1,  # the first get request.
        key_id=1,
        kv_size=0,  # no size.
        is_hit=1,
        referenced_key_exist_in_block=1,
        num_keys_in_block=0,
        table_id=0,
        seq_number=0,
        block_key_size=0,
        key_size=0,
        block_offset_in_file=0,
        next_access_seq_no=0,
    )
    cache.access(k)  # Expect a miss.
    # used size, num accesses, num misses, hash table size, blocks, get keys.
    assert_metrics(cache, [1, 1, 1, [1], []])
    k.access_time += 1
    k.kv_size = 1
    k.block_id = 2
    cache.access(k)  # k should be inserted.
    assert_metrics(cache, [3, 2, 2, [1, 2], [1]])
    k.access_time += 1
    k.block_id = 3
    cache.access(k)  # k should not be inserted again.
    assert_metrics(cache, [4, 3, 3, [1, 2, 3], [1]])
    # A second get request referencing the same key.
    k.access_time += 1
    k.get_id = 2
    k.block_id = 4
    k.kv_size = 0
    cache.access(k)  # k should observe a hit. No block access.
    assert_metrics(cache, [4, 4, 3, [1, 2, 3], [1]])

    # A third get request searches three files, three different keys.
    # And the second key observes a hit.
    k.access_time += 1
    k.kv_size = 1
    k.get_id = 3
    k.block_id = 3
    k.key_id = 2
    cache.access(k)  # k should observe a miss. block 3 observes a hit.
    assert_metrics(cache, [5, 5, 3, [1, 2, 3], [1, 2]])

    k.access_time += 1
    k.kv_size = 1
    k.get_id = 3
    k.block_id = 4
    k.kv_size = 1
    k.key_id = 1
    cache.access(k)  # k1 should observe a hit.
    assert_metrics(cache, [5, 6, 3, [1, 2, 3], [1, 2]])

    k.access_time += 1
    k.kv_size = 1
    k.get_id = 3
    k.block_id = 4
    k.kv_size = 1
    k.key_id = 3
    # k3 should observe a miss.
    # However, as the get already complete, we should not access k3 any more.
    cache.access(k)
    assert_metrics(cache, [5, 7, 3, [1, 2, 3], [1, 2]])

    # A fourth get request searches one file and two blocks. One row key.
    k.access_time += 1
    k.get_id = 4
    k.block_id = 5
    k.key_id = 4
    k.kv_size = 1
    cache.access(k)
    assert_metrics(cache, [7, 8, 4, [1, 2, 3, 5], [1, 2, 4]])

    # A bunch of insertions which evict cached row keys.
    for i in range(6, 100):
        k.access_time += 1
        k.get_id = 0
        k.block_id = i
        cache.access(k)

    k.get_id = 4
    k.block_id = 100  # A different block.
    k.key_id = 4  # Same row key and should not be inserted again.
    k.kv_size = 1
    cache.access(k)
    assert_metrics(
        cache, [kSampleSize, 103, 99, [i for i in range(101 - kSampleSize, 101)], []]
    )
    print(f"Test {cache.cache_name()} cache: Success")


def test_hyperbolic_compare_is_antisymmetric():
    print("Test hyperbolic compare is antisymmetric")
    # cmp_to_key needs compare(a, b) == -compare(b, a). An entry inserted at
    # `now` has zero duration and orders after any other, whichever side it
    # is on.
    now = 10 * kMicrosInSecond

    def sample(insertion_time, num_hits):
        return types.SimpleNamespace(
            value=types.SimpleNamespace(
                insertion_time=insertion_time, value_size=1, num_hits=num_hits
            )
        )

    old = sample(0, 1)
    new = sample(now, 0)
    policy = HyperbolicPolicy()
    assert policy.compare(new, old, now) == 1
    assert policy.compare(old, new, now) == -1
    for samples in ([old, new], [new, old]):
        assert policy.prioritize_samples(samples, [now, None, None])[-1] is new
    print("Test hyperbolic compare is antisymmetric: Success")


def test_stats_timelines_use_integer_time_units():
    print("Test stats timelines use integer time units")
    # Accesses bucket by whole time units, and the timeline writers that
    # report_stats calls span [start, end) in those units.
    start = 10 * kMicrosInSecond
    end = 12 * kMicrosInSecond
    miss_stats = MissRatioStats(1)
    policy_stats = PolicyStats(1, [LRUPolicy()])
    for access_time, is_hit in [
        (start + 1, False),
        (start + kMicrosInSecond // 2, True),
        (start + kMicrosInSecond, False),
    ]:
        miss_stats.update_metrics(access_time, is_hit, miss_bytes=7)
        policy_stats.update_metrics(access_time, 0)
    assert miss_stats.time_accesses == {10: 2, 11: 1}
    assert miss_stats.time_misses == {10: 1, 11: 1}
    assert policy_stats.time_accesses == {10: 2, 11: 1}
    with tempfile.TemporaryDirectory() as result_dir:
        args = ("lru", 100, "all", result_dir, start, end)
        miss_stats.write_miss_timeline(*args)
        miss_stats.write_miss_ratio_timeline(*args)
        policy_stats.write_policy_timeline(*args)
        policy_stats.write_policy_ratio_timeline(*args)
        for name in ["miss", "miss-ratio", "policy", "policy-ratio"]:
            with open(f"{result_dir}/header-ml-{name}-timeline-1-lru-100-all") as f:
                assert f.read() == "time,10,11\n", name
        with open(f"{result_dir}/data-ml-miss-timeline-1-lru-100-all") as f:
            assert f.read() == "lru,1,1\n"
    print("Test stats timelines use integer time units: Success")


def miss_record(i, access_time):
    # A data-block access to block i that misses and inserts (no_insert=0).
    return TraceRecord(
        access_time=access_time,
        block_id=i,
        block_type=9,
        block_size=1,
        cf_id=0,
        cf_name="all",
        level=0,
        fd=0,
        caller=1,
        no_insert=0,
        get_id=i,
        key_id=i,
        kv_size=5,
        is_hit=0,
        referenced_key_exist_in_block=0,
        num_keys_in_block=0,
        table_id=0,
        seq_number=0,
        block_key_size=0,
        key_size=0,
        block_offset_in_file=0,
        next_access_seq_no=0,
    )


def test_report_stats_timelines_include_last_record():
    print("Test report_stats timelines include the last record")
    # report_stats gets the last record's time as the end; every timeline
    # (per second, minute and hour) covers the bucket that holds it. Each run
    # rewrites the header with the data's bucket range, so a header left by
    # an earlier run (here an empty one for every miss and miss-ratio
    # timeline) does not stay next to new data.
    cache = create_cache("lru", 1 << 20, 1)
    start = 1000 * kMicrosInSecond
    end = 1009 * kMicrosInSecond
    for i, access_time in enumerate([start, start + kMicrosInSecond // 2, end]):
        cache.access(miss_record(i, access_time))
    with tempfile.TemporaryDirectory() as result_dir:
        for time_unit in [1, 60, 3600]:
            for name in ["miss", "miss-ratio"]:
                label = f"{time_unit}-lru-{1 << 20}-all"
                open(f"{result_dir}/header-ml-{name}-timeline-{label}", "w").close()
        report_stats(cache, "lru", 1 << 20, "all", result_dir, start, end)
        for stats in [
            cache.per_second_miss_ratio_stats,
            cache.miss_ratio_stats,
            cache.per_hour_miss_ratio_stats,
        ]:
            unit = kMicrosInSecond * stats.time_unit
            buckets = list(range(start // unit, end // unit + 1))
            label = f"{stats.time_unit}-lru-{1 << 20}-all"
            for name in ["miss", "miss-ratio"]:
                with open(f"{result_dir}/header-ml-{name}-timeline-{label}") as f:
                    assert f.read() == "time," + ",".join(map(str, buckets)) + "\n"
                with open(f"{result_dir}/data-ml-{name}-timeline-{label}") as f:
                    row = f.read().rstrip("\n").split(",")
                    assert row[0] == "lru" and len(row) == len(buckets) + 1, row
            with open(f"{result_dir}/data-ml-miss-timeline-{label}") as f:
                misses = [int(x) for x in f.read().rstrip("\n").split(",")[1:]]
                assert sum(misses) == 3 and misses[-1] >= 1, misses
    print("Test report_stats timelines include the last record: Success")


def test_report_stats_policy_timelines_include_last_record():
    print("Test report_stats policy timelines include the last record")
    # report_stats writes policy timelines only for an ML cache, so this uses
    # pyhb. Two misses that insert, at 3599.9 s and 3600 s: the last record
    # opens a new minute and a new hour. Both policy timelines (per minute and
    # per hour) must cover its bucket, with exact counts and ratios, and
    # replace an empty header left by an earlier run.
    cache = create_cache("pyhb", 1 << 20, 1)
    start = 3599 * kMicrosInSecond + 9 * kMicrosInSecond // 10
    end = 3600 * kMicrosInSecond
    for i, access_time in enumerate([start, end]):
        cache.access(miss_record(i, access_time))
    with tempfile.TemporaryDirectory() as result_dir:
        for time_unit in [60, 3600]:
            for name in ["policy", "policy-ratio"]:
                label = f"{time_unit}-pyhb-{1 << 20}-all"
                open(f"{result_dir}/header-ml-{name}-timeline-{label}", "w").close()
        report_stats(cache, "pyhb", 1 << 20, "all", result_dir, start, end)
        for time_unit, header in [(60, "time,59,60\n"), (3600, "time,0,1\n")]:
            label = f"{time_unit}-pyhb-{1 << 20}-all"
            for name, row in [
                ("policy", "pyhb-hb,1,1\n"),
                ("policy-ratio", "pyhb-hb,100.00,100.00\n"),
            ]:
                with open(f"{result_dir}/header-ml-{name}-timeline-{label}") as f:
                    assert f.read() == header, (name, time_unit)
                with open(f"{result_dir}/data-ml-{name}-timeline-{label}") as f:
                    assert f.read() == row, (name, time_unit)
    print("Test report_stats policy timelines include the last record: Success")


def test_gdsize_entry_repr():
    print("Test GDSizeEntry repr")
    assert repr(GDSizeEntry("k", 7, 3)) == "(k 3 7 False)"
    print("Test GDSizeEntry repr: Success")


def test_opt_cache():
    print("Test OPT cache")
    cache = OPTCache(3)
    # seq:         0,  1,  2,  3,  4,  5,  6,  7,  8
    # key:         k1, k2, k3, k4, k5, k6, k7, k1, k8
    # next_access: 7,  19, 18, M,  M,  17, 16, 25, M
    k = TraceRecord(
        access_time=0,
        block_id=1,
        block_type=1,
        block_size=1,
        cf_id=0,
        cf_name="",
        level=0,
        fd=0,
        caller=1,
        no_insert=0,
        get_id=1,  # the first get request.
        key_id=1,
        kv_size=0,  # no size.
        is_hit=1,
        referenced_key_exist_in_block=1,
        num_keys_in_block=0,
        table_id=0,
        seq_number=0,
        block_key_size=0,
        key_size=0,
        block_offset_in_file=0,
        next_access_seq_no=7,
    )
    cache.access(k)
    assert_metrics(
        cache, [1, 1, 1, [1], []], expected_value_size=1, custom_hashtable=False
    )
    k.access_time += 1
    k.block_id = 2
    k.next_access_seq_no = 19
    cache.access(k)
    assert_metrics(
        cache, [2, 2, 2, [1, 2], []], expected_value_size=1, custom_hashtable=False
    )
    k.access_time += 1
    k.block_id = 3
    k.next_access_seq_no = 18
    cache.access(k)
    assert_metrics(
        cache, [3, 3, 3, [1, 2, 3], []], expected_value_size=1, custom_hashtable=False
    )
    k.access_time += 1
    k.block_id = 4
    k.next_access_seq_no = sys.maxsize  # Never accessed again.
    cache.access(k)
    # Evict 2 since its next access 19 is the furthest in the future.
    assert_metrics(
        cache, [3, 4, 4, [1, 3, 4], []], expected_value_size=1, custom_hashtable=False
    )
    k.access_time += 1
    k.block_id = 5
    k.next_access_seq_no = sys.maxsize  # Never accessed again.
    cache.access(k)
    # Evict 4 since its next access MAXINT is the furthest in the future.
    assert_metrics(
        cache, [3, 5, 5, [1, 3, 5], []], expected_value_size=1, custom_hashtable=False
    )
    k.access_time += 1
    k.block_id = 6
    k.next_access_seq_no = 17
    cache.access(k)
    # Evict 5 since its next access MAXINT is the furthest in the future.
    assert_metrics(
        cache, [3, 6, 6, [1, 3, 6], []], expected_value_size=1, custom_hashtable=False
    )
    k.access_time += 1
    k.block_id = 7
    k.next_access_seq_no = 16
    cache.access(k)
    # Evict 3 since its next access 18 is the furthest in the future.
    assert_metrics(
        cache, [3, 7, 7, [1, 6, 7], []], expected_value_size=1, custom_hashtable=False
    )
    k.access_time += 1
    k.block_id = 1
    k.next_access_seq_no = 25
    cache.access(k)
    assert_metrics(
        cache, [3, 8, 7, [1, 6, 7], []], expected_value_size=1, custom_hashtable=False
    )
    k.access_time += 1
    k.block_id = 8
    k.next_access_seq_no = sys.maxsize
    cache.access(k)
    # Evict 1 since its next access 25 is the furthest in the future.
    assert_metrics(
        cache, [3, 9, 8, [6, 7, 8], []], expected_value_size=1, custom_hashtable=False
    )

    # Insert a large kv pair to evict all keys.
    k.access_time += 1
    k.block_id = 10
    k.block_size = 3
    k.next_access_seq_no = sys.maxsize
    cache.access(k)
    assert_metrics(
        cache, [3, 10, 9, [10], []], expected_value_size=3, custom_hashtable=False
    )
    print("Test OPT cache: Success")


def test_trace_cache():
    print("Test trace cache")
    cache = TraceCache(0)
    k = TraceRecord(
        access_time=0,
        block_id=1,
        block_type=1,
        block_size=1,
        cf_id=0,
        cf_name="",
        level=0,
        fd=0,
        caller=1,
        no_insert=0,
        get_id=1,
        key_id=1,
        kv_size=0,
        is_hit=1,
        referenced_key_exist_in_block=1,
        num_keys_in_block=0,
        table_id=0,
        seq_number=0,
        block_key_size=0,
        key_size=0,
        block_offset_in_file=0,
        next_access_seq_no=7,
    )
    cache.access(k)
    assert cache.miss_ratio_stats.num_accesses == 1
    assert cache.miss_ratio_stats.num_misses == 0
    k.is_hit = 0
    cache.access(k)
    assert cache.miss_ratio_stats.num_accesses == 2
    assert cache.miss_ratio_stats.num_misses == 1
    print("Test trace cache: Success")


def test_s3fifo_cache():
    print("Test S3-FIFO cache")
    test_cache(
        S3FIFOCache(3, enable_cache_row_key=0),
        [3, 7, 4, [2, 3, 4], []],
        custom_hashtable=False,
    )

    hot = s3fifo_record(1, access_time=0)
    cold = s3fifo_record(2, access_time=1)
    scan = s3fifo_record(3, access_time=2)
    reread = s3fifo_record(2, access_time=3)

    cache = S3FIFOCache(2, enable_cache_row_key=0)
    # One miss plus two hits: the hot block reaches move_to_main_threshold.
    cache.access(hot)
    cache.access(hot)
    cache.access(hot)
    cache.access(cold)
    cache.access(scan)
    assert "b1" in cache.table
    cache.access(reread)
    assert "b2" in cache.table
    print("Test S3-FIFO cache: Success")


def s3fifo_record(block_id, access_time=None):
    return s3fifo_sized_record(block_id, 1, access_time)


def test_s3fifo_promotes_at_threshold():
    print("Test S3-FIFO small-queue promotion")
    cache = S3FIFOCache(2, enable_cache_row_key=0)
    for _ in range(3):  # b1: one miss, two hits (num_hits == 2)
        cache.access(s3fifo_record(1))
    for _ in range(2):  # b2: one miss, one hit (num_hits == 1)
        cache.access(s3fifo_record(2))
    cache.access(s3fifo_record(3))  # full: evicts from the small queue
    # Hits >= move_to_main_threshold (2): moved to main, counter reset.
    assert "b1" in cache.main and "b1" not in cache.small
    assert cache.table["b1"].num_hits == 0
    # Below the threshold: evicted from small and remembered in ghost.
    assert "b2" not in cache.table and "b2" in cache.ghost
    assert cache.used_size == 2
    print("Test S3-FIFO small-queue promotion: Success")


def test_s3fifo_main_clock_eviction():
    print("Test S3-FIFO main-queue CLOCK eviction")
    cache = S3FIFOCache(4, enable_cache_row_key=0)
    for block in (1, 2, 3):  # two hits each: all promote on the next eviction
        for _ in range(3):
            cache.access(s3fifo_record(block))
    cache.access(s3fifo_record(4))
    cache.access(s3fifo_record(5))  # promotes b1, b2, b3; evicts b4 to ghost
    assert list(cache.main) == ["b3", "b2", "b1"]  # newest first
    cache.access(s3fifo_record(1))  # b1 in main: two hits, num_hits == 2
    cache.access(s3fifo_record(1))
    for _ in range(3):  # b5: three hits, so the small pass only promotes it
        cache.access(s3fifo_record(5))
    cache.access(s3fifo_record(6))  # small frees nothing: main must evict
    # Main head b1 had num_hits 2: decremented by one, to 1, and rotated to the
    # tail (a reset to 0, or a decrement by 2, would leave 0). Next head b2 had
    # num_hits 0: evicted.
    assert "b2" not in cache.table
    assert cache.table["b1"].num_hits == 1
    assert list(cache.main) == ["b1", "b5", "b3"]  # newest first
    assert cache.used_size == 4
    print("Test S3-FIFO main-queue CLOCK eviction: Success")


def s3fifo_sized_record(block_id, block_size, access_time=None):
    # The access time defaults to the block id.
    return TraceRecord(
        block_id if access_time is None else access_time,
        block_id,
        1,
        block_size,
        0,
        "",
        0,
        0,
        1,
        0,
        1,
        1,
        5,
        1,
        1,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
    )


def test_s3fifo_ghost_bounded():
    print("Test S3-FIFO ghost bound")
    cache = S3FIFOCache(4, enable_cache_row_key=0)
    for block in range(1, 13):  # one-hit blocks: b1..b8 become victims
        cache.access(s3fifo_record(block))
    # At most cache_size bytes of one-byte victims: as many keys as entries.
    assert len(cache.ghost) <= len(cache.table)
    assert cache.ghost_used_size <= cache.cache_size
    assert "b8" in cache.ghost and "b1" not in cache.ghost
    cache.access(s3fifo_record(1))  # forgotten: back to small, not main
    assert "b1" in cache.small and "b1" not in cache.main
    print("Test S3-FIFO ghost bound: Success")


def test_s3fifo_ghost_stale_slots():
    print("Test S3-FIFO ghost stale slots")
    cache = S3FIFOCache(4, enable_cache_row_key=0)
    # 1..7 evict 1, 2, 3 to the ghost; re-reading 3 and 4 readmits them to
    # main and leaves their slots stale; 8 evicts more victims.
    for block in (1, 2, 3, 4, 5, 6, 7, 3, 4, 8):
        cache.access(s3fifo_record(block))
    # Stale slots for 3 and 4 still count toward the bound of 4 slots, so
    # the live keys 1 and 2 were dropped, as in C++.
    assert "b3" not in cache.ghost and "b4" not in cache.ghost
    assert "b1" not in cache.ghost and "b2" not in cache.ghost
    assert len(cache.ghost_ring) <= len(cache.table)
    assert cache.ghost_used_size == sum(slot[1] for slot in cache.ghost_ring)
    cache.access(s3fifo_record(2))  # no longer remembered: small, not main
    assert "b2" in cache.small and "b2" not in cache.main
    print("Test S3-FIFO ghost stale slots: Success")


def test_s3fifo_ghost_size_bound():
    print("Test S3-FIFO ghost size bound")
    cache = S3FIFOCache(100, enable_cache_row_key=0)
    for block in range(100, 110):  # ten 2-byte entries, two hits each
        for _ in range(3):
            cache.access(s3fifo_sized_record(block, 2))
    for block in range(1, 7):  # one-hit 35-byte blocks
        cache.access(s3fifo_sized_record(block, 35))
    # The ring has slots to spare, so the size bound alone trimmed b1 and b2.
    assert len(cache.ghost_ring) < len(cache.table)
    assert "b1" not in cache.ghost and "b4" in cache.ghost
    print("Test S3-FIFO ghost size bound: Success")


def test_s3fifo_ghost_count_bound():
    print("Test S3-FIFO ghost count bound")
    cache = S3FIFOCache(100, enable_cache_row_key=0)
    for _ in range(3):  # one 80-byte entry, two hits
        cache.access(s3fifo_sized_record(100, 80))
    for block in range(1, 11):  # one-hit 5-byte blocks
        cache.access(s3fifo_sized_record(block, 5))
    # Bytes to spare, so the count bound alone trimmed b1: the table grew to 9
    # homes, whose 3/5 load factor bounds the ghost to 5 records.
    assert cache.ghost_used_size < cache.cache_size
    assert len(cache.ghost_ring) == len(cache.table) == 5
    assert "b1" not in cache.ghost and "b2" in cache.ghost
    print("Test S3-FIFO ghost count bound: Success")


def test_s3fifo_ghost_count_bound_follows_whole_cache():
    print("Test S3-FIFO ghost count bound follows the whole cache")
    # The model is one shard for the whole cache, so its table is not capped
    # at a C++ shard's 65,532 homes: the count bound follows all the cached
    # entries, up to the ghost ring length, as the sum of the C++ shards'
    # bounds does.
    # 512 MiB of 4 KiB blocks: 131,072 entries, where C++'s default 64 shards
    # of 8 MiB hold about 2,048 each and never reach the cap.
    cache_size = 512 << 20
    cache = S3FIFOCache(cache_size, enable_cache_row_key=0)
    entries = cache_size // 4096
    for block in range(2 * entries):  # one-hit 4 KiB blocks
        cache.access(s3fifo_sized_record(block, 4096))
    assert len(cache.table) == entries
    # Both bounds allow one record per cached entry; 65,536 would be the
    # 65,532-home table's ring.
    assert len(cache.ghost_ring) == entries > 65536
    print("Test S3-FIFO ghost count bound follows the whole cache: Success")


def test_s3fifo_ghost_count_bound_follows_cached_entries_at_table_limit():
    print("Test S3-FIFO ghost count bound follows the cached entries")
    # The table stops at max(2048, cache_size // 64) = 2,048 homes, whose 3/5
    # load factor holds 1,228 entries, but a 1,500-byte cache of one-byte
    # blocks caches 1,500. The count bound then follows the cached entries,
    # including the victim, which is still in the table when it is recorded.
    cache = S3FIFOCache(1500, enable_cache_row_key=0)
    for block in range(3000):  # one-hit 1-byte blocks
        cache.access(s3fifo_record(block))
    assert cache.used_length == 2048
    assert len(cache.table) == 1500
    assert len(cache.ghost_ring) == 1500
    print("Test S3-FIFO ghost count bound follows the cached entries: Success")


def test_s3fifo_counter_saturates():
    print("Test S3-FIFO frequency counter saturation")
    cache = S3FIFOCache(4, enable_cache_row_key=0)
    for block in (1, 2, 3, 4):
        cache.access(s3fifo_record(block))
    for _ in range(10):
        cache.access(s3fifo_record(1))
    assert cache.table["b1"].num_hits == cache.max_freq == 3
    print("Test S3-FIFO frequency counter saturation: Success")


def test_s3fifo_main_first_and_readmit_budget():
    print("Test S3-FIFO main-first eviction and readmission budget")
    cache = S3FIFOCache(1000, enable_cache_row_key=0)  # small budget 120
    for block in range(10, 19):  # m: 9 x 100, two hits each
        for _ in range(3):
            cache.access(s3fifo_sized_record(block, 100))
    cache.access(s3fifo_sized_record(1, 30))  # g: cold
    # x needs 30: the small pass promotes every m and evicts g to the ghost.
    cache.access(s3fifo_sized_record(2, 100))
    assert "b1" in cache.ghost and cache.ghost["b1"][1] == 30
    assert cache.small_used_size == 100 and cache.used_size == 1000
    # Re-inserting g lands in main, so small stays within budget (100 <= 120)
    # and main pays: its oldest entry (counter reset on promotion) goes.
    cache.access(s3fifo_sized_record(1, 30))
    assert "b1" in cache.main
    assert "b2" in cache.table
    assert "b10" not in cache.table
    assert cache.used_size == 930
    print("Test S3-FIFO main-first eviction and readmission budget: Success")


def test_s3fifo_table_shrinks_when_insert_empties_cache():
    print("Test S3-FIFO table shrinks when an insert empties the cache")
    cache = S3FIFOCache(100, enable_cache_row_key=0)
    for block_id in (1, 2, 3):
        cache.access(s3fifo_sized_record(block_id, 1))
    assert cache.used_length > 4
    # b4 evicts b1, b2 and b3 into the ghost. The emptied table shrinks back
    # to 4 homes before b4 is linked, trimming the ghost to that table's 2
    # records. C++ may shrink it only partway now, and fully only at a later
    # insert that finds the shard empty (see the class docstring).
    cache.access(s3fifo_sized_record(4, 100))
    assert cache.used_length == 4
    assert "b1" not in cache.ghost
    assert "b2" in cache.ghost and "b3" in cache.ghost
    print("Test S3-FIFO table shrinks when an insert empties the cache: Success")


def test_s3fifo_ghost_recheck_after_eviction():
    print("Test S3-FIFO ghost re-check after eviction")
    cache = S3FIFOCache(5, enable_cache_row_key=0)
    cache.access(s3fifo_sized_record(4, 5))
    cache.access(s3fifo_sized_record(3, 3))  # evicts b4 to the ghost
    assert "b4" in cache.ghost
    # b4 is remembered when its re-read starts evicting, but recording the
    # victim b3 pushes the ghost past its bounds and drops b4's own slot. As
    # in C++, where GhostTake then fails, b4 enters small, not main.
    cache.access(s3fifo_sized_record(4, 5))
    assert "b3" in cache.ghost and "b4" not in cache.ghost
    assert "b4" in cache.small and "b4" not in cache.main
    print("Test S3-FIFO ghost re-check after eviction: Success")


def s3fifo_small_at(incoming_size):
    """A 1000-byte cache (small budget 120) with 800 bytes in main, a cold
    100-byte b2 in small, and b3 of incoming_size inserted into it."""
    cache = S3FIFOCache(1000, enable_cache_row_key=0)
    for block in range(10, 19):  # 9 x 100, two hits each
        for _ in range(3):
            cache.access(s3fifo_sized_record(block, 100))
    cache.access(s3fifo_sized_record(1, 100))  # cold
    cache.access(s3fifo_sized_record(2, 100))  # promotes every m, evicts b1
    assert cache.small_used_size == 100 and cache.used_size == 1000
    cache.access(s3fifo_sized_record(3, incoming_size))
    return cache


def test_s3fifo_small_budget_boundary():
    print("Test S3-FIFO small budget boundary")
    # 100 + 20 = 120 is within the 12% budget: main pays (its oldest, b10).
    cache = s3fifo_small_at(20)
    assert "b10" not in cache.table and "b2" in cache.small
    # 100 + 21 = 121 is over it: small pays (b2).
    cache = s3fifo_small_at(21)
    assert "b2" not in cache.table and "b10" in cache.main
    print("Test S3-FIFO small budget boundary: Success")


def test_s3fifo_ghost_keeps_history_across_bulk_eviction():
    print("Test S3-FIFO ghost history across a bulk eviction")
    cache = S3FIFOCache(100, enable_cache_row_key=0)
    for block in range(200):  # victims b0..b99
        cache.access(s3fifo_record(block))
    assert len(cache.ghost_ring) == 100
    # One 50-byte insert evicts b100..b149. The count bound follows the
    # table, not the shrinking entry count, so b50..b149 stay remembered.
    cache.access(s3fifo_sized_record(1000, 50))
    assert len(cache.table) == 51 and len(cache.ghost_ring) == 100
    assert "b49" not in cache.ghost and "b50" in cache.ghost
    print("Test S3-FIFO ghost history across a bulk eviction: Success")


def test_s3fifo_ghost_readmission_releases_size():
    print("Test S3-FIFO ghost readmission releases size")
    cache = S3FIFOCache(1000, enable_cache_row_key=0)
    for block in range(2000, 2880):  # 880 one-byte entries, two hits each
        for _ in range(3):
            cache.access(s3fifo_record(block))
    for block in range(10):  # b1 promotes every r and evicts b0, and so on
        cache.access(s3fifo_sized_record(block, 100))
    assert len(cache.ghost_ring) == 9
    cache.access(s3fifo_sized_record(5, 100))  # readmitted to main
    assert "b5" in cache.main
    cache.access(s3fifo_sized_record(10, 100))  # evicts b9
    cache.access(s3fifo_sized_record(11, 100))  # evicts b10
    # 11 slots, b5's at size 0: 1000 bytes fit the bound, b0 is remembered.
    assert len(cache.ghost_ring) == 11 and cache.ghost_used_size == 1000
    cache.access(s3fifo_sized_record(0, 100))
    assert "b0" in cache.main
    print("Test S3-FIFO ghost readmission releases size: Success")


if __name__ == "__main__":
    test_hash_table()
    test_trace_cache()
    test_hyperbolic_compare_is_antisymmetric()
    test_gdsize_entry_repr()
    test_stats_timelines_use_integer_time_units()
    test_report_stats_timelines_include_last_record()
    test_report_stats_policy_timelines_include_last_record()
    test_s3fifo_cache()
    test_s3fifo_promotes_at_threshold()
    test_s3fifo_main_clock_eviction()
    test_s3fifo_ghost_bounded()
    test_s3fifo_ghost_stale_slots()
    test_s3fifo_ghost_size_bound()
    test_s3fifo_ghost_count_bound()
    test_s3fifo_ghost_count_bound_follows_whole_cache()
    test_s3fifo_ghost_count_bound_follows_cached_entries_at_table_limit()
    test_s3fifo_counter_saturates()
    test_s3fifo_main_first_and_readmit_budget()
    test_s3fifo_ghost_recheck_after_eviction()
    test_s3fifo_table_shrinks_when_insert_empties_cache()
    test_s3fifo_small_budget_boundary()
    test_s3fifo_ghost_keeps_history_across_bulk_eviction()
    test_s3fifo_ghost_readmission_releases_size()
    test_opt_cache()
    test_lru_cache(
        ThompsonSamplingCache(
            3, enable_cache_row_key=0, policies=[LRUPolicy()], cost_class_label=None
        ),
        custom_hashtable=True,
    )
    test_lru_cache(LRUCache(3, enable_cache_row_key=0), custom_hashtable=False)
    test_mru_cache()
    test_lfu_cache()
    test_hybrid(
        ThompsonSamplingCache(
            kSampleSize,
            enable_cache_row_key=1,
            policies=[LRUPolicy()],
            cost_class_label=None,
        )
    )
    test_hybrid(
        LinUCBCache(
            kSampleSize,
            enable_cache_row_key=1,
            policies=[LRUPolicy()],
            cost_class_label=None,
        )
    )
    for cache_type in [
        "ts",
        "opt",
        "arc",
        "s3fifo",
        "pylfu",
        "pymru",
        "trace",
        "pyhb",
        "lru",
        "pylru",
        "linucb",
        "gdsize",
        "pycctbbt",
        "pycctb",
        "pyccbt",
    ]:
        for enable_row_cache in [0, 1, 2]:
            cache_type_str = cache_type
            if cache_type != "opt" and cache_type != "trace":
                if enable_row_cache == 1:
                    cache_type_str += "_hybrid"
                elif enable_row_cache == 2:
                    cache_type_str += "_hybridn"
            test_mix(create_cache(cache_type_str, cache_size=100, downsample_size=1))
    test_end_to_end()
