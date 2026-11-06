// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

suite("test_dup_sink_tablet_shuffle") {
    // This is the switch whose child distribution request is being tested, including in cloud mode.
    sql "set enable_strict_consistency_dml = true"
    // The default VALUES fast planner bypasses Cascades entirely. Exercise the sink's property derivation here.
    sql "set enable_fast_analyze_into_values = false"
    sql "drop table if exists dup_shuffle_multi"
    sql """create table dup_shuffle_multi (k int, dt date not null, parent_tag_type varchar(32) not null,
        audience bitmap, tags array<string>) duplicate key(k)
        auto partition by list(dt, parent_tag_type) (
            partition p1 values in (('2026-08-01', 'brand')),
            partition p2 values in (('2026-08-01', 'shop')),
            partition p3 values in (('2026-08-02', 'brand')))
        distributed by hash(k) buckets 32 properties("replication_num"="1")"""
    sql """alter table dup_shuffle_multi add partition p4 values in (('2026-08-02', 'shop'))
        distributed by hash(k) buckets 16"""
    explain {
        sql """insert into dup_shuffle_multi(k, dt, parent_tag_type) values
            (1, '2026-08-01', 'brand'), (2, '2026-08-01', 'brand')"""
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql """insert into dup_shuffle_multi(k, dt, parent_tag_type) values
            (1, '2026-08-01', 'brand'), (2, '2026-08-01', 'shop')"""
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql """insert into dup_shuffle_multi(k, dt, parent_tag_type) values
            (1, '2026-08-02', 'shop'), (2, '2026-08-03', 'brand')"""
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql """insert into dup_shuffle_multi(k, dt, parent_tag_type) values
            (1, '2026-08-03', 'brand'), (2, '2026-08-03', 'brand')"""
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql """insert into dup_shuffle_multi(k, dt, parent_tag_type) values
            (1, '2026-08-03', 'brand'), (2, '2026-08-03', 'shop')"""
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    sql """insert into dup_shuffle_multi values
        (1, '2026-08-01', 'brand', to_bitmap(1), ['a', 'b']),
        (2, '2026-08-01', 'brand', to_bitmap(2), ['b'])"""
    sql """insert into dup_shuffle_multi values
        (3, '2026-08-03', 'brand', to_bitmap(3), ['c']),
        (4, '2026-08-03', 'shop', to_bitmap(4), ['d'])"""
    order_qt_multi "select k, dt, parent_tag_type, bitmap_to_string(audience), tags from dup_shuffle_multi"

    sql "drop table if exists dup_shuffle_auto"
    sql "drop table if exists dup_shuffle_list"
    sql "drop table if exists dup_shuffle_source"
    sql "drop table if exists dup_shuffle_63"
    sql "drop table if exists dup_shuffle_64"
    sql "drop table if exists dup_shuffle_range"
    sql "drop table if exists dup_shuffle_range_source"
    sql "drop table if exists dup_shuffle_auto_range"
    sql "drop table if exists dup_shuffle_random"
    sql "drop table if exists dup_shuffle_agg"
    sql "drop table if exists dup_shuffle_unique"
    sql """create table dup_shuffle_auto (k int, p int) duplicate key(k)
        auto partition by list(p) (partition p1 values in (1), partition p2 values in (2),
        partition p3 values in (3)) distributed by hash(k) buckets 32
        properties("replication_num"="1")"""
    sql """alter table dup_shuffle_auto add partition p4 values in (4)
        distributed by hash(k) buckets 16"""
    sql """create table dup_shuffle_list (k int, p int default '1') duplicate key(k)
        partition by list(p) (partition pg values in (1, 2), partition pn values in (NULL),
        partition pd) distributed by hash(k) buckets 32
        properties("replication_num"="1")"""
    sql """alter table dup_shuffle_list add partition p64 values in (64)
        distributed by hash(k) buckets 64"""
    sql """alter table dup_shuffle_list add temporary partition tp64 values in (9)
        distributed by hash(k) buckets 64"""
    sql "alter table dup_shuffle_list modify distribution distributed by hash(k) buckets 128"
    sql """create table dup_shuffle_source (k int, p int) duplicate key(k)
        distributed by hash(k) buckets 1 properties("replication_num"="1")"""
    sql "insert into dup_shuffle_source values (1, 1), (2, 2), (3, 1), (4, 2)"

    // EXPLAIN tests the actual property-derivation phase, where children are memo GroupPlans.
    explain {
        sql "insert into dup_shuffle_auto values (1, 1), (2, 4)"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_auto values (1, 1), (2, 2)"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_auto partition(p1, p4) select * from dup_shuffle_source"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_auto partition(p1, p2) select * from dup_shuffle_source"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    // Explicitly exercise missing statistics, independent of background auto-analyze timing.
    sql "set enable_stats = false"
    explain {
        sql "insert into dup_shuffle_auto select * from dup_shuffle_source"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    sql "set enable_stats = true"
    explain {
        sql "insert into dup_shuffle_auto select * from dup_shuffle_source where false"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_auto values (1, 5), (2, 5)"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_auto values (1, 5), (2, 6)"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    sql "insert into dup_shuffle_auto values (1, 1), (2, 4)"
    sql "insert into dup_shuffle_auto values (3, 1), (4, 2)"
    sql "insert into dup_shuffle_auto values (5, 5), (6, 6)"
    sql "insert into dup_shuffle_auto select * from dup_shuffle_source"
    sql "insert into dup_shuffle_auto select * from dup_shuffle_source where false"
    order_qt_auto "select * from dup_shuffle_auto"

    explain {
        sql "insert into dup_shuffle_list(p, k) values (1, 2), (2, 1)"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_list values (1, 8), (2, 9)"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_list values (1, NULL)"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_list values (1, NULL), (2, 1)"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_list values (1, 64)"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_list temporary partition(tp64) values (1, 9)"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_list(k) values (1), (2)"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    sql "insert into dup_shuffle_list(p, k) values (1, 2), (2, 1)"
    sql "insert into dup_shuffle_list values (3, 8), (4, 9), (5, NULL), (6, 64)"
    sql "insert into dup_shuffle_list(k) values (7)"
    sql "insert into dup_shuffle_list temporary partition(tp64) values (8, 9)"
    order_qt_list "select * from dup_shuffle_list"
    order_qt_temp "select * from dup_shuffle_list temporary partition(tp64)"
    test {
        sql "insert into dup_shuffle_list partition(pg) values (9, 64)"
        exception "Insert has filtered data"
    }

    // RANGE partitions: a constant key matches the range that contains it and uses that partition's actual
    // bucket count. A key outside every range is rejected at write time, so it must not be estimated.
    sql """create table dup_shuffle_range (k int, dt date) duplicate key(k)
        partition by range(dt) (partition p1 values less than ('2026-08-02'),
        partition p2 values less than ('2026-08-03'), partition p3 values less than ('2026-08-04'))
        distributed by hash(k) buckets 32 properties("replication_num"="1")"""
    sql """alter table dup_shuffle_range add partition p4 values less than ('2026-08-05')
        distributed by hash(k) buckets 64"""
    explain {
        sql "insert into dup_shuffle_range values (1, '2026-08-01')"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_range values (1, '2026-08-04')"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_range values (1, '2026-08-01'), (2, '2026-08-01')"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_range values (1, '2026-08-01'), (2, '2026-08-02')"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_range values (1, '2026-09-01')"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    sql "insert into dup_shuffle_range values (1, '2026-08-01'), (2, '2026-08-04')"
    order_qt_range "select * from dup_shuffle_range"

    // A predicate on the partition column pins the target partitions without any column statistics, so a
    // filtered insert-select no longer pays for a shuffle it does not need.
    sql """create table dup_shuffle_range_source (k int, dt date) duplicate key(k)
        partition by range(dt) (partition p1 values less than ('2026-08-02'),
        partition p2 values less than ('2026-08-03'), partition p3 values less than ('2026-08-04'),
        partition p4 values less than ('2026-08-05'))
        distributed by hash(k) buckets 1 properties("replication_num"="1")"""
    sql """insert into dup_shuffle_range_source values
        (1, '2026-08-01'), (2, '2026-08-02'), (3, '2026-08-03'), (4, '2026-08-04')"""
    explain {
        sql "insert into dup_shuffle_range select k, dt from dup_shuffle_range_source where dt = '2026-08-01'"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_range select k, dt from dup_shuffle_range_source where dt = '2026-08-04'"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql("insert into dup_shuffle_range select k, dt from dup_shuffle_range_source "
            + "where dt in ('2026-08-01', '2026-08-02')")
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql("insert into dup_shuffle_range select k, dt from dup_shuffle_range_source "
            + "where dt between '2026-08-01' and '2026-08-01'")
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    // A constant in the select list pins the partition for every row.
    explain {
        sql "insert into dup_shuffle_range select k, '2026-08-04' from dup_shuffle_source"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_range select k, '2026-08-01' from dup_shuffle_source"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    // The source partition pruning bounds the target even when the predicate is not a single comparison.
    explain {
        sql("insert into dup_shuffle_range select k, dt from dup_shuffle_range_source "
            + "where dt = '2026-08-01' or dt = '2026-08-02'")
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql("insert into dup_shuffle_range select k, dt from dup_shuffle_range_source "
            + "where dt = '2026-08-01' or dt = '2026-08-01'")
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    sql "insert into dup_shuffle_range select k, dt from dup_shuffle_range_source where dt = '2026-08-04'"
    sql "insert into dup_shuffle_range select k, '2026-08-01' from dup_shuffle_source"
    sql """insert into dup_shuffle_range select k, dt from dup_shuffle_range_source
        where dt = '2026-08-01' or dt = '2026-08-02'"""
    order_qt_range_derived "select * from dup_shuffle_range order by k, dt"

    // AUTO RANGE with date_trunc: the constant is truncated before matching, so a whole day is one partition.
    sql """create table dup_shuffle_auto_range (k int, dt datetime not null) duplicate key(k)
        auto partition by range(date_trunc(dt, 'day')) () distributed by hash(k) buckets 32
        properties("replication_num"="1")"""
    explain {
        sql "insert into dup_shuffle_auto_range values (1, '2026-08-01 01:00:00'), (2, '2026-08-01 23:59:59')"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_auto_range values (1, '2026-08-01 01:00:00'), (2, '2026-08-02 00:00:00')"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    sql "insert into dup_shuffle_auto_range values (1, '2026-08-01 01:00:00'), (2, '2026-08-01 23:59:59')"
    sql "insert into dup_shuffle_auto_range values (3, '2026-08-02 05:00:00')"
    // The partitions created above are matched by their ranges, so the same day is still one partition.
    explain {
        sql "insert into dup_shuffle_auto_range values (4, '2026-08-01 05:00:00'), (5, '2026-08-01 06:00:00')"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_auto_range values (4, '2026-08-01 05:00:00'), (5, '2026-08-02 06:00:00')"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    order_qt_auto_range "select * from dup_shuffle_auto_range"

    // Collect real source statistics before the optimizer runs (rather than injecting them after planning).
    sql "analyze table dup_shuffle_source with sync"
    explain {
        sql "insert into dup_shuffle_auto select * from dup_shuffle_source"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    sql "insert into dup_shuffle_auto select * from dup_shuffle_source"
    order_qt_analyzed "select * from dup_shuffle_auto"

    sql """create table dup_shuffle_63 (k int, v int) duplicate key(k)
        distributed by hash(k) buckets 63 properties("replication_num"="1")"""
    sql """create table dup_shuffle_64 (k int, v int) duplicate key(k)
        distributed by hash(k) buckets 64 properties("replication_num"="1")"""
    sql """create table dup_shuffle_random (k int, v int) duplicate key(k)
        distributed by random buckets 64 properties("replication_num"="1")"""
    sql """create table dup_shuffle_agg (k int, v int sum) aggregate key(k)
        distributed by hash(k) buckets 4 properties("replication_num"="1")"""
    sql """create table dup_shuffle_unique (k int, v int) unique key(k)
        distributed by hash(k) buckets 4 properties("replication_num"="1")"""
    sql "set enable_strict_consistency_dml = false"
    explain {
        sql "insert into dup_shuffle_64 select * from dup_shuffle_source"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_agg select * from dup_shuffle_source"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_unique select * from dup_shuffle_source"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    sql "set enable_strict_consistency_dml = true"
    explain {
        sql "insert into dup_shuffle_63 select * from dup_shuffle_source"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_64 select * from dup_shuffle_source"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_random select * from dup_shuffle_source"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_agg select * from dup_shuffle_source"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    explain {
        sql "insert into dup_shuffle_unique select * from dup_shuffle_source"
        contains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    sql "insert into dup_shuffle_63 select * from dup_shuffle_source"
    sql "insert into dup_shuffle_64 select * from dup_shuffle_source"
    sql "insert into dup_shuffle_random select * from dup_shuffle_source"
    sql "insert into dup_shuffle_agg select * from dup_shuffle_source"
    sql "insert into dup_shuffle_unique select * from dup_shuffle_source"
    order_qt_63 "select * from dup_shuffle_63"
    order_qt_64 "select * from dup_shuffle_64"
    order_qt_random "select * from dup_shuffle_random"
    order_qt_agg "select * from dup_shuffle_agg"
    order_qt_unique "select * from dup_shuffle_unique"

    // Preserve the separate VALUES fast path: it has no optional tablet-ID exchange, even at 64 buckets.
    sql "set enable_fast_analyze_into_values = true"
    explain {
        sql "insert into dup_shuffle_64 values (100, 100), (101, 101)"
        notContains "OLAP_TABLE_SINK_HASH_PARTITIONED"
    }
    sql "insert into dup_shuffle_64 values (100, 100), (101, 101)"
    order_qt_fast_values "select * from dup_shuffle_64"
}
