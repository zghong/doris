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

package org.apache.doris.nereids.trees.plans;

import org.apache.doris.analysis.ExplainOptions;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.memo.GroupId;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.properties.RequestPropertyDeriver;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalDistribute;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapTableSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class ExplainInsertCommandTest extends TestWithFeService {
    private final NereidsParser parser = new NereidsParser();

    @Override
    public void runBeforeAll() throws Exception {
        createDatabase("test");
        connectContext.setDatabase("test");
        createTable("create table t1 (\n"
                + "    k1 int,\n"
                + "    k2 int,\n"
                + "    v1 int,\n"
                + "    v2 int\n"
                + ")\n"
                + "duplicate key(k1, k2)\n"
                + "distributed by hash(k1) buckets 4\n"
                + "properties(\n"
                + "    \"replication_num\"=\"1\"\n"
                + ")");
        createTable("create table non_partition_target_63 (\n"
                + "    k1 int,\n"
                + "    v1 int\n"
                + ")\n"
                + "duplicate key(k1)\n"
                + "distributed by hash(k1) buckets 63\n"
                + "properties(\"replication_num\"=\"1\")");
        createTable("create table non_partition_target_64 (\n"
                + "    k1 int,\n"
                + "    v1 int\n"
                + ")\n"
                + "duplicate key(k1)\n"
                + "distributed by hash(k1) buckets 64\n"
                + "properties(\"replication_num\"=\"1\")");

        createTable("create table t2 (\n"
                + "    k1 int,\n"
                + "    k2 int,\n"
                + "    v1 int,\n"
                + "    v2 int\n"
                + ")\n"
                + "unique key(k1, k2)\n"
                + "distributed by hash(k1) buckets 4\n"
                + "properties(\n"
                + "    \"replication_num\"=\"1\"\n"
                + ")");
        createTable("create table row_ttl_dup (\n"
                + "    k int,\n"
                + "    event_time datetimev2(6),\n"
                + "    v int\n"
                + ")\n"
                + "duplicate key(k)\n"
                + "distributed by hash(k) buckets 1\n"
                + "properties(\n"
                + "    \"replication_num\"=\"1\",\n"
                + "    \"function_column.enable_row_ttl\"=\"true\",\n"
                + "    \"function_column.ttl_col\"=\"event_time\",\n"
                + "    \"function_column.ttl\"=\"1 day\",\n"
                + "    \"function_column.ttl_time_zone\"=\"+08:00\"\n"
                + ")");
        createTable("create table src (\n"
                + "    k1 int,\n"
                + "    k2 int,\n"
                + "    v1 int,\n"
                + "    v2 int\n"
                + ")\n"
                + "duplicate key(k1, k2)\n"
                + "distributed by hash(k1) buckets 4\n"
                + "properties(\n"
                + "    \"replication_num\"=\"1\"\n"
                + ")");

        createTable("create table partition_source (\n"
                + "    k1 int,\n"
                + "    dt date\n"
                + ")\n"
                + "duplicate key(k1)\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties(\"replication_num\"=\"1\")");

        createTable("create table auto_partition_target (\n"
                + "    k1 int,\n"
                + "    dt date\n"
                + ")\n"
                + "duplicate key(k1)\n"
                + "auto partition by list(dt) (\n"
                + "    partition p1 values in ('2026-08-01'),\n"
                + "    partition p2 values in ('2026-08-02'),\n"
                + "    partition p3 values in ('2026-08-03')\n"
                + ")\n"
                + "distributed by hash(k1) buckets 32\n"
                + "properties(\"replication_num\"=\"1\")");
        executeSql("alter table auto_partition_target add partition p4 values in ('2026-08-04') "
                + "distributed by hash(k1) buckets 16");

        createTable("create table partition_target (\n"
                + "    k1 int,\n"
                + "    dt date\n"
                + ")\n"
                + "duplicate key(k1)\n"
                + "partition by list(dt) (\n"
                + "    partition p1 values in ('2026-08-01'),\n"
                + "    partition p2 values in ('2026-08-02'),\n"
                + "    partition p3 values in ('2026-08-03')\n"
                + ")\n"
                + "distributed by hash(k1) buckets 32\n"
                + "properties(\"replication_num\"=\"1\")");
        executeSql("alter table partition_target add partition p4 values in ('2026-08-04') "
                + "distributed by hash(k1) buckets 16");

        createTable("create table list_metadata_target (k1 int, p int default '1') duplicate key(k1) "
                + "partition by list(p) (partition pgroup values in (1, 2), partition pn values in (NULL), "
                + "partition pd) distributed by hash(k1) buckets 32 "
                + "properties(\"replication_num\"=\"1\")");
        executeSql("alter table list_metadata_target add partition p64 values in (64) "
                + "distributed by hash(k1) buckets 64");
        executeSql("alter table list_metadata_target add temporary partition tp64 values in (9) "
                + "distributed by hash(k1) buckets 64");
        executeSql("alter table list_metadata_target modify distribution distributed by hash(k1) buckets 128");

        createTable("create table auto_range_target (k1 int, dt datetime not null) duplicate key(k1) "
                + "auto partition by range(date_trunc(dt, 'day')) () distributed by hash(k1) buckets 64 "
                + "properties(\"replication_num\"=\"1\")");

        createTable("create table auto_range_target_32 (k1 int, dt datetime not null) duplicate key(k1) "
                + "auto partition by range(date_trunc(dt, 'day')) () distributed by hash(k1) buckets 32 "
                + "properties(\"replication_num\"=\"1\")");

        createTable("create table range_target (k1 int, dt date) duplicate key(k1) "
                + "partition by range(dt) (partition p1 values less than ('2026-08-02'), "
                + "partition p2 values less than ('2026-08-03'), "
                + "partition p3 values less than ('2026-08-04')) "
                + "distributed by hash(k1) buckets 32 properties(\"replication_num\"=\"1\")");
        executeSql("alter table range_target add partition p4 values less than ('2026-08-05') "
                + "distributed by hash(k1) buckets 64");

        // An integer range partition target, so min/max statistics can bound the partition range.
        createTable("create table int_range_target (k1 int, p int) duplicate key(k1) "
                + "partition by range(p) (partition p1 values less than (10), "
                + "partition p2 values less than (20), partition p3 values less than (30)) "
                + "distributed by hash(k1) buckets 32 properties(\"replication_num\"=\"1\")");
        createTable("create table int_source (k1 int, p int) duplicate key(k1) "
                + "distributed by hash(k1) buckets 1 properties(\"replication_num\"=\"1\")");

        createTable("create table agg_have_dup_base(\n"
                + "    k1 int null,\n"
                + "    k2 int not null,\n"
                + "    k3 bigint null,\n"
                + "    k4 varchar(100) null\n"
                + "    )\n"
                + "duplicate key (k1,k2,k3)\n"
                + "distributed BY hash(k1) buckets 3\n"
                + "properties(\"replication_num\" = \"1\")");

        createMv("create materialized view k12s3m as select k1 as a1,sum(k2) as a2,max(k2) as a3 from agg_have_dup_base group by k1");
        createMv("create materialized view mv3 as select k1 as a4, k2 + k3 as a5 from agg_have_dup_base group by k1, k2 + k3");
    }

    @Test
    public void testInsertIntoDuplicateKeyTable() throws Exception {
        String sql = "explain insert into t1 select * from src";
        Assertions.assertEquals(4, getOutputFragment(sql).getOutputExprs().size());

    }

    @Test
    public void testInsertIntoUniqueKeyTable() throws Exception {
        String sql = "explain insert into t2 select * from src";
        Assertions.assertEquals(6, getOutputFragment(sql).getOutputExprs().size());

    }

    @Test
    public void testInsertIntoSomeColumns() throws Exception {
        String sql = "explain insert into t1 (v1, v2) select v1 + 1, v2 + 4 from src";
        Assertions.assertEquals(4, getOutputFragment(sql).getOutputExprs().size());
    }

    @Test
    public void testInsertIntoValues() throws Exception {
        String sql = "explain insert into t1 values(1, 1, 1, 1), (2, 2, 2, 2), (3, 3, 3, 3)";
        Assertions.assertEquals(4, getOutputFragment(sql).getOutputExprs().size());
        sql = "explain insert into t2 values(1, 1, 1, 1), (2, 2, 2, 2), (3, 3, 3, 3)";
        Assertions.assertEquals(6, getOutputFragment(sql).getOutputExprs().size());
        sql = "explain insert into agg_have_dup_base values(-4, -4, -4, 'd')";
        Assertions.assertEquals(9, getOutputFragment(sql).getOutputExprs().size());
    }

    @Test
    public void testDuplicateKeyShuffleUsesTargetPartitions() throws Exception {
        // Unpartitioned tables have one exact target partition, so preserve the 64-tablet threshold boundary.
        Assertions.assertSame(PhysicalProperties.ANY,
                getOlapTableSink("explain insert into non_partition_target_63 select 1, 1")
                        .getRequirePhysicalProperties());
        Assertions.assertSame(PhysicalProperties.TABLET_ID_SHUFFLE,
                getOlapTableSink("explain insert into non_partition_target_64 select 1, 1")
                        .getRequirePhysicalProperties());

        // Statically derivable single-row and VALUES inputs use only the partitions reached by their constants.
        Assertions.assertSame(PhysicalProperties.ANY,
                getOlapTableSink("explain insert into auto_partition_target "
                        + "select 1, '2026-08-01'").getRequirePhysicalProperties());
        PhysicalOlapTableSink<?> valuesSink = getOlapTableSink("explain insert into auto_partition_target values "
                + "(1, '2026-08-01'), (2, '2026-08-02')");
        Assertions.assertSame(PhysicalProperties.TABLET_ID_SHUFFLE,
                valuesSink.getRequirePhysicalProperties());
        Assertions.assertSame(PhysicalProperties.ANY,
                getOlapTableSink("explain insert into auto_partition_target values "
                        + "(1, '2026-08-01'), (2, '2026-08-04')").getRequirePhysicalProperties());

        // Explicit partitions are exact and use each partition's actual bucket count.
        Assertions.assertSame(PhysicalProperties.ANY,
                getOlapTableSink("explain insert into auto_partition_target partition(p1) "
                        + "select 1, '2026-08-01'").getRequirePhysicalProperties());
        Assertions.assertSame(PhysicalProperties.TABLET_ID_SHUFFLE,
                getOlapTableSink("explain insert into auto_partition_target partition(p1, p2) "
                        + "select 1, '2026-08-01'").getRequirePhysicalProperties());
        Assertions.assertSame(PhysicalProperties.ANY,
                getOlapTableSink("explain insert into partition_target "
                        + "select 1, '2026-08-01'").getRequirePhysicalProperties());

        // Unknown source statistics do not force the optional DUP shuffle. Statistics-driven requests are tested
        // in the memo below, not by changing statistics after optimization (which may already fold empty scans).
        Assertions.assertSame(PhysicalProperties.ANY, getOlapTableSink(
                "explain insert into partition_target select * from partition_source").getRequirePhysicalProperties());
        Assertions.assertSame(PhysicalProperties.ANY,
                getOlapTableSink("explain insert into partition_target partition(p1, p4) "
                        + "select 1, '2026-08-01'").getRequirePhysicalProperties());
    }

    @Test
    public void testDuplicateKeyShuffleInOptimizedPlan() throws Exception {
        // Inspect the chosen exchange, not a second property request after optimization. In the memo the sink
        // child is a GroupPlan, and using only physical constant relations would miss actual LIST bucket counts.
        assertTabletShuffle(false, "insert into auto_partition_target values (1, '2026-08-01'), (2, '2026-08-04')");
        assertTabletShuffle(true, "insert into auto_partition_target values (1, '2026-08-01'), (2, '2026-08-02')");
        assertTabletShuffle(false, "insert into auto_partition_target values (1, '2026-09-01'), (2, '2026-09-01')");
        assertTabletShuffle(true, "insert into auto_partition_target values (1, '2026-09-01'), (2, '2026-09-02')");
        assertTabletShuffle(false, "insert into partition_target partition(p1, p1) values (1, '2026-08-01')");
        assertTabletShuffle(false, "insert into partition_target select * from partition_source");
        assertTabletShuffle(false, "insert into partition_target select * from partition_source where false");
        assertTabletShuffle(false, "insert into non_partition_target_63 select 1, 1");
        assertTabletShuffle(true, "insert into non_partition_target_64 select 1, 1");
        assertTabletShuffle(true, "insert into t2 select 1, 2, 3, 4");
    }

    @Test
    public void testDuplicateKeyDateTruncRangePartition() throws Exception {
        // date_trunc(dt, 'day') is folded on the constant value, so values in the same day target one new
        // partition while values in different days target two. The 32-bucket table separates those cases.
        assertTabletShuffle(false, "insert into auto_range_target_32 values "
                + "(1, '2026-08-01 01:00:00'), (2, '2026-08-01 23:59:59')");
        assertTabletShuffle(true, "insert into auto_range_target_32 values "
                + "(1, '2026-08-01 01:00:00'), (2, '2026-08-02 00:00:00')");
        assertTabletShuffle(false, "insert into auto_range_target_32 select 1, '2026-08-01 01:00:00'");
        // The 64-bucket table reaches the threshold with a single new partition.
        assertTabletShuffle(true, "insert into auto_range_target values "
                + "(1, '2026-08-01 01:00:00'), (2, '2026-08-01 02:00:00')");
        // A non-constant partition value cannot be folded, so the estimate stays unknown.
        assertTabletShuffle(false, "insert into auto_range_target_32 select k1, dt from partition_source");
    }

    @Test
    public void testDuplicateKeyRangePartitionMetadata() throws Exception {
        // A constant key matches the range that contains it and uses that partition's actual bucket count.
        assertTabletShuffle(false, "insert into range_target values (1, '2026-08-01')");
        assertTabletShuffle(true, "insert into range_target values (1, '2026-08-04')");
        assertTabletShuffle(false, "insert into range_target values (1, '2026-08-01'), (2, '2026-08-01')");
        assertTabletShuffle(true, "insert into range_target values (1, '2026-08-01'), (2, '2026-08-02')");
        // A key outside every range is rejected when the row is written, so it must not be estimated.
        assertTabletShuffle(false, "insert into range_target values (1, '2026-09-01')");
        // FE range matching does not model NULL, which the BE routes to the first partition.
        assertTabletShuffle(false, "insert into range_target values (1, NULL)");
        // A non-constant partition value falls back to statistics, which are unavailable here.
        assertTabletShuffle(false, "insert into range_target select * from partition_source");
    }

    @Test
    public void testDuplicateKeyEmptyInputSkipsExplicitPartitions() throws Exception {
        // An empty input writes nothing, so an explicit partition clause must not request a shuffle for it.
        assertTabletShuffle(false, "insert into auto_partition_target partition(p1, p2) "
                + "select * from partition_source where false");
        // The same clause does request the shuffle once the input is not empty.
        assertTabletShuffle(true, "insert into auto_partition_target partition(p1, p2) values (1, '2026-08-01')");
    }

    @Test
    public void testDuplicateKeyListMetadataAndSlotMapping() throws Exception {
        // The default was changed to 128 but old partitions retain their own bucket counts. Distinct values in
        // pgroup/default must not count those partitions twice, and temporary partitions must not match implicitly.
        assertTabletShuffle(false, "insert into list_metadata_target values (1, 1), (2, 2), (3, 1)");
        assertTabletShuffle(false, "insert into list_metadata_target values (1, 8), (2, 9)");
        assertTabletShuffle(false, "insert into list_metadata_target values (1, NULL)");
        assertTabletShuffle(true, "insert into list_metadata_target values (1, NULL), (2, 1)");
        assertTabletShuffle(true, "insert into list_metadata_target values (1, 64)");
        assertTabletShuffle(true, "insert into list_metadata_target temporary partition(tp64) values (1, 9)");
        assertTabletShuffle(false, "insert into list_metadata_target partition(pgroup) values (1, 1)");
        assertTabletShuffle(false, "insert into list_metadata_target(p, k1) values (2, 1), (1, 2)");
        assertTabletShuffle(false, "insert into list_metadata_target(k1) values (1), (2)");
        assertTabletShuffle(false, "insert into list_metadata_target select 1 + 1, cast('1' as int)");
        assertTabletShuffle(false, "insert into list_metadata_target select k1, k1 from partition_source");
    }

    @Test
    public void testDuplicateKeyStatisticsAtPropertyDerivation() throws Exception {
        PhysicalOlapTableSink<?> sink = getOlapTableSink(
                "explain insert into partition_target select * from partition_source");
        // Deliberately reorder child output. Sink output ExprIds, rather than target column ordinals, identify dt.
        LogicalProject<?> input = new LogicalProject<>(ImmutableList.of(
                sink.child().getOutput().get(1), sink.child().getOutput().get(0)), sink.child());
        Group group = new Group(GroupId.createGenerator().getNextId(), new GroupExpression(input),
                input.getLogicalProperties());
        PhysicalOlapTableSink<?> memoSink = (PhysicalOlapTableSink<?>) sink.withChildren(
                ImmutableList.of(new GroupPlan(group)));
        GroupExpression sinkExpression = new GroupExpression(memoSink, ImmutableList.of(group));
        new Group(GroupId.createGenerator().getNextId(), sinkExpression, memoSink.getLogicalProperties());
        Expression partitionSlot = input.getOutput().get(0);

        for (double rowCount : new double[] {0, 1, -1, Double.NaN, Double.POSITIVE_INFINITY}) {
            // True singleton and an unknown count clamped to one are intentionally indistinguishable here.
            group.setStatistics(new Statistics(rowCount, ImmutableMap.of(partitionSlot,
                    new ColumnStatisticBuilder(100).setNdv(2).setNumNulls(0).build())));
            assertMemoSinkProperty(PhysicalProperties.ANY, sinkExpression);
        }
        for (double ndv : new double[] {-1, Double.NaN, Double.POSITIVE_INFINITY}) {
            group.setStatistics(new Statistics(100, ImmutableMap.of(partitionSlot,
                    new ColumnStatisticBuilder(100).setNdv(ndv).setNumNulls(0).build())));
            assertMemoSinkProperty(PhysicalProperties.ANY, sinkExpression);
        }
        for (double nulls : new double[] {-1, Double.NaN, Double.POSITIVE_INFINITY}) {
            group.setStatistics(new Statistics(100, ImmutableMap.of(partitionSlot,
                    new ColumnStatisticBuilder(100).setNdv(2).setNumNulls(nulls).build())));
            assertMemoSinkProperty(PhysicalProperties.ANY, sinkExpression);
        }
        group.setStatistics(null);
        assertMemoSinkProperty(PhysicalProperties.ANY, sinkExpression);
        group.setStatistics(new Statistics(100, ImmutableMap.of(partitionSlot, ColumnStatistic.UNKNOWN)));
        assertMemoSinkProperty(PhysicalProperties.ANY, sinkExpression);
        group.setStatistics(new Statistics(100, ImmutableMap.of()));
        assertMemoSinkProperty(PhysicalProperties.ANY, sinkExpression);
        group.setStatistics(new Statistics(100, ImmutableMap.of(partitionSlot,
                new ColumnStatisticBuilder(100).setNdv(1).setNumNulls(0).build())));
        assertMemoSinkProperty(PhysicalProperties.ANY, sinkExpression);
        group.setStatistics(new Statistics(100, ImmutableMap.of(partitionSlot,
                new ColumnStatisticBuilder(100).setNdv(1).setNumNulls(1).build())));
        assertMemoSinkProperty(PhysicalProperties.TABLET_ID_SHUFFLE, sinkExpression);
        group.setStatistics(new Statistics(100, ImmutableMap.of(partitionSlot,
                new ColumnStatisticBuilder(100).setNdv(2).setNumNulls(0).build())));
        assertMemoSinkProperty(PhysicalProperties.TABLET_ID_SHUFFLE, sinkExpression);
    }

    @Test
    public void testDuplicateKeyPredicateAtPropertyDerivation() throws Exception {
        // The empty source is folded away before optimization, so attach the predicate to the memo group directly
        // and request the property the way the optimizer does.
        String insertSql = "insert into range_target select k1, dt from partition_source";
        Slot dt = getOlapTableSink("explain " + insertSql).child().getOutput().get(1);
        // p1 holds 32 buckets, so a single value stays below the threshold.
        assertMemoSinkPropertyWithPredicate(PhysicalProperties.ANY, insertSql,
                new EqualTo(dt, new DateV2Literal(2026, 8, 1)));
        // p4 holds 64 buckets, so the same shape reaches the threshold.
        assertMemoSinkPropertyWithPredicate(PhysicalProperties.TABLET_ID_SHUFFLE, insertSql,
                new EqualTo(dt, new DateV2Literal(2026, 8, 4)));
        // Distinct values count each matched partition once, using that partition's actual bucket count.
        assertMemoSinkPropertyWithPredicate(PhysicalProperties.TABLET_ID_SHUFFLE, insertSql,
                new InPredicate(dt, ImmutableList.of(new DateV2Literal(2026, 8, 1), new DateV2Literal(2026, 8, 2))));
        assertMemoSinkPropertyWithPredicate(PhysicalProperties.ANY, insertSql,
                new InPredicate(dt, ImmutableList.of(new DateV2Literal(2026, 8, 1), new DateV2Literal(2026, 8, 1))));
        // A range predicate counts every partition the range overlaps. A strict bound is widened to the
        // inclusive value it implies, so dt < '2026-08-02' also reaches the partition that starts there.
        assertMemoSinkPropertyWithPredicate(PhysicalProperties.TABLET_ID_SHUFFLE, insertSql,
                new GreaterThanEqual(dt, new DateV2Literal(2026, 8, 4)));
        assertMemoSinkPropertyWithPredicate(PhysicalProperties.TABLET_ID_SHUFFLE, insertSql,
                new LessThan(dt, new DateV2Literal(2026, 8, 2)));
        assertMemoSinkPropertyWithPredicate(PhysicalProperties.ANY, insertSql,
                new LessThan(dt, new DateV2Literal(2026, 8, 1)));
        // A value outside every range is rejected when the row is written, so it must not be estimated.
        assertMemoSinkPropertyWithPredicate(PhysicalProperties.ANY, insertSql,
                new EqualTo(dt, new DateV2Literal(2026, 9, 1)));
        // A predicate on another column does not bound the partition column.
        assertMemoSinkPropertyWithPredicate(PhysicalProperties.ANY, insertSql,
                new EqualTo(getOlapTableSink("explain " + insertSql).child().getOutput().get(0),
                        new IntegerLiteral(1)));
    }

    private void assertMemoSinkPropertyWithPredicate(PhysicalProperties expected, String insertSql,
            Expression predicate) throws Exception {
        PhysicalOlapTableSink<?> sink = getOlapTableSink("explain " + insertSql);
        LogicalFilter<?> input = new LogicalFilter<>(ImmutableSet.of(predicate), sink.child());
        Group group = new Group(GroupId.createGenerator().getNextId(), new GroupExpression(input),
                input.getLogicalProperties());
        PhysicalOlapTableSink<?> memoSink = (PhysicalOlapTableSink<?>) sink.withChildren(
                ImmutableList.of(new GroupPlan(group)));
        GroupExpression sinkExpression = new GroupExpression(memoSink, ImmutableList.of(group));
        new Group(GroupId.createGenerator().getNextId(), sinkExpression, memoSink.getLogicalProperties());
        assertMemoSinkProperty(expected, sinkExpression);
    }

    @Test
    public void testDuplicateKeyStatisticsRangeAtPropertyDerivation() throws Exception {
        PhysicalOlapTableSink<?> sink = getOlapTableSink(
                "explain insert into int_range_target select k1, p from int_source");
        // Keep the child output order: the partition column p is the second sink output.
        LogicalProject<?> input = new LogicalProject<>(
                ImmutableList.<NamedExpression>builder().addAll(sink.child().getOutput()).build(), sink.child());
        Group group = new Group(GroupId.createGenerator().getNextId(), new GroupExpression(input),
                input.getLogicalProperties());
        PhysicalOlapTableSink<?> memoSink = (PhysicalOlapTableSink<?>) sink.withChildren(
                ImmutableList.of(new GroupPlan(group)));
        GroupExpression sinkExpression = new GroupExpression(memoSink, ImmutableList.of(group));
        new Group(GroupId.createGenerator().getNextId(), sinkExpression, memoSink.getLogicalProperties());
        Expression partitionSlot = input.getOutput().get(1);

        // The min/max range covers two of the three partitions, whose bucket counts add up to the threshold.
        group.setStatistics(new Statistics(100, ImmutableMap.of(partitionSlot,
                new ColumnStatisticBuilder(100).setNdv(100).setNumNulls(0)
                        .setMinExpr(new IntLiteral(1)).setMaxExpr(new IntLiteral(15)).build())));
        assertMemoSinkProperty(PhysicalProperties.TABLET_ID_SHUFFLE, sinkExpression);
        // A range inside one partition stays below the threshold.
        group.setStatistics(new Statistics(100, ImmutableMap.of(partitionSlot,
                new ColumnStatisticBuilder(100).setNdv(100).setNumNulls(0)
                        .setMinExpr(new IntLiteral(1)).setMaxExpr(new IntLiteral(5)).build())));
        assertMemoSinkProperty(PhysicalProperties.ANY, sinkExpression);
        // Without min/max the NDV heuristic still decides.
        group.setStatistics(new Statistics(100, ImmutableMap.of(partitionSlot,
                new ColumnStatisticBuilder(100).setNdv(3).setNumNulls(0).build())));
        assertMemoSinkProperty(PhysicalProperties.TABLET_ID_SHUFFLE, sinkExpression);
    }

    private void assertMemoSinkProperty(PhysicalProperties expected, GroupExpression sinkExpression) {
        List<List<PhysicalProperties>> properties = new RequestPropertyDeriver(connectContext, PhysicalProperties.ANY)
                .getRequestChildrenPropertyList(sinkExpression);
        Assertions.assertEquals(ImmutableList.of(ImmutableList.of(expected)), properties);
    }

    private void assertTabletShuffle(boolean expected, String sql) throws Exception {
        PhysicalOlapTableSink<?> sink = getOlapTableSink("explain " + sql);
        Assertions.assertEquals(expected, sink.anyMatch(plan -> plan instanceof PhysicalDistribute
                && ((PhysicalDistribute<?>) plan).getDistributionSpec().equals(
                        PhysicalProperties.TABLET_ID_SHUFFLE.getDistributionSpec())), sink.treeString());
    }

    @Test
    public void testInsertIntoRowTtlTable() throws Exception {
        String sql = "explain insert into row_ttl_dup(k, event_time, v) values"
                + "(1, now(6) - interval 2 day, 10),"
                + "(2, null, 20),"
                + "(3, now(6), 30)";
        Assertions.assertEquals(4, getOutputFragment(sql).getOutputExprs().size());
    }

    @Test
    public void testRowTtlRejectsPartialColumnInsertBeforeBindingDefaults() throws Exception {
        createTable("create table row_ttl_partial_source (k int, "
                + "event_time datetimev2(6) default '2099-01-01', v int) unique key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', "
                + "'enable_unique_key_merge_on_write'='true', 'function_column.enable_row_ttl'='true', "
                + "'function_column.ttl_col'='event_time', 'function_column.ttl'='0', "
                + "'function_column.ttl_time_zone'='+00:00')");
        createTable("create table row_ttl_partial_direct (k int, v int) unique key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', "
                + "'enable_unique_key_merge_on_write'='true', 'function_column.enable_row_ttl'='true')");
        boolean previous = connectContext.getSessionVariable().isEnableUniqueKeyPartialUpdate();
        connectContext.getSessionVariable().setEnableUniqueKeyPartialUpdate(true);
        try {
            for (String insert : new String[] {
                    "row_ttl_partial_source(k,v) values(1,2)",
                    "row_ttl_partial_source(k,event_time) values(1,'2099-01-01')",
                    "row_ttl_partial_source(k,v) select 1,2",
                    "row_ttl_partial_direct(k,v) values(1,2)",
                    "row_ttl_partial_direct(k,__DORIS_TTL_COL__) values(1,4102444800000000)"}) {
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> getOutputFragment("explain insert into " + insert));
                Assertions.assertTrue(error.getMessage().contains(
                        "Partial update is not supported on tables with row TTL"), error.getMessage());
            }
            // The session setting must not reject an actual full write.
            Assertions.assertDoesNotThrow(() -> getOutputFragment(
                    "explain insert into row_ttl_partial_source values(1,'2099-01-01',2)"));
            Assertions.assertDoesNotThrow(() -> getOutputFragment(
                    "explain insert into row_ttl_partial_direct values(1,2)"));
            connectContext.getSessionVariable().setEnableUniqueKeyPartialUpdate(false);
            Assertions.assertDoesNotThrow(() -> getOutputFragment(
                    "explain insert into row_ttl_partial_source(k,v) values(1,2)"));
        } finally {
            connectContext.getSessionVariable().setEnableUniqueKeyPartialUpdate(previous);
        }
    }

    @Test
    public void testInsertDirectRowTtlExpressions() throws Exception {
        createTable("create table row_ttl_direct_insert (k int, v int) duplicate key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', "
                + "'function_column.enable_row_ttl'='true')");
        String target = "explain insert into row_ttl_direct_insert(k, v, __DORIS_TTL_COL__) ";
        for (String expiration : new String[] {"NULL", "DEFAULT", "9223372036854775807",
                "cast('2039-01-01' as date)", "cast('2039-01-01 00:00:00.123456' as datetime(6))",
                "cast('2039-01-01 00:00:00.123456+08:00' as timestamptz(6))"}) {
            Assertions.assertEquals(3, getOutputFragment(target + "values(1, 2, " + expiration + ")")
                    .getOutputExprs().size(), expiration);
        }
        Assertions.assertEquals(3, getOutputFragment(target + "values "
                + "(1, 2, cast('2039-01-01' as date)), (2, 3, 9223372036854775807), (3, 4, NULL)")
                .getOutputExprs().size());
        Assertions.assertEquals(3, getOutputFragment(target
                + "select k1, k2, cast('2039-01-01' as datetime(6)) from src").getOutputExprs().size());
        Assertions.assertEquals(3, getOutputFragment("explain insert into row_ttl_direct_insert values(1, 2)")
                .getOutputExprs().size());
    }

    @Test
    public void testAnalysisException() {
        String sql = "explain insert into t1(v1, v2) select k2 * 2, v1 + 1, v2 + 4 from src";
        Assertions.assertThrows(AnalysisException.class, () -> getOutputFragment(sql));
    }

    @Test
    public void testWithMV() throws Exception {
        String sql = "explain insert into agg_have_dup_base select -4, -4, -4, 'd'";
        Assertions.assertEquals(9, getOutputFragment(sql).getOutputExprs().size());
        sql = "explain insert into agg_have_dup_base select -4, k2, -4, 'd' from agg_have_dup_base";
        Assertions.assertEquals(9, getOutputFragment(sql).getOutputExprs().size());
    }

    @Test
    public void explainNone() throws Exception {
        String sql = "explain insert into agg_have_dup_base select -4, -4, -4, 'd'";
        connectContext.getSessionVariable().enableExplainNone = false;
        StmtExecutor sqlStmtExecutor = getSqlStmtExecutor(sql);
        String explainString = sqlStmtExecutor.planner()
                .getExplainString(new ExplainOptions(ExplainLevel.VERBOSE, false));
        Assertions.assertNotEquals("", explainString);

        connectContext.getSessionVariable().enableExplainNone = true;
        sqlStmtExecutor = getSqlStmtExecutor(sql);
        explainString = sqlStmtExecutor.planner()
                .getExplainString(new ExplainOptions(ExplainLevel.VERBOSE, false));
        Assertions.assertEquals("", explainString);
    }

    private PhysicalOlapTableSink<?> getOlapTableSink(String sql) throws Exception {
        StatementScopeIdGenerator.clear();
        StatementContext statementContext = MemoTestUtils.createStatementContext(connectContext, sql);
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        LogicalPlan logicalPlan = (LogicalPlan) ((Explainable) (((ExplainCommand) parser.parseSingle(sql))
                .getLogicalPlan())).getExplainPlan(connectContext);
        return (PhysicalOlapTableSink<?>) planner.planWithLock(logicalPlan, PhysicalProperties.ANY);
    }

    private PlanFragment getOutputFragment(String sql) throws Exception {
        StatementScopeIdGenerator.clear();
        StatementContext statementContext = MemoTestUtils.createStatementContext(connectContext, sql);
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        LogicalPlan logicalPlan = (LogicalPlan) ((Explainable) (((ExplainCommand) parser.parseSingle(sql))
                .getLogicalPlan())).getExplainPlan(connectContext);
        PhysicalPlan plan = planner.planWithLock(logicalPlan, PhysicalProperties.ANY);
        return new PhysicalPlanTranslator(new PlanTranslatorContext(planner.getCascadesContext())).translatePlan(plan);
    }
}
