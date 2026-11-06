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

package org.apache.doris.nereids.trees.plans.physical;

import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.ListPartitionInfo;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.RangePartitionInfo;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.common.Config;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.LessThanEqual;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.Monotonic;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.AbstractPlan;
import org.apache.doris.nereids.trees.plans.GroupPlan;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.algebra.EmptyRelation;
import org.apache.doris.nereids.trees.plans.algebra.Filter;
import org.apache.doris.nereids.trees.plans.algebra.OlapScan;
import org.apache.doris.nereids.trees.plans.algebra.OneRowRelation;
import org.apache.doris.nereids.trees.plans.algebra.Project;
import org.apache.doris.nereids.trees.plans.algebra.Sink;
import org.apache.doris.nereids.trees.plans.algebra.Union;
import org.apache.doris.nereids.trees.plans.commands.info.DMLCommandType;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalWindow;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.thrift.TPartialUpdateNewRowPolicy;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Range;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * physical olap table sink for insert command
 */
public class PhysicalOlapTableSink<CHILD_TYPE extends Plan> extends PhysicalTableSink<CHILD_TYPE> implements Sink {

    private final DatabaseIf database;
    private final OlapTable targetTable;
    private final List<Column> cols;
    private final List<Long> partitionIds;
    private final boolean isPartialUpdate;
    private final TPartialUpdateNewRowPolicy partialUpdateNewKeyPolicy;
    private final DMLCommandType dmlCommandType;
    private final List<Expression> partitionExprList;
    private final Map<Long, Expression> syncMvWhereClauses;
    private final List<Slot> targetTableSlots;

    /**
     * Constructor
     */
    public PhysicalOlapTableSink(DatabaseIf database, OlapTable targetTable, List<Column> cols,
            List<Long> partitionIds, List<NamedExpression> outputExprs,
            boolean isPartialUpdate, TPartialUpdateNewRowPolicy partialUpdateNewKeyPolicy,
            DMLCommandType dmlCommandType, List<Expression> partitionExprList,
            Map<Long, Expression> syncMvWhereClauses, List<Slot> targetTableSlots,
            Optional<GroupExpression> groupExpression, LogicalProperties logicalProperties, CHILD_TYPE child) {
        this(database, targetTable, cols, partitionIds, outputExprs,
                isPartialUpdate, partialUpdateNewKeyPolicy, dmlCommandType, partitionExprList, syncMvWhereClauses,
                targetTableSlots, groupExpression, logicalProperties, PhysicalProperties.GATHER,
                null, child);
    }

    /**
     * Constructor
     */
    public PhysicalOlapTableSink(DatabaseIf database, OlapTable targetTable, List<Column> cols,
            List<Long> partitionIds, List<NamedExpression> outputExprs,
            boolean isPartialUpdate, TPartialUpdateNewRowPolicy partialUpdateNewKeyPolicy,
            DMLCommandType dmlCommandType, List<Expression> partitionExprList,
            Map<Long, Expression> syncMvWhereClauses, List<Slot> targetTableSlots,
            Optional<GroupExpression> groupExpression,
            LogicalProperties logicalProperties, PhysicalProperties physicalProperties,
            Statistics statistics, CHILD_TYPE child) {
        super(PlanType.PHYSICAL_OLAP_TABLE_SINK, outputExprs, groupExpression,
                logicalProperties, physicalProperties, statistics, child);
        this.database = Objects.requireNonNull(database, "database != null in PhysicalOlapTableSink");
        this.targetTable = Objects.requireNonNull(targetTable, "targetTable != null in PhysicalOlapTableSink");
        this.cols = Utils.copyRequiredList(cols);
        this.partitionIds = Utils.copyRequiredList(partitionIds);
        this.isPartialUpdate = isPartialUpdate;
        this.partialUpdateNewKeyPolicy = partialUpdateNewKeyPolicy;
        this.dmlCommandType = dmlCommandType;
        this.partitionExprList = partitionExprList;
        this.syncMvWhereClauses = syncMvWhereClauses;
        this.targetTableSlots = targetTableSlots;
    }

    public DatabaseIf getDatabase() {
        return database;
    }

    @Override
    public OlapTable getTargetTable() {
        return targetTable;
    }

    public List<Column> getCols() {
        return cols;
    }

    public List<Long> getPartitionIds() {
        return partitionIds;
    }

    public boolean isPartialUpdate() {
        return isPartialUpdate;
    }

    public TPartialUpdateNewRowPolicy getPartialUpdateNewRowPolicy() {
        return partialUpdateNewKeyPolicy;
    }

    public DMLCommandType getDmlCommandType() {
        return dmlCommandType;
    }

    public List<Expression> getPartitionExprList() {
        return partitionExprList;
    }

    public Map<Long, Expression> getSyncMvWhereClauses() {
        return syncMvWhereClauses;
    }

    public List<Slot> getTargetTableSlots() {
        return targetTableSlots;
    }

    @Override
    public Plan withChildren(List<Plan> children) {
        Preconditions.checkArgument(children.size() == 1, "PhysicalOlapTableSink only accepts one child");
        return AbstractPlan.copyWithSameId(this, () -> new PhysicalOlapTableSink<>(database, targetTable, cols,
                partitionIds, outputExprs, isPartialUpdate, partialUpdateNewKeyPolicy,
                dmlCommandType, partitionExprList, syncMvWhereClauses, targetTableSlots, groupExpression,
                getLogicalProperties(), physicalProperties, statistics, children.get(0)));
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        PhysicalOlapTableSink<?> that = (PhysicalOlapTableSink<?>) o;
        return isPartialUpdate == that.isPartialUpdate
                && partialUpdateNewKeyPolicy == that.partialUpdateNewKeyPolicy
                && dmlCommandType == that.dmlCommandType
                && Objects.equals(database, that.database)
                && Objects.equals(targetTable, that.targetTable)
                && Objects.equals(cols, that.cols)
                && Objects.equals(partitionIds, that.partitionIds);
    }

    @Override
    public int hashCode() {
        return Objects.hash(database, targetTable, cols, partitionIds,
                isPartialUpdate, partialUpdateNewKeyPolicy, dmlCommandType);
    }

    @Override
    public String toString() {
        return Utils.toSqlString("PhysicalOlapTableSink[" + id.asInt() + "]",
                "outputExprs", outputExprs,
                "database", database.getFullName(),
                "targetTable", targetTable.getName(),
                "cols", cols,
                "partitionIds", partitionIds,
                "isPartialUpdate", isPartialUpdate,
                "partialUpdateNewKeyPolicy", partialUpdateNewKeyPolicy,
                "dmlCommandType", dmlCommandType
        );
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitPhysicalOlapTableSink(this, context);
    }

    @Override
    public List<? extends Expression> getExpressions() {
        return ImmutableList.of();
    }

    @Override
    public Plan withGroupExpression(Optional<GroupExpression> groupExpression) {
        return AbstractPlan.copyWithSameId(this, () -> new PhysicalOlapTableSink<>(database, targetTable, cols,
                partitionIds, outputExprs, isPartialUpdate, partialUpdateNewKeyPolicy,
                dmlCommandType, partitionExprList, syncMvWhereClauses, targetTableSlots, groupExpression,
                getLogicalProperties(), child()));
    }

    @Override
    public Plan withGroupExprLogicalPropChildren(Optional<GroupExpression> groupExpression,
            Optional<LogicalProperties> logicalProperties, List<Plan> children) {
        return AbstractPlan.copyWithSameId(this, () -> new PhysicalOlapTableSink<>(database, targetTable, cols,
                partitionIds, outputExprs, isPartialUpdate, partialUpdateNewKeyPolicy,
                dmlCommandType, partitionExprList, syncMvWhereClauses, targetTableSlots, groupExpression,
                logicalProperties.get(), children.get(0)));
    }

    @Override
    public PhysicalPlan withPhysicalPropertiesAndStats(PhysicalProperties physicalProperties,
            Statistics statistics) {
        return AbstractPlan.copyWithSameId(this, () -> new PhysicalOlapTableSink<>(database, targetTable, cols,
                partitionIds, outputExprs, isPartialUpdate, partialUpdateNewKeyPolicy,
                dmlCommandType, partitionExprList, syncMvWhereClauses, targetTableSlots, groupExpression,
                getLogicalProperties(), physicalProperties, statistics, child()));
    }

    /**
     * get output physical properties
     */
    @Override
    public PhysicalProperties getRequirePhysicalProperties() {
        if (targetTable.isPartitionDistributed() || targetTable.getPartitionInfo().enableAutomaticPartition()) {
            DistributionInfo distributionInfo = targetTable.getDefaultDistributionInfo();
            if (distributionInfo instanceof HashDistributionInfo) {
                // Do not enable shuffle for duplicate key tables when the target tablet num is unknown or less
                // than the threshold. Tablet-ID shuffle is an optimization for duplicate key tables, so avoid it when
                // historical partitions cannot reliably represent the partitions written by the current insert.
                if (targetTable.getKeysType() == KeysType.DUP_KEYS) {
                    TargetTabletEstimate targetTabletEstimate = estimateTargetTabletNum();
                    if (targetTabletEstimate.confidence == EstimateConfidence.UNKNOWN
                            || targetTabletEstimate.tabletNum < Config.min_tablets_for_dup_table_shuffle) {
                        return PhysicalProperties.ANY;
                    }
                }
                return PhysicalProperties.TABLET_ID_SHUFFLE;
            } else if (distributionInfo instanceof RandomDistributionInfo) {
                return PhysicalProperties.ANY;
            } else {
                throw new AnalysisException("Unknown distributionInfo for Nereids to calculate physical properties");
            }
        } else {
            return PhysicalProperties.GATHER;
        }
    }

    /** Estimate target tablets in descending confidence order. */
    private TargetTabletEstimate estimateTargetTabletNum() {
        // An empty input writes nothing, so the partitions named by the statement cannot justify a shuffle.
        // Resolve the input before the exact paths, which would otherwise count partitions of a query that
        // produces no rows at all.
        Plan input = child();
        while (input instanceof PhysicalDistribute) {
            input = input.child(0);
        }
        if (input instanceof GroupPlan) {
            input = ((GroupPlan) input).getGroup().getFirstLogicalExpression().getPlan();
        }
        if (input instanceof EmptyRelation) {
            return new TargetTabletEstimate(EstimateConfidence.STATICALLY_DERIVED, 0);
        }

        // An explicit PARTITION clause is exact, and each partition may have a different bucket count after
        // MODIFY DISTRIBUTION.
        if (!partitionIds.isEmpty()) {
            long tabletNum = 0;
            for (long partitionId : new HashSet<>(partitionIds)) {
                Partition partition = targetTable.getPartition(partitionId);
                if (partition == null) {
                    // A partition dropped between binding and optimization must not fail CBO derivation.
                    return TargetTabletEstimate.UNKNOWN;
                }
                tabletNum += partition.getDistributionInfo().getBucketNum();
            }
            return new TargetTabletEstimate(EstimateConfidence.EXACT, tabletNum);
        }

        // An unpartitioned table always writes to its single physical partition, so its actual bucket count is
        // exact. A broken invariant degrades to an unknown estimate instead of failing CBO derivation.
        if (!targetTable.isPartitionedTable()) {
            if (targetTable.getPartitions().size() != 1) {
                return TargetTabletEstimate.UNKNOWN;
            }
            long tabletNum = targetTable.getPartitions().iterator().next()
                    .getDistributionInfo().getBucketNum();
            return new TargetTabletEstimate(EstimateConfidence.EXACT, tabletNum);
        }

        // During property derivation the child is a GroupPlan, not the selected physical plan. Read constant
        // relations from that memo group as well; otherwise the actual partition buckets would only be used after
        // costing.
        TargetTabletEstimate staticEstimate = TargetTabletEstimate.UNKNOWN;
        if (input instanceof OneRowRelation) {
            staticEstimate = getStaticallyDerivedTargetTabletNum(
                    ImmutableList.of(((OneRowRelation) input).getProjects()), input);
        } else if (input instanceof Union && input.children().isEmpty()) {
            staticEstimate = getStaticallyDerivedTargetTabletNum(((Union) input).getConstantExprsList(), input);
        }
        if (staticEstimate.confidence != EstimateConfidence.UNKNOWN) {
            return staticEstimate;
        }

        // A non-constant input can still have its target partitions pinned by the plan itself: a constant
        // projection, a predicate on the partition column, the source partition pruning, or the partition column's
        // min/max statistics. Those bound the partition count far more tightly than the NDV heuristic below.
        TargetTabletEstimate derivedEstimate = getDerivedTargetTabletNum(input);
        if (derivedEstimate.confidence != EstimateConfidence.UNKNOWN) {
            return derivedEstimate;
        }

        // This branch has no row-count provenance flag: scans can clamp an unknown count to one. Do not treat
        // zero/one as reliable statistics here (known empty/constant inputs were handled above). A count > 1 only
        // excludes that direct ambiguity, not all upstream estimation errors; NDV remains a performance heuristic.
        Statistics inputStats = child().getStats();
        if (inputStats == null || !Double.isFinite(inputStats.getRowCount()) || inputStats.getRowCount() <= 1) {
            return TargetTabletEstimate.UNKNOWN;
        }

        List<PartitionValueSource> directSources = resolvePartitionValueSources(child(), false);
        if (directSources.isEmpty()) {
            return TargetTabletEstimate.UNKNOWN;
        }
        double partitionNum = 1;
        for (PartitionValueSource directSource : directSources) {
            ColumnStatistic columnStats = inputStats.findColumnStatistics(
                    child().getOutput().get(directSource.outputIndex));
            if (columnStats == null || columnStats.isUnKnown() || !Double.isFinite(columnStats.ndv)
                    || columnStats.ndv < 0 || !Double.isFinite(columnStats.numNulls) || columnStats.numNulls < 0) {
                return TargetTabletEstimate.UNKNOWN;
            }
            double columnNdv = Math.ceil(columnStats.ndv) + (columnStats.numNulls > 0 ? 1 : 0);
            partitionNum = Math.min(inputStats.getRowCount(), partitionNum * Math.max(columnNdv, 1));
        }

        if (!targetTable.getPartitionInfo().enableAutomaticPartition()) {
            partitionNum = Math.min(partitionNum, targetTable.getPartitions().size());
        }
        double tabletNum = Math.ceil(partitionNum)
                * targetTable.getDefaultDistributionInfo().getBucketNum();
        long boundedTabletNum = tabletNum >= Long.MAX_VALUE ? Long.MAX_VALUE : (long) tabletNum;
        return new TargetTabletEstimate(EstimateConfidence.ESTIMATED, boundedTabletNum);
    }

    /**
     * Derive the target tablets from constant partition values. A LIST partition matches the exact key, a RANGE
     * partition matches the range that contains the key, and a partition expression such as
     * {@code date_trunc(dt, 'day')} is folded on the constant value first, so the derived key is the value the BE
     * computes when it creates the partition.
     */
    private TargetTabletEstimate getStaticallyDerivedTargetTabletNum(List<List<NamedExpression>> rows, Plan input) {
        PartitionInfo partitionInfo = targetTable.getPartitionInfo();
        if (!(partitionInfo instanceof ListPartitionInfo) && !(partitionInfo instanceof RangePartitionInfo)) {
            return TargetTabletEstimate.UNKNOWN;
        }
        List<PartitionValueSource> valueSources = resolvePartitionValueSources(input, true);
        if (valueSources.isEmpty()) {
            return TargetTabletEstimate.UNKNOWN;
        }

        Set<PartitionKey> partitionKeys = new HashSet<>();
        try {
            for (List<NamedExpression> row : rows) {
                ImmutableList.Builder<Literal> values = ImmutableList.builder();
                for (PartitionValueSource valueSource : valueSources) {
                    Optional<Literal> value = valueSource.evaluate(row);
                    if (!value.isPresent()) {
                        return TargetTabletEstimate.UNKNOWN;
                    }
                    // FE range matching does not model NULL, while the BE routes it to the first partition.
                    if (partitionInfo instanceof RangePartitionInfo && value.get().isNullLiteral()) {
                        return TargetTabletEstimate.UNKNOWN;
                    }
                    values.add(value.get());
                }
                partitionKeys.add(toPartitionKey(partitionInfo, values.build()));
            }
        } catch (org.apache.doris.common.AnalysisException e) {
            // A constant that cannot be converted to the partition column type is rejected when the row is
            // written, so it must not become a planning failure here.
            return TargetTabletEstimate.UNKNOWN;
        }

        return partitionInfo instanceof ListPartitionInfo
                ? matchListPartitions((ListPartitionInfo) partitionInfo, partitionKeys)
                : matchRangePartitions((RangePartitionInfo) partitionInfo, partitionKeys);
    }

    private TargetTabletEstimate matchListPartitions(ListPartitionInfo partitionInfo, Set<PartitionKey> partitionKeys) {
        // Scan normal LIST metadata once, rather than once per VALUES row. Different keys can share a partition;
        // remove all matched keys but count its actual buckets only once. Temporary partitions are only writable
        // through an explicit clause, already handled by the exact path.
        long tabletNum = 0;
        Long defaultPartitionId = null;
        for (Entry<Long, PartitionItem> entry : partitionInfo.getPartitionItemEntryList(false, false)) {
            ListPartitionItem item = (ListPartitionItem) entry.getValue();
            if (item.isDefaultPartition()) {
                defaultPartitionId = entry.getKey();
                continue;
            }
            boolean matched = false;
            for (PartitionKey key : item.getItems()) {
                matched |= partitionKeys.remove(key);
            }
            if (matched) {
                tabletNum += targetTable.getPartition(entry.getKey()).getDistributionInfo().getBucketNum();
            }
        }
        if (!partitionKeys.isEmpty()) {
            if (defaultPartitionId != null) {
                tabletNum += targetTable.getPartition(defaultPartitionId).getDistributionInfo().getBucketNum();
            } else if (partitionInfo.enableAutomaticPartition()) {
                tabletNum += (long) partitionKeys.size() * targetTable.getDefaultDistributionInfo().getBucketNum();
            } else {
                return TargetTabletEstimate.UNKNOWN;
            }
        }
        return new TargetTabletEstimate(EstimateConfidence.STATICALLY_DERIVED, tabletNum);
    }

    private TargetTabletEstimate matchRangePartitions(RangePartitionInfo partitionInfo,
            Set<PartitionKey> partitionKeys) {
        // Ranges are non-overlapping, so sort them once by lower bound and binary search each key instead of
        // scanning every partition for every row.
        List<Entry<Long, PartitionItem>> sortedEntries = partitionInfo.getPartitionItemEntryList(false, true);
        long tabletNum = 0;
        Set<Long> matchedPartitionIds = new HashSet<>();
        Set<PartitionKey> unmatchedKeys = new HashSet<>();
        for (PartitionKey partitionKey : partitionKeys) {
            Long partitionId = findRangePartition(sortedEntries, partitionKey);
            if (partitionId == null) {
                unmatchedKeys.add(partitionKey);
            } else if (matchedPartitionIds.add(partitionId)) {
                tabletNum += targetTable.getPartition(partitionId).getDistributionInfo().getBucketNum();
            }
        }
        if (!unmatchedKeys.isEmpty()) {
            if (!partitionInfo.enableAutomaticPartition()) {
                // Without automatic partition creation an unmatched key is rejected when the row is written.
                return TargetTabletEstimate.UNKNOWN;
            }
            // These partitions do not exist yet, so they will be created with the current default bucket count.
            tabletNum += (long) unmatchedKeys.size() * targetTable.getDefaultDistributionInfo().getBucketNum();
        }
        return new TargetTabletEstimate(EstimateConfidence.STATICALLY_DERIVED, tabletNum);
    }

    /** Find the partition whose range contains the key in the sorted, non-overlapping range list. */
    private Long findRangePartition(List<Entry<Long, PartitionItem>> sortedEntries, PartitionKey partitionKey) {
        int low = 0;
        int high = sortedEntries.size() - 1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            Entry<Long, PartitionItem> entry = sortedEntries.get(mid);
            Range<PartitionKey> range = ((RangePartitionItem) entry.getValue()).getItems();
            if (partitionKey.compareTo(range.lowerEndpoint()) < 0) {
                high = mid - 1;
            } else if (partitionKey.compareTo(range.upperEndpoint()) >= 0) {
                low = mid + 1;
            } else {
                // The narrowed range is the only candidate; a key in a gap between ranges matches nothing.
                return range.contains(partitionKey) ? entry.getKey() : null;
            }
        }
        return null;
    }

    /**
     * Derive the target tablets from what the plan proves about the partition column values. A constant
     * projection, a predicate on the column, the source partition pruning and the column's min/max statistics all
     * narrow the set of partitions this insert can touch, which is much tighter than the NDV heuristic.
     */
    private TargetTabletEstimate getDerivedTargetTabletNum(Plan input) {
        PartitionInfo partitionInfo = targetTable.getPartitionInfo();
        if (!(partitionInfo instanceof ListPartitionInfo) && !(partitionInfo instanceof RangePartitionInfo)) {
            return TargetTabletEstimate.UNKNOWN;
        }
        List<Column> partitionColumns = partitionInfo.getPartitionColumns();
        // A multi-column partition key needs the cartesian product of every column's domain. The constant-row path
        // above already covers the case where all of them are constants, so only the single column case is derived
        // here; the NDV heuristic still handles the rest.
        if (partitionColumns.size() != 1 || partitionExprList.size() != 1) {
            return TargetTabletEstimate.UNKNOWN;
        }
        Column partitionColumn = partitionColumns.get(0);
        int targetIndex = findTargetColumnIndex(partitionColumn);
        if (targetIndex < 0) {
            return TargetTabletEstimate.UNKNOWN;
        }
        Slot targetSlot = targetTableSlots.get(targetIndex);
        Expression partitionExpr = partitionExprList.get(0);
        boolean direct = partitionExpr.equals(targetSlot);
        boolean foldable = !direct && partitionInfo instanceof RangePartitionInfo
                && partitionExpr instanceof BoundFunction
                && partitionExpr.getInputSlots().equals(ImmutableSet.of(targetSlot));
        if (!direct && !foldable) {
            return TargetTabletEstimate.UNKNOWN;
        }
        int outputIndex = input.getOutput().indexOf(outputExprs.get(targetIndex).toSlot());
        if (outputIndex < 0) {
            return TargetTabletEstimate.UNKNOWN;
        }
        PartitionKeyDomain domain = derivePartitionKeyDomain(input, outputIndex, partitionColumn,
                direct ? null : partitionExpr, targetSlot);
        if (domain.kind == PartitionKeyDomain.Kind.UNKNOWN) {
            return TargetTabletEstimate.UNKNOWN;
        }
        if (domain.kind == PartitionKeyDomain.Kind.KEYS) {
            // The match helpers consume the key set, so hand them a copy.
            Set<PartitionKey> partitionKeys = new HashSet<>(domain.keys);
            return partitionInfo instanceof ListPartitionInfo
                    ? matchListPartitions((ListPartitionInfo) partitionInfo, partitionKeys)
                    : matchRangePartitions((RangePartitionInfo) partitionInfo, partitionKeys);
        }
        if (!(partitionInfo instanceof RangePartitionInfo)) {
            // A LIST partition cannot be enumerated from a value range.
            return TargetTabletEstimate.UNKNOWN;
        }
        return countRangePartitions((RangePartitionInfo) partitionInfo, domain.lower, domain.upper);
    }

    /**
     * Collect the constraints on one partition column's value from the plan. Every source produces a domain in
     * target partition key space, so the constraints from different sources can be intersected and the narrowest
     * one wins.
     */
    private PartitionKeyDomain derivePartitionKeyDomain(Plan input, int outputIndex, Column partitionColumn,
            Expression partitionExpr, Slot targetSlot) {
        Expression tracked = input.getOutput().get(outputIndex);
        PartitionKeyDomain domain = PartitionKeyDomain.UNKNOWN;
        Plan current = input;
        while (true) {
            // The child of a memo plan is a group reference, not the plan that produces the value.
            if (current instanceof GroupPlan) {
                current = ((GroupPlan) current).getGroup().getFirstLogicalExpression().getPlan();
                continue;
            }
            // A cast only re-types the value, so a predicate on its input still bounds the partition column.
            while (tracked instanceof Cast) {
                tracked = tracked.child(0);
            }
            // A constant expression pins the value for every row, for example a default value column or a literal
            // in the select list.
            domain = intersectDomains(domain, constantDomain(tracked, partitionExpr, targetSlot));
            if (current instanceof Project) {
                int index = current.getOutput().indexOf(tracked);
                if (index < 0) {
                    return PartitionKeyDomain.UNKNOWN;
                }
                tracked = unwrapAlias(((Project) current).getProjects().get(index));
                current = current.child(0);
                continue;
            }
            if (current instanceof Filter) {
                domain = intersectDomains(domain, predicateDomain(
                        ((Filter) current).getConjuncts(), tracked, partitionExpr, targetSlot));
                current = current.child(0);
                continue;
            }
            if (current instanceof OlapScan && tracked instanceof SlotReference) {
                domain = intersectDomains(domain, sourcePartitionDomain(
                        (OlapScan) current, (SlotReference) tracked, partitionColumn, partitionExpr, targetSlot));
                break;
            }
            if (isPartitionValuePreserving(current)) {
                current = current.child(0);
                continue;
            }
            break;
        }
        if (domain.kind != PartitionKeyDomain.Kind.UNKNOWN) {
            return domain;
        }
        // The min/max statistics are the only source that works without any predicate on the partition column.
        return statisticsDomain(child().getStats(), input.getOutput().get(outputIndex),
                partitionColumn, partitionExpr, targetSlot);
    }

    /** Whether the operator keeps its output slots and their values, so constraints below it still hold. */
    private static boolean isPartitionValuePreserving(Plan plan) {
        return plan instanceof LogicalSort || plan instanceof LogicalLimit || plan instanceof LogicalTopN
                || plan instanceof LogicalSubQueryAlias || plan instanceof LogicalWindow;
    }

    private static Expression unwrapAlias(NamedExpression expression) {
        return expression instanceof Alias ? ((Alias) expression).child() : expression;
    }

    /**
     * Fold a constant expression to the literal it evaluates to. Unlike a bare literal check this also folds a
     * cast, which is how a literal in the select list reaches the sink when the column type differs.
     */
    private static Optional<Literal> constantLiteral(Expression expression) {
        Expression unwrapped = expression instanceof Alias ? ((Alias) expression).child() : expression;
        Expression folded = ExpressionUtils.foldConstantArgument(unwrapped);
        return folded instanceof Literal ? Optional.of((Literal) folded) : Optional.empty();
    }

    private PartitionKeyDomain constantDomain(Expression expression, Expression partitionExpr, Slot targetSlot) {
        Optional<Literal> literal = constantLiteral(expression);
        if (!literal.isPresent()) {
            return PartitionKeyDomain.UNKNOWN;
        }
        return keyDomain(ImmutableList.of(literal.get()), partitionExpr, targetSlot);
    }

    private PartitionKeyDomain predicateDomain(Set<Expression> conjuncts, Expression tracked,
            Expression partitionExpr, Slot targetSlot) {
        PartitionKeyDomain domain = PartitionKeyDomain.UNKNOWN;
        for (Expression conjunct : conjuncts) {
            domain = intersectDomains(domain, singlePredicateDomain(conjunct, tracked, partitionExpr, targetSlot));
        }
        return domain;
    }

    private PartitionKeyDomain singlePredicateDomain(Expression conjunct, Expression tracked,
            Expression partitionExpr, Slot targetSlot) {
        if (conjunct instanceof EqualTo) {
            EqualTo equalTo = (EqualTo) conjunct;
            if (equalTo.left().equals(tracked)) {
                return constantDomain(equalTo.right(), partitionExpr, targetSlot);
            }
            return equalTo.right().equals(tracked)
                    ? constantDomain(equalTo.left(), partitionExpr, targetSlot)
                    : PartitionKeyDomain.UNKNOWN;
        }
        if (conjunct instanceof InPredicate) {
            InPredicate inPredicate = (InPredicate) conjunct;
            if (!inPredicate.getCompareExpr().equals(tracked) || !inPredicate.optionsAreLiterals()) {
                return PartitionKeyDomain.UNKNOWN;
            }
            ImmutableList.Builder<Literal> values = ImmutableList.builder();
            for (Expression option : inPredicate.getOptions()) {
                Optional<Literal> literal = constantLiteral(option);
                if (!literal.isPresent()) {
                    return PartitionKeyDomain.UNKNOWN;
                }
                values.add(literal.get());
            }
            return keyDomain(values.build(), partitionExpr, targetSlot);
        }
        if (conjunct instanceof GreaterThanEqual || conjunct instanceof GreaterThan) {
            ComparisonPredicate comparison = (ComparisonPredicate) conjunct;
            if (comparison.left().equals(tracked)) {
                return boundDomain(comparison.right(), true, partitionExpr, targetSlot);
            }
            return comparison.right().equals(tracked)
                    ? boundDomain(comparison.left(), false, partitionExpr, targetSlot)
                    : PartitionKeyDomain.UNKNOWN;
        }
        if (conjunct instanceof LessThanEqual || conjunct instanceof LessThan) {
            ComparisonPredicate comparison = (ComparisonPredicate) conjunct;
            if (comparison.left().equals(tracked)) {
                return boundDomain(comparison.right(), false, partitionExpr, targetSlot);
            }
            return comparison.right().equals(tracked)
                    ? boundDomain(comparison.left(), true, partitionExpr, targetSlot)
                    : PartitionKeyDomain.UNKNOWN;
        }
        return PartitionKeyDomain.UNKNOWN;
    }

    /**
     * Build a one-sided domain from a comparison bound. A strict comparison is widened to the inclusive bound it
     * implies: the extra value can only add one partition, and a bound is not an exact set anyway.
     */
    private PartitionKeyDomain boundDomain(Expression bound, boolean lower, Expression partitionExpr,
            Slot targetSlot) {
        if (partitionExpr != null && !(partitionExpr instanceof Monotonic)) {
            // A range cannot be folded through a non-monotonic partition expression.
            return PartitionKeyDomain.UNKNOWN;
        }
        Optional<Literal> literal = constantLiteral(bound);
        if (!literal.isPresent()) {
            return PartitionKeyDomain.UNKNOWN;
        }
        Optional<PartitionKey> key = toTargetPartitionKey(literal.get(), partitionExpr, targetSlot);
        if (!key.isPresent()) {
            return PartitionKeyDomain.UNKNOWN;
        }
        boolean asLower = lower != isDecreasing(partitionExpr);
        return asLower
                ? PartitionKeyDomain.ofRange(key.get(), null)
                : PartitionKeyDomain.ofRange(null, key.get());
    }

    private PartitionKeyDomain keyDomain(List<Literal> values, Expression partitionExpr, Slot targetSlot) {
        ImmutableSet.Builder<PartitionKey> keys = ImmutableSet.builder();
        for (Literal value : values) {
            Optional<PartitionKey> key = toTargetPartitionKey(value, partitionExpr, targetSlot);
            if (!key.isPresent()) {
                return PartitionKeyDomain.UNKNOWN;
            }
            keys.add(key.get());
        }
        return PartitionKeyDomain.ofKeys(keys.build());
    }

    /** Convert a partition column value into the target partition key, folding the partition expression first. */
    private Optional<PartitionKey> toTargetPartitionKey(Literal value, Expression partitionExpr, Slot targetSlot) {
        Optional<Literal> folded = foldPartitionValue(value, partitionExpr, targetSlot);
        if (!folded.isPresent()) {
            return Optional.empty();
        }
        // FE range matching does not model NULL, while the BE routes it to the first partition.
        if (targetTable.getPartitionInfo() instanceof RangePartitionInfo && folded.get().isNullLiteral()) {
            return Optional.empty();
        }
        try {
            return Optional.of(toPartitionKey(targetTable.getPartitionInfo(), ImmutableList.of(folded.get())));
        } catch (org.apache.doris.common.AnalysisException e) {
            // A value the partition key cannot represent is rejected when the row is written, so it must not
            // become a planning failure here.
            return Optional.empty();
        }
    }

    /**
     * Fold the partition expression on a value so the derived key matches the boundary the BE computes when it
     * creates the partition, for example {@code date_trunc(dt, 'day')}. A fold that FE cannot do without a rewrite
     * context degrades to an unknown estimate.
     */
    private static Optional<Literal> foldPartitionValue(Literal value, Expression partitionExpr, Slot targetSlot) {
        if (partitionExpr == null) {
            return Optional.of(value);
        }
        Expression folded = ExpressionUtils.foldConstantArgument(
                ExpressionUtils.replace(partitionExpr, ImmutableMap.of(targetSlot, value)));
        return folded instanceof Literal ? Optional.of((Literal) folded) : Optional.empty();
    }

    private static boolean isDecreasing(Expression partitionExpr) {
        return partitionExpr instanceof Monotonic && !((Monotonic) partitionExpr).isPositive();
    }

    /**
     * Bound the domain by the source partitions the scan actually reads. Only the same column on a range
     * partitioned source bounds the target partition column; a LIST source partition is a set of values, which this
     * estimate does not model, and the predicate path already covers the common equality case.
     */
    private PartitionKeyDomain sourcePartitionDomain(OlapScan scan, SlotReference slot, Column partitionColumn,
            Expression partitionExpr, Slot targetSlot) {
        if (!hasPartitionPredicate(scan)) {
            // Without a partition predicate the scan reads every partition, which bounds nothing.
            return PartitionKeyDomain.UNKNOWN;
        }
        if (scan.getSelectedPartitionIds().isEmpty()) {
            // The pruning removed every partition, so this insert writes no rows at all.
            return PartitionKeyDomain.ofKeys(ImmutableSet.of());
        }
        OlapTable sourceTable = scan.getTable();
        List<Column> sourcePartitionColumns = sourceTable.getPartitionInfo().getPartitionColumns();
        if (sourcePartitionColumns.size() != 1) {
            return PartitionKeyDomain.UNKNOWN;
        }
        Column sourcePartitionColumn = sourcePartitionColumns.get(0);
        if (!sourcePartitionColumn.getName().equalsIgnoreCase(partitionColumn.getName())
                || !sourcePartitionColumn.getType().equals(partitionColumn.getType())
                || !slot.getOriginalColumn()
                        .map(column -> column.getName().equalsIgnoreCase(sourcePartitionColumn.getName()))
                        .orElse(false)) {
            return PartitionKeyDomain.UNKNOWN;
        }
        boolean lowerUnbounded = false;
        boolean upperUnbounded = false;
        PartitionKey lower = null;
        PartitionKey upper = null;
        for (Long partitionId : scan.getSelectedPartitionIds()) {
            PartitionItem item = sourceTable.getPartitionInfo().getItem(partitionId);
            if (!(item instanceof RangePartitionItem)) {
                return PartitionKeyDomain.UNKNOWN;
            }
            Range<PartitionKey> range = ((RangePartitionItem) item).getItems();
            if (range.lowerEndpoint().isMinValue()) {
                lowerUnbounded = true;
            } else if (!lowerUnbounded) {
                Literal rangeLower = toNereidsLiteral(range.lowerEndpoint(), sourcePartitionColumn);
                if (rangeLower == null) {
                    return PartitionKeyDomain.UNKNOWN;
                }
                Optional<PartitionKey> key = toTargetPartitionKey(rangeLower, partitionExpr, targetSlot);
                if (!key.isPresent()) {
                    return PartitionKeyDomain.UNKNOWN;
                }
                lower = lower == null || key.get().compareTo(lower) < 0 ? key.get() : lower;
            }
            if (range.upperEndpoint().isMaxValue()) {
                upperUnbounded = true;
            } else if (!upperUnbounded) {
                Literal rangeUpper = toNereidsLiteral(range.upperEndpoint(), sourcePartitionColumn);
                if (rangeUpper == null) {
                    return PartitionKeyDomain.UNKNOWN;
                }
                Optional<PartitionKey> key = toTargetPartitionKey(rangeUpper, partitionExpr, targetSlot);
                if (!key.isPresent()) {
                    return PartitionKeyDomain.UNKNOWN;
                }
                upper = upper == null || key.get().compareTo(upper) > 0 ? key.get() : upper;
            }
        }
        return PartitionKeyDomain.ofRange(lowerUnbounded ? null : lower, upperUnbounded ? null : upper);
    }

    private static boolean hasPartitionPredicate(OlapScan scan) {
        if (scan instanceof LogicalOlapScan) {
            return ((LogicalOlapScan) scan).hasPartitionPredicate();
        }
        return scan instanceof PhysicalOlapScan && ((PhysicalOlapScan) scan).hasPartitionPredicate();
    }

    /**
     * Bound the domain by the partition column's min/max statistics. This is the only source that works without a
     * predicate on the partition column, and for a range partitioned table it is much tighter than the NDV.
     */
    private PartitionKeyDomain statisticsDomain(Statistics inputStats, Slot slot, Column partitionColumn,
            Expression partitionExpr, Slot targetSlot) {
        if (inputStats == null) {
            return PartitionKeyDomain.UNKNOWN;
        }
        ColumnStatistic columnStats = inputStats.findColumnStatistics(slot);
        if (columnStats == null || columnStats.isUnKnown()
                || columnStats.minExpr == null || columnStats.maxExpr == null) {
            return PartitionKeyDomain.UNKNOWN;
        }
        if (partitionExpr != null && !(partitionExpr instanceof Monotonic)) {
            return PartitionKeyDomain.UNKNOWN;
        }
        Literal min = toNereidsLiteral(columnStats.minExpr, partitionColumn);
        Literal max = toNereidsLiteral(columnStats.maxExpr, partitionColumn);
        if (min == null || max == null) {
            return PartitionKeyDomain.UNKNOWN;
        }
        Optional<PartitionKey> lower = toTargetPartitionKey(min, partitionExpr, targetSlot);
        Optional<PartitionKey> upper = toTargetPartitionKey(max, partitionExpr, targetSlot);
        if (!lower.isPresent() || !upper.isPresent()) {
            return PartitionKeyDomain.UNKNOWN;
        }
        return isDecreasing(partitionExpr)
                ? PartitionKeyDomain.ofRange(upper.get(), lower.get())
                : PartitionKeyDomain.ofRange(lower.get(), upper.get());
    }

    private static Literal toNereidsLiteral(PartitionKey key, Column column) {
        return toNereidsLiteral(key.getKeys().get(0), column);
    }

    private static Literal toNereidsLiteral(org.apache.doris.analysis.LiteralExpr literalExpr, Column column) {
        try {
            return Literal.fromLegacyLiteral(literalExpr, column.getType());
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * Count the partitions a value range overlaps. A value outside every existing range creates a new partition on
     * an automatic partition table, and how many depends on the partition granularity, so that case stays unknown.
     */
    private TargetTabletEstimate countRangePartitions(RangePartitionInfo partitionInfo,
            PartitionKey lower, PartitionKey upper) {
        if (lower != null && upper != null && lower.compareTo(upper) > 0) {
            // Inconsistent bounds cannot describe the written rows.
            return TargetTabletEstimate.UNKNOWN;
        }
        if (lower == null && upper == null) {
            // A fully unbounded range says nothing, so let the statistics path try to narrow it.
            return TargetTabletEstimate.UNKNOWN;
        }
        List<Entry<Long, PartitionItem>> sortedEntries = partitionInfo.getPartitionItemEntryList(false, true);
        long tabletNum = 0;
        for (Entry<Long, PartitionItem> entry : sortedEntries) {
            Range<PartitionKey> range = ((RangePartitionItem) entry.getValue()).getItems();
            if (overlapsRange(range, lower, upper)) {
                tabletNum += targetTable.getPartition(entry.getKey()).getDistributionInfo().getBucketNum();
            }
        }
        if (partitionInfo.enableAutomaticPartition() && !coversRange(sortedEntries, lower, upper)) {
            return TargetTabletEstimate.UNKNOWN;
        }
        return new TargetTabletEstimate(EstimateConfidence.STATICALLY_DERIVED, tabletNum);
    }

    /** Whether the closed value range [lower, upper] intersects the half-open partition range. */
    private static boolean overlapsRange(Range<PartitionKey> range, PartitionKey lower, PartitionKey upper) {
        if (upper != null && range.lowerEndpoint().compareTo(upper) > 0) {
            return false;
        }
        return lower == null || range.upperEndpoint().compareTo(lower) > 0;
    }

    private static boolean coversRange(List<Entry<Long, PartitionItem>> sortedEntries,
            PartitionKey lower, PartitionKey upper) {
        if (sortedEntries.isEmpty()) {
            return false;
        }
        PartitionKey firstLower = ((RangePartitionItem) sortedEntries.get(0).getValue()).getItems().lowerEndpoint();
        PartitionKey lastUpper = ((RangePartitionItem) sortedEntries.get(sortedEntries.size() - 1).getValue())
                .getItems().upperEndpoint();
        return (lower == null || lower.compareTo(firstLower) >= 0)
                && (upper == null || upper.compareTo(lastUpper) < 0);
    }

    private static PartitionKeyDomain intersectDomains(PartitionKeyDomain left, PartitionKeyDomain right) {
        if (left.kind == PartitionKeyDomain.Kind.UNKNOWN) {
            return right;
        }
        if (right.kind == PartitionKeyDomain.Kind.UNKNOWN) {
            return left;
        }
        if (left.kind == PartitionKeyDomain.Kind.KEYS && right.kind == PartitionKeyDomain.Kind.KEYS) {
            Set<PartitionKey> both = new HashSet<>(left.keys);
            both.retainAll(right.keys);
            return PartitionKeyDomain.ofKeys(both);
        }
        if (left.kind == PartitionKeyDomain.Kind.KEYS) {
            return PartitionKeyDomain.ofKeys(retainInRange(left.keys, right.lower, right.upper));
        }
        if (right.kind == PartitionKeyDomain.Kind.KEYS) {
            return PartitionKeyDomain.ofKeys(retainInRange(right.keys, left.lower, left.upper));
        }
        return PartitionKeyDomain.ofRange(maxLowerBound(left.lower, right.lower),
                minUpperBound(left.upper, right.upper));
    }

    private static Set<PartitionKey> retainInRange(Set<PartitionKey> keys, PartitionKey lower, PartitionKey upper) {
        Set<PartitionKey> retained = new HashSet<>();
        for (PartitionKey key : keys) {
            if ((lower == null || key.compareTo(lower) >= 0) && (upper == null || key.compareTo(upper) <= 0)) {
                retained.add(key);
            }
        }
        return retained;
    }

    private static PartitionKey maxLowerBound(PartitionKey left, PartitionKey right) {
        if (left == null) {
            return right;
        }
        if (right == null) {
            return left;
        }
        return left.compareTo(right) >= 0 ? left : right;
    }

    private static PartitionKey minUpperBound(PartitionKey left, PartitionKey right) {
        if (left == null) {
            return right;
        }
        if (right == null) {
            return left;
        }
        return left.compareTo(right) <= 0 ? left : right;
    }

    /** The target partition keys this insert can write to, as far as the plan proves. */
    private static final class PartitionKeyDomain {
        private enum Kind {
            UNKNOWN,
            KEYS,
            RANGE
        }

        private static final PartitionKeyDomain UNKNOWN =
                new PartitionKeyDomain(Kind.UNKNOWN, ImmutableSet.of(), null, null);

        private final Kind kind;
        /** Exactly these keys, when the plan pins the partition column values. */
        private final Set<PartitionKey> keys;
        /** Inclusive bounds when only a range is known; null means unbounded on that side. */
        private final PartitionKey lower;
        private final PartitionKey upper;

        private PartitionKeyDomain(Kind kind, Set<PartitionKey> keys, PartitionKey lower, PartitionKey upper) {
            this.kind = kind;
            this.keys = keys;
            this.lower = lower;
            this.upper = upper;
        }

        private static PartitionKeyDomain ofKeys(Set<PartitionKey> keys) {
            return new PartitionKeyDomain(Kind.KEYS, keys, null, null);
        }

        private static PartitionKeyDomain ofRange(PartitionKey lower, PartitionKey upper) {
            return new PartitionKeyDomain(Kind.RANGE, ImmutableSet.of(), lower, upper);
        }
    }

    /**
     * Resolve how each partition column's value in a constant row maps to its partition key value. Returns an
     * empty list when that mapping cannot be derived, which keeps the caller on the statistical or unknown path.
     * A non-direct partition expression is only accepted when {@code allowFunction} is set: the NDV of a raw
     * column is not the NDV of a partition expression such as {@code date_trunc(dt, 'day')}.
     */
    private List<PartitionValueSource> resolvePartitionValueSources(Plan input, boolean allowFunction) {
        List<Column> partitionColumns = targetTable.getPartitionInfo().getPartitionColumns();
        if (partitionExprList.size() != partitionColumns.size()) {
            return ImmutableList.of();
        }
        boolean functionAllowed = allowFunction && targetTable.getPartitionInfo() instanceof RangePartitionInfo;
        ImmutableList.Builder<PartitionValueSource> sources = ImmutableList.builder();
        for (int i = 0; i < partitionColumns.size(); i++) {
            int targetIndex = findTargetColumnIndex(partitionColumns.get(i));
            if (targetIndex < 0) {
                return ImmutableList.of();
            }
            Slot targetSlot = targetTableSlots.get(targetIndex);
            // BindSink aligns targetTableSlots with sink outputExprs, not with the child's output order. Projects
            // may reorder or deduplicate child slots, so follow the sink output ExprId to the corresponding input.
            int outputIndex = input.getOutput().indexOf(outputExprs.get(targetIndex).toSlot());
            if (outputIndex < 0) {
                return ImmutableList.of();
            }
            Expression partitionExpr = partitionExprList.get(i);
            if (partitionExpr.equals(targetSlot)) {
                sources.add(new PartitionValueSource(outputIndex, null, targetSlot));
            } else if (functionAllowed && partitionExpr instanceof BoundFunction
                    && partitionExpr.getInputSlots().equals(ImmutableSet.of(targetSlot))) {
                sources.add(new PartitionValueSource(outputIndex, partitionExpr, targetSlot));
            } else {
                return ImmutableList.of();
            }
        }
        return sources.build();
    }

    private PartitionKey toPartitionKey(PartitionInfo partitionInfo, List<Literal> literals)
            throws org.apache.doris.common.AnalysisException {
        ImmutableList.Builder<PartitionValue> values = ImmutableList.builder();
        for (Literal literal : literals) {
            values.add(new PartitionValue(literal.toLegacyLiteral().getStringValue(), literal.isNullLiteral()));
        }
        if (partitionInfo instanceof ListPartitionInfo) {
            return PartitionKey.createListPartitionKey(values.build(), partitionInfo.getPartitionColumns());
        }
        return PartitionKey.createPartitionKey(values.build(), partitionInfo.getPartitionColumns());
    }

    private int findTargetColumnIndex(Column targetColumn) {
        for (int i = 0; i < targetTableSlots.size(); i++) {
            if (targetTableSlots.get(i).getName().equalsIgnoreCase(targetColumn.getName())) {
                return i;
            }
        }
        return -1;
    }

    /** How a constant row's value for one partition column becomes that column's partition key value. */
    private static final class PartitionValueSource {
        private final int outputIndex;
        /** The partition expression to fold, or null when the partition column is used directly. */
        private final Expression partitionExpr;
        private final Slot targetSlot;

        private PartitionValueSource(int outputIndex, Expression partitionExpr, Slot targetSlot) {
            this.outputIndex = outputIndex;
            this.partitionExpr = partitionExpr;
            this.targetSlot = targetSlot;
        }

        private Optional<Literal> evaluate(List<NamedExpression> row) {
            Optional<Literal> literal = ExpressionUtils.checkConstantExpr(row.get(outputIndex), Optional.empty());
            if (!literal.isPresent()) {
                return Optional.empty();
            }
            if (partitionExpr == null) {
                return literal;
            }
            // The partition expression is a function of the partition column, for example date_trunc(dt, 'day').
            // Fold it on FE so the derived value matches the range boundary the BE computes when it creates the
            // partition. A fold that FE cannot do without a rewrite context degrades to an unknown estimate.
            Expression folded = ExpressionUtils.foldConstantArgument(
                    ExpressionUtils.replace(partitionExpr, ImmutableMap.of(targetSlot, literal.get())));
            return folded instanceof Literal ? Optional.of((Literal) folded) : Optional.empty();
        }
    }

    private enum EstimateConfidence {
        EXACT,
        STATICALLY_DERIVED,
        ESTIMATED,
        UNKNOWN
    }

    private static final class TargetTabletEstimate {
        private static final TargetTabletEstimate UNKNOWN =
                new TargetTabletEstimate(EstimateConfidence.UNKNOWN, 0);

        private final EstimateConfidence confidence;
        private final long tabletNum;

        private TargetTabletEstimate(EstimateConfidence confidence, long tabletNum) {
            this.confidence = confidence;
            this.tabletNum = tabletNum;
        }
    }

    @Override
    public PhysicalOlapTableSink<Plan> resetLogicalProperties() {
        return new PhysicalOlapTableSink<>(database, targetTable, cols, partitionIds, outputExprs,
                isPartialUpdate, partialUpdateNewKeyPolicy, dmlCommandType, partitionExprList,
                syncMvWhereClauses, targetTableSlots, groupExpression, null, physicalProperties,
                statistics, child());
    }
}
