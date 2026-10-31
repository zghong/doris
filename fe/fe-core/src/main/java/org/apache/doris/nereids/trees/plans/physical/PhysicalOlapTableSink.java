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
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.AbstractPlan;
import org.apache.doris.nereids.trees.plans.GroupPlan;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.algebra.EmptyRelation;
import org.apache.doris.nereids.trees.plans.algebra.OneRowRelation;
import org.apache.doris.nereids.trees.plans.algebra.Sink;
import org.apache.doris.nereids.trees.plans.algebra.Union;
import org.apache.doris.nereids.trees.plans.commands.info.DMLCommandType;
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
