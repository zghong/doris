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
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.common.Config;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.AbstractPlan;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.algebra.Sink;
import org.apache.doris.nereids.trees.plans.commands.info.DMLCommandType;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.thrift.TPartialUpdateNewRowPolicy;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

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
                // Do not enable shuffle for duplicate key tables when the exact target tablet num is unknown or less
                // than the threshold. Tablet-ID shuffle is an optimization for duplicate key tables, so avoid it when
                // historical partitions cannot reliably represent the partitions written by the current insert.
                if (targetTable.getKeysType() == KeysType.DUP_KEYS) {
                    TargetTabletEstimate targetTabletEstimate = estimateTargetTabletNum();
                    // Tablet-ID shuffle is optional for DUP tables. When the target scope is unknown, avoid making a
                    // high-cost decision from unrelated historical partitions.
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
        // An explicit PARTITION clause is exact, and each partition may have a different bucket count after
        // MODIFY DISTRIBUTION.
        if (!partitionIds.isEmpty()) {
            long tabletNum = partitionIds.stream()
                    .mapToLong(partitionId -> targetTable.getPartition(partitionId)
                            .getDistributionInfo().getBucketNum())
                    .sum();
            return new TargetTabletEstimate(EstimateConfidence.EXACT, tabletNum);
        }

        // An unpartitioned table always writes to its single physical partition, so its actual bucket count is exact.
        if (!targetTable.isPartitionedTable()) {
            Preconditions.checkState(targetTable.getPartitions().size() == 1,
                    "Unpartitioned table should contain exactly one partition");
            long tabletNum = targetTable.getPartitions().iterator().next()
                    .getDistributionInfo().getBucketNum();
            return new TargetTabletEstimate(EstimateConfidence.EXACT, tabletNum);
        }

        // Constant single-row and VALUES inputs can be resolved without relying on table statistics.
        Plan input = child();
        if (input instanceof PhysicalOneRowRelation) {
            return getStaticallyDerivedTargetTabletNum(
                    ImmutableList.of(((PhysicalOneRowRelation) input).getProjects()));
        }
        if (input instanceof PhysicalUnion && input.children().isEmpty()) {
            return getStaticallyDerivedTargetTabletNum(((PhysicalUnion) input).getConstantExprsList());
        }

        // This branch lacks row-count provenance and can clamp unknown scan counts to one. Leave zero/one to
        // static inference; a count > 1 only excludes that ambiguity, not all upstream estimation errors.
        Statistics inputStats = child().getStats();
        if (inputStats == null || !Double.isFinite(inputStats.getRowCount()) || inputStats.getRowCount() <= 1) {
            return TargetTabletEstimate.UNKNOWN;
        }

        List<Integer> partitionColumnIndexes = getTargetPartitionColumnIndexes();
        if (partitionColumnIndexes.isEmpty() || !hasDirectPartitionExpressions()) {
            return TargetTabletEstimate.UNKNOWN;
        }
        double partitionNum = 1;
        for (int outputIndex : partitionColumnIndexes) {
            ColumnStatistic columnStats = inputStats.findColumnStatistics(child().getOutput().get(outputIndex));
            if (columnStats == null || columnStats.isUnKnown() || !Double.isFinite(columnStats.ndv)
                    || columnStats.ndv < 0) {
                return TargetTabletEstimate.UNKNOWN;
            }
            double columnNdv = Math.ceil(columnStats.ndv) + (columnStats.numNulls > 0 ? 1 : 0);
            partitionNum = Math.min(inputStats.getRowCount(), partitionNum * Math.max(columnNdv, 1));
        }

        if (!targetTable.getPartitionInfo().enableAutomaticPartition()) {
            partitionNum = Math.min(partitionNum, targetTable.getPartitionInfo().getAllPartitions().size());
        }
        double tabletNum = Math.ceil(partitionNum)
                * targetTable.getDefaultDistributionInfo().getBucketNum();
        long boundedTabletNum = tabletNum >= Long.MAX_VALUE ? Long.MAX_VALUE : (long) tabletNum;
        return new TargetTabletEstimate(EstimateConfidence.ESTIMATED, boundedTabletNum);
    }

    private TargetTabletEstimate getStaticallyDerivedTargetTabletNum(List<List<NamedExpression>> rows) {
        PartitionInfo partitionInfo = targetTable.getPartitionInfo();
        if (!(partitionInfo instanceof ListPartitionInfo) || !hasDirectPartitionExpressions()) {
            return TargetTabletEstimate.UNKNOWN;
        }
        List<Integer> partitionColumnIndexes = getTargetPartitionColumnIndexes();
        if (partitionColumnIndexes.isEmpty()) {
            return TargetTabletEstimate.UNKNOWN;
        }

        Set<List<Literal>> partitionKeys = new HashSet<>();
        for (List<NamedExpression> row : rows) {
            ImmutableList.Builder<Literal> partitionKey = ImmutableList.builder();
            for (int outputIndex : partitionColumnIndexes) {
                if (outputIndex >= row.size()) {
                    return TargetTabletEstimate.UNKNOWN;
                }
                Optional<Literal> literal =
                        ExpressionUtils.checkConstantExpr(row.get(outputIndex), Optional.empty());
                if (!literal.isPresent()) {
                    return TargetTabletEstimate.UNKNOWN;
                }
                partitionKey.add(literal.get());
            }
            partitionKeys.add(partitionKey.build());
        }

        // Distinct constant partition keys can share an existing LIST partition. Count matched partitions once and
        // use the default bucket count only for automatic partitions that do not exist yet.
        Set<Long> matchedPartitionIds = new HashSet<>();
        long newPartitionNum = 0;
        for (List<Literal> partitionKey : partitionKeys) {
            Optional<Long> partitionId = findListPartition(partitionInfo, partitionKey);
            if (partitionId.isPresent()) {
                matchedPartitionIds.add(partitionId.get());
            } else if (partitionInfo.enableAutomaticPartition()) {
                newPartitionNum++;
            } else {
                return TargetTabletEstimate.UNKNOWN;
            }
        }

        long tabletNum = matchedPartitionIds.stream()
                .mapToLong(partitionId -> targetTable.getPartition(partitionId)
                        .getDistributionInfo().getBucketNum())
                .sum();
        tabletNum += newPartitionNum * targetTable.getDefaultDistributionInfo().getBucketNum();
        return new TargetTabletEstimate(EstimateConfidence.STATICALLY_DERIVED, tabletNum);
    }

    private Optional<Long> findListPartition(PartitionInfo partitionInfo, List<Literal> literals) {
        ImmutableList.Builder<PartitionValue> values = ImmutableList.builder();
        for (Literal literal : literals) {
            values.add(new PartitionValue(literal.toLegacyLiteral().getStringValue(), literal.isNullLiteral()));
        }

        PartitionKey partitionKey;
        try {
            partitionKey = PartitionKey.createListPartitionKey(values.build(), partitionInfo.getPartitionColumns());
        } catch (org.apache.doris.common.AnalysisException e) {
            throw new AnalysisException(e.getMessage(), e);
        }

        Long defaultPartitionId = null;
        for (Entry<Long, PartitionItem> entry : partitionInfo.getPartitionItemEntryList(false, false)) {
            ListPartitionItem item = (ListPartitionItem) entry.getValue();
            if (item.isDefaultPartition()) {
                defaultPartitionId = entry.getKey();
            } else if (item.getItems().contains(partitionKey)) {
                return Optional.of(entry.getKey());
            }
        }
        return Optional.ofNullable(defaultPartitionId);
    }

    private boolean hasDirectPartitionExpressions() {
        List<Column> partitionColumns = targetTable.getPartitionInfo().getPartitionColumns();
        if (partitionExprList.size() != partitionColumns.size()) {
            return false;
        }
        for (int i = 0; i < partitionExprList.size(); i++) {
            Expression partitionExpr = partitionExprList.get(i);
            if (!(partitionExpr instanceof Slot)
                    || !((Slot) partitionExpr).getName().equalsIgnoreCase(partitionColumns.get(i).getName())) {
                return false;
            }
        }
        return true;
    }

    private List<Integer> getTargetPartitionColumnIndexes() {
        ImmutableList.Builder<Integer> indexes = ImmutableList.builder();
        for (Column partitionColumn : targetTable.getPartitionInfo().getPartitionColumns()) {
            int outputIndex = findTargetColumnIndex(partitionColumn);
            if (outputIndex < 0 || outputIndex >= child().getOutput().size()) {
                return ImmutableList.of();
            }
            indexes.add(outputIndex);
        }
        return indexes.build();
    }

    private int findTargetColumnIndex(Column targetColumn) {
        for (int i = 0; i < targetTableSlots.size(); i++) {
            if (targetTableSlots.get(i).getName().equalsIgnoreCase(targetColumn.getName())) {
                return i;
            }
        }
        return -1;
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
