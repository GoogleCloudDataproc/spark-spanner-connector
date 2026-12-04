// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.google.cloud.spark.spanner;

import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.spark.sql.connector.distributions.Distribution;
import org.apache.spark.sql.connector.distributions.Distributions;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.NullOrdering;
import org.apache.spark.sql.connector.expressions.SortDirection;
import org.apache.spark.sql.connector.expressions.SortOrder;
import org.apache.spark.sql.connector.write.BatchWrite;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.RequiresDistributionAndOrdering;
import org.apache.spark.sql.connector.write.streaming.StreamingWrite;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * Spark 3.2+ {@link org.apache.spark.sql.connector.write.Write} implementation that requests
 * primary-key clustering and version ordering when CDC / versioned / deduplicated incremental
 * writes are enabled.
 */
public class Spark32SpannerWrite implements RequiresDistributionAndOrdering {

  /** Set to {@code false} to stop the write from asking Spark to cluster by primary key. */
  public static final String CLUSTER_BY_PRIMARY_KEY_OPTION = "clusterByPrimaryKey";

  private final LogicalWriteInfo info;
  private final CaseInsensitiveStringMap properties;
  private final Map<String, String> spannerTypes;
  private final List<String> primaryKeyColumns;
  private final boolean requirePkClustering;
  // Spanner compares UUID key values ignoring case, but Spark clusters and sorts their strings
  // case-sensitively, so Spark can put the rows for one key apart.
  private final boolean hasUuidPrimaryKey;
  @Nullable private final Runnable overwrite;

  public Spark32SpannerWrite(
      LogicalWriteInfo info,
      CaseInsensitiveStringMap properties,
      Map<String, String> spannerTypes,
      List<String> primaryKeyColumns) {
    this(info, properties, spannerTypes, primaryKeyColumns, /* overwrite= */ null);
  }

  /**
   * Creates the write. {@code overwrite} empties or recreates the table for {@code
   * SaveMode.Overwrite} when the batch write starts, or is null.
   */
  public Spark32SpannerWrite(
      LogicalWriteInfo info,
      CaseInsensitiveStringMap properties,
      Map<String, String> spannerTypes,
      List<String> primaryKeyColumns,
      @Nullable Runnable overwrite) {
    this.info = info;
    this.properties = properties;
    this.spannerTypes = spannerTypes;
    this.primaryKeyColumns = primaryKeyColumns;

    boolean hasOpCol =
        SpannerUtils.hasNonBlankOption(properties, SpannerUtils.OPERATION_COLUMN_OPTION);
    boolean hasVerCol =
        SpannerUtils.hasNonBlankOption(properties, SpannerUtils.VERSION_COLUMN_OPTION);
    boolean dedupByPk =
        Boolean.parseBoolean(
            properties.getOrDefault(SpannerUtils.DEDUPLICATE_BY_PK_OPTION, "false"));
    boolean clusterEnabled =
        Boolean.parseBoolean(properties.getOrDefault(CLUSTER_BY_PRIMARY_KEY_OPTION, "true"));
    this.requirePkClustering =
        clusterEnabled
            && primaryKeyColumns != null
            && !primaryKeyColumns.isEmpty()
            && (hasOpCol || hasVerCol || dedupByPk);
    this.hasUuidPrimaryKey = hasUuidColumn(spannerTypes, primaryKeyColumns);
    this.overwrite = overwrite;
  }

  @Override
  public BatchWrite toBatch() {
    // Check the options before the overwrite changes the table.
    CaseInsensitiveStringMap writerProperties = writerProperties();
    if (overwrite != null) {
      overwrite.run();
    }
    return new SpannerBatchWrite(
        this.info, writerProperties, this.spannerTypes, this.primaryKeyColumns);
  }

  @Override
  public StreamingWrite toStreaming() {
    if (overwrite != null) {
      throw SpannerStreamingWrite.completeModeNotSupported();
    }
    return new SpannerStreamingWrite(
        this.info, streamingWriterProperties(), this.spannerTypes, this.primaryKeyColumns);
  }

  /**
   * Returns the options for streaming writers. Spark 3.2 does not cluster streaming writes by
   * primary key, so {@code versionColumn} requires pre-clustered input. Overridden by Spark 3.3+.
   */
  protected CaseInsensitiveStringMap streamingWriterProperties() {
    SpannerUtils.requireClusteredVersionedInput(properties);
    return properties;
  }

  /**
   * Returns the options for the writers. When Spark clusters and sorts the input by primary key,
   * the options tell the writers so. Otherwise versionColumn needs input that the caller clustered
   * and sorted.
   *
   * <p>For a UUID primary key column, Spark's clustering does not keep the rows for a key together
   * unless the values have one case, which only the caller can promise with
   * inputClusteredByPrimaryKey=true. Without it, the writers track keys across batches, and
   * versionColumn is rejected, because versions of a key could reach Spanner from different tasks.
   */
  @VisibleForTesting
  protected CaseInsensitiveStringMap writerProperties() {
    if (!requirePkClustering) {
      SpannerUtils.requireClusteredVersionedInput(properties);
      return properties;
    }
    boolean callerClustered =
        properties
            .getOrDefault(SpannerUtils.INPUT_CLUSTERED_BY_PK_OPTION, "false")
            .equalsIgnoreCase("true");
    if (hasUuidPrimaryKey && !callerClustered) {
      if (SpannerUtils.hasNonBlankOption(properties, SpannerUtils.VERSION_COLUMN_OPTION)) {
        throw new SpannerConnectorException(
            SpannerErrorCode.INVALID_ARGUMENT,
            "versionColumn on a table whose primary key has a UUID column needs the UUID values in"
                + " one case, because Spark clusters strings case-sensitively and Spanner compares"
                + " UUIDs ignoring case. Write the values in lower case, for example with"
                + " lower(<column>), and set "
                + SpannerUtils.INPUT_CLUSTERED_BY_PK_OPTION
                + "=true.");
      }
      return properties;
    }
    Map<String, String> clustered = new HashMap<>(properties.asCaseSensitiveMap());
    clustered.keySet().removeIf(SpannerUtils.INPUT_CLUSTERED_BY_PK_OPTION::equalsIgnoreCase);
    clustered.put(SpannerUtils.INPUT_CLUSTERED_BY_PK_OPTION, "true");
    return new CaseInsensitiveStringMap(clustered);
  }

  @Override
  public Distribution requiredDistribution() {
    if (!requirePkClustering) {
      return Distributions.unspecified();
    }
    StructType dfSchema = info.schema();
    Expression[] pkExprs = new Expression[primaryKeyColumns.size()];
    for (int i = 0; i < primaryKeyColumns.size(); i++) {
      String dfColName = resolveDfColumnName(dfSchema, primaryKeyColumns.get(i));
      pkExprs[i] = Expressions.column(quoteColumnName(dfColName));
    }
    return Distributions.clustered(pkExprs);
  }

  @Override
  public SortOrder[] requiredOrdering() {
    if (!requirePkClustering) {
      return new SortOrder[0];
    }
    StructType dfSchema = info.schema();
    List<SortOrder> sortOrders = new ArrayList<>();
    for (String pkCol : primaryKeyColumns) {
      String dfColName = resolveDfColumnName(dfSchema, pkCol);
      sortOrders.add(
          Expressions.sort(
              Expressions.column(quoteColumnName(dfColName)),
              SortDirection.ASCENDING,
              NullOrdering.NULLS_FIRST));
    }
    if (SpannerUtils.hasNonBlankOption(properties, SpannerUtils.VERSION_COLUMN_OPTION)) {
      String dfVerColName =
          resolveDfColumnName(dfSchema, properties.get(SpannerUtils.VERSION_COLUMN_OPTION).trim());
      sortOrders.add(
          Expressions.sort(
              Expressions.column(quoteColumnName(dfVerColName)),
              SortDirection.ASCENDING,
              NullOrdering.NULLS_FIRST));
    }
    return sortOrders.toArray(new SortOrder[0]);
  }

  private static boolean hasUuidColumn(
      @Nullable Map<String, String> spannerTypes, @Nullable List<String> columns) {
    if (spannerTypes == null || columns == null) {
      return false;
    }
    for (String column : columns) {
      for (Map.Entry<String, String> entry : spannerTypes.entrySet()) {
        if (entry.getKey().equalsIgnoreCase(column)
            && SpannerTableSchema.isUuid(entry.getValue())) {
          return true;
        }
      }
    }
    return false;
  }

  private static String resolveDfColumnName(StructType dfSchema, String targetCol) {
    for (StructField field : dfSchema.fields()) {
      if (field.name().equalsIgnoreCase(targetCol)) {
        return field.name();
      }
    }
    return targetCol;
  }

  /** Quotes a column name so that Spark parses it as one name, whatever characters it has. */
  private static String quoteColumnName(String colName) {
    return "`" + colName.replace("`", "``") + "`";
  }
}
