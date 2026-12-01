// Copyright 2025 Google LLC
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

import com.google.cloud.spanner.DatabaseAdminClient;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerException;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spark.spanner.scan.SpannerTable;
import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import javax.annotation.Nullable;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.write.BatchWrite;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.SupportsTruncate;
import org.apache.spark.sql.connector.write.WriteBuilder;
import org.apache.spark.sql.connector.write.streaming.StreamingWrite;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SpannerWriteBuilder implements WriteBuilder, SupportsTruncate {

  private static final Logger log = LoggerFactory.getLogger(SpannerWriteBuilder.class);
  protected final LogicalWriteInfo info;
  protected final CaseInsensitiveStringMap properties;
  protected final StructType schema;
  protected Map<String, String> spannerTypes;
  protected final List<String> primaryKeyColumns;
  // The DataFrame's own schema. Spark replaces a column's metadata, such as spanner.primaryKey,
  // with the table's when it resolves the write against the table schema, so info.schema() may
  // not have the DataFrame's metadata.
  private final StructType dataFrameSchema;
  // The existing table's Spark schema and deferred validation, used when overwriteMode=recreate is
  // set: truncate() compares DataFrame column types against existingTableSchema before carrying
  // over spannerTypes, and non-overwrite writes still run existingTableValidation.
  @Nullable private StructType existingTableSchema;
  @Nullable private Runnable existingTableValidation;
  // Set by truncate(). The table is emptied or recreated only when the batch write starts.
  private boolean overwriteRequested = false;
  // For overwriteMode=recreate, the primary key columns of the new table, set by truncate().
  @Nullable private List<String> recreatedPrimaryKey;

  public SpannerWriteBuilder(
      LogicalWriteInfo info,
      CaseInsensitiveStringMap properties,
      Map<String, String> spannerTypes) {
    this(info, properties, spannerTypes, Collections.emptyList());
  }

  public SpannerWriteBuilder(
      LogicalWriteInfo info,
      CaseInsensitiveStringMap properties,
      Map<String, String> spannerTypes,
      List<String> primaryKeyColumns) {
    this(info, properties, spannerTypes, primaryKeyColumns, info.schema());
  }

  public SpannerWriteBuilder(
      LogicalWriteInfo info,
      CaseInsensitiveStringMap properties,
      Map<String, String> spannerTypes,
      List<String> primaryKeyColumns,
      StructType dataFrameSchema) {
    this.info = info;
    this.properties = properties;
    this.schema = info.schema();
    this.spannerTypes = spannerTypes;
    this.primaryKeyColumns =
        primaryKeyColumns != null ? primaryKeyColumns : Collections.emptyList();
    this.dataFrameSchema = dataFrameSchema;
  }

  /**
   * Attaches the existing table's Spark schema and deferred schema validation for writes created by
   * {@link SpannerTable}. When {@code truncate()} is not called (for example, {@code
   * SaveMode.Append} sharing options that include {@code overwriteMode=recreate}), the write still
   * validates against the existing table before running.
   */
  public SpannerWriteBuilder withExistingTableContext(
      @Nullable StructType existingTableSchema, @Nullable Runnable existingTableValidation) {
    this.existingTableSchema = existingTableSchema;
    this.existingTableValidation = existingTableValidation;
    return this;
  }

  @Override
  public BatchWrite buildForBatch() {
    SpannerUtils.requireClusteredVersionedInput(this.properties);
    Runnable overwrite = requestedOverwrite();
    if (overwrite != null) {
      overwrite.run();
    }
    return new SpannerBatchWrite(this.info, this.properties, this.spannerTypes, writeKeyColumns());
  }

  @Override
  public StreamingWrite buildForStreaming() {
    if (requestedOverwrite() != null) {
      throw SpannerStreamingWrite.completeModeNotSupported();
    }
    // Spark 3.1 does not cluster streaming writes by primary key.
    SpannerUtils.requireClusteredVersionedInput(this.properties);
    return new SpannerStreamingWrite(
        this.info, this.properties, this.spannerTypes, this.primaryKeyColumns);
  }

  /**
   * Returns the primary key columns that the writers use: the new table's for
   * overwriteMode=recreate, and otherwise the table's.
   */
  protected List<String> writeKeyColumns() {
    return recreatedPrimaryKey != null ? recreatedPrimaryKey : primaryKeyColumns;
  }

  /**
   * Returns the action that empties or recreates the table for {@code SaveMode.Overwrite}, or null
   * if truncate() was not called. Spark calls truncate() while it plans the query, for example for
   * {@code EXPLAIN}, so the action runs only when the batch write starts.
   */
  @Nullable
  protected Runnable requestedOverwrite() {
    if (!overwriteRequested) {
      if (this.existingTableValidation != null) {
        this.existingTableValidation.run();
      }
      return null;
    }
    if ("recreate".equalsIgnoreCase(this.properties.getOrDefault("overwriteMode", "truncate"))) {
      return () -> recreateTable(this.properties);
    }
    return () -> truncateTable(this.properties);
  }

  @Override
  public WriteBuilder truncate() {
    // Overwrite first empties or recreates the whole table, so deletes and updates would find no
    // rows to change. Partial-row writes insert new rows, whose omitted columns get their defaults.
    Mutation.Op mutationType = SpannerUtils.parseMutationType(this.properties);
    if (mutationType == Mutation.Op.DELETE) {
      throw unsupportedOverwrite("mutationType=delete");
    }
    if (mutationType == Mutation.Op.UPDATE) {
      throw unsupportedOverwrite("mutationType=update");
    }
    if (SpannerUtils.hasNonBlankOption(this.properties, SpannerUtils.OPERATION_COLUMN_OPTION)) {
      // CDC streams delete and update existing rows, too.
      throw unsupportedOverwrite(SpannerUtils.OPERATION_COLUMN_OPTION);
    }
    if (SpannerUtils.hasNonBlankOption(this.properties, SpannerUtils.VERSION_COLUMN_OPTION)
        && "recreate".equalsIgnoreCase(this.properties.getOrDefault("overwriteMode", "truncate"))) {
      // The version column is not a table column, so it must not become one in the new table.
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT,
          "overwriteMode=recreate is not supported with versionColumn. Use"
              + " overwriteMode=truncate.");
    }
    if (SpannerUtils.hasNonBlankOption(
            this.properties, SpannerUtils.COMMIT_TIMESTAMP_COLUMNS_OPTION)
        && "recreate".equalsIgnoreCase(this.properties.getOrDefault("overwriteMode", "truncate"))) {
      // The new table would be built from the DataFrame, without allow_commit_timestamp.
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT,
          "overwriteMode=recreate is not supported with commitTimestampColumns. Use"
              + " overwriteMode=truncate.");
    }
    String overwriteMode = this.properties.getOrDefault("overwriteMode", "truncate");
    if (overwriteMode.equalsIgnoreCase("recreate")) {
      this.spannerTypes =
          recreatedSpannerTypes(this.dataFrameSchema, this.existingTableSchema, this.spannerTypes);
      // A DataFrame without a primary key column fails here, before the table is dropped.
      this.recreatedPrimaryKey =
          recreatedPrimaryKey(withTableColumnNames(this.dataFrameSchema), this.primaryKeyColumns);
    } else if (!overwriteMode.equalsIgnoreCase("truncate")) {
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT,
          "Unsupported overwriteMode '"
              + overwriteMode
              + "'. Supported modes are 'recreate' and 'truncate'.");
    }
    this.overwriteRequested = true;
    return this;
  }

  private static SpannerConnectorException unsupportedOverwrite(String option) {
    return new SpannerConnectorException(
        SpannerErrorCode.INVALID_ARGUMENT,
        "SaveMode.Overwrite is not supported with " + option + ". Use SaveMode.Append.");
  }

  private void recreateTable(CaseInsensitiveStringMap opts) {
    String projectId = SpannerUtils.getRequiredOption(opts, "projectId");
    String instanceId = SpannerUtils.getRequiredOption(opts, "instanceId");
    String databaseId = SpannerUtils.getRequiredOption(opts, "databaseId");
    String tableName = SpannerUtils.getRequiredOption(opts, "table");

    try (Spanner spanner = SpannerUtils.buildSpannerOptions(opts).getService()) {
      DatabaseAdminClient dbAdminClient = spanner.getDatabaseAdminClient();
      Dialect dialect = dbAdminClient.getDatabase(instanceId, databaseId).getDialect();
      SpannerInformationSchema schemaInfo = SpannerInformationSchema.create(dialect);

      // Build the CREATE TABLE statement before dropping the table, so that a DataFrame schema that
      // cannot define the table leaves it intact. Use this.schema (info.schema()) rather than
      // this.dataFrameSchema here: Spark passes df.schema.asNullable to TableProvider.getTable,
      // whereas ACCEPT_ANY_SCHEMA keeps the DataFrame's exact columns, order, and NOT NULL flags on
      // info.schema(). Columns whose Spark type still matches the old table keep their Spanner
      // types, such as JSON and UUID, which the writers convert values to.
      Identifier ident = Identifier.of(new String[0], tableName);
      String createDdl =
          schemaInfo.createTableDdl(
              ident, withTableColumnNames(this.schema), writeKeyColumns(), this.spannerTypes);
      String dropDdl = schemaInfo.dropTableDdl(tableName);
      dbAdminClient
          .updateDatabaseDdl(instanceId, databaseId, Collections.singletonList(dropDdl), null)
          .get();
      dbAdminClient
          .updateDatabaseDdl(instanceId, databaseId, Collections.singletonList(createDdl), null)
          .get();

    } catch (InterruptedException | ExecutionException e) {
      throw new SpannerConnectorException(
          SpannerErrorCode.DDL_EXCEPTION, "Error recreating table " + tableName, e);
    }
  }

  /**
   * Returns the entries of {@code existingSpannerTypes} whose columns still appear in {@code
   * dataFrameSchema} with a compatible Spark type, so that {@code overwriteMode=recreate} preserves
   * column types such as JSON and UUID without carrying stale types or names onto columns whose
   * Spark type changed.
   */
  @VisibleForTesting
  static Map<String, String> recreatedSpannerTypes(
      StructType dataFrameSchema,
      @Nullable StructType existingTableSchema,
      @Nullable Map<String, String> existingSpannerTypes) {
    Map<String, String> kept = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    if (existingSpannerTypes == null || existingSpannerTypes.isEmpty()) {
      return kept;
    }
    Map<String, StructField> existingFields = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    if (existingTableSchema != null) {
      for (StructField field : existingTableSchema.fields()) {
        existingFields.put(field.name(), field);
      }
    }
    Map<String, Map.Entry<String, String>> canonicalTypes =
        new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (Map.Entry<String, String> entry : existingSpannerTypes.entrySet()) {
      canonicalTypes.put(entry.getKey(), entry);
    }
    for (StructField dfField : dataFrameSchema.fields()) {
      Map.Entry<String, String> existingEntry = canonicalTypes.get(dfField.name());
      if (existingEntry == null) {
        continue;
      }
      DataType existingSparkType;
      StructField existingField = existingFields.get(dfField.name());
      if (existingField != null) {
        existingSparkType = existingField.dataType();
      } else if (existingTableSchema == null) {
        existingSparkType =
            SpannerTable.ofSpannerStrType(existingEntry.getValue(), dfField.nullable());
        if (existingSparkType.equals(DataTypes.NullType)) {
          existingSparkType =
              SpannerTable.ofSpannerStrTypePg(existingEntry.getValue(), dfField.nullable());
        }
      } else {
        continue;
      }
      if (SpannerUtils.isWriteTypeCompatible(dfField.dataType(), existingSparkType)) {
        kept.put(existingEntry.getKey(), existingEntry.getValue());
      }
    }
    return kept;
  }

  /**
   * Returns the primary key columns of the table that overwriteMode=recreate creates, in key order.
   * DataFrame columns with {@code spanner.primaryKey} metadata define a new primary key, in
   * DataFrame order. Otherwise, and when they are the table's primary key columns (as in rows read
   * from Spanner), the new table keeps the table's primary key in its key order, and a key column
   * that the DataFrame lacks fails the write.
   */
  @VisibleForTesting
  static List<String> recreatedPrimaryKey(StructType schema, List<String> primaryKeyColumns) {
    List<String> taggedColumns = new ArrayList<>();
    for (StructField field : schema.fields()) {
      if (field.metadata().contains(SpannerUtils.PRIMARY_KEY_TAG)
          && field.metadata().getBoolean(SpannerUtils.PRIMARY_KEY_TAG)) {
        taggedColumns.add(field.name());
      }
    }
    Set<String> tableKey = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    tableKey.addAll(primaryKeyColumns);
    Set<String> taggedKey = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    taggedKey.addAll(taggedColumns);
    if (!taggedKey.isEmpty() && !taggedKey.equals(tableKey)) {
      return taggedColumns;
    }
    List<String> keyColumns = new ArrayList<>();
    for (String keyColumn : primaryKeyColumns) {
      String column = null;
      for (StructField field : schema.fields()) {
        if (column == null && field.name().equalsIgnoreCase(keyColumn)) {
          column = field.name();
        }
      }
      if (column == null) {
        throw new SpannerConnectorException(
            SpannerErrorCode.INVALID_ARGUMENT,
            "overwriteMode=recreate needs the primary key column '"
                + keyColumn
                + "' in the DataFrame.");
      }
      keyColumns.add(column);
    }
    return keyColumns;
  }

  /**
   * Returns {@code schema} with each column named as in the table, so that a recreated table has
   * the column names that the writers use.
   */
  private StructType withTableColumnNames(StructType schema) {
    StructField[] fields = new StructField[schema.fields().length];
    for (int i = 0; i < fields.length; i++) {
      StructField field = schema.fields()[i];
      fields[i] =
          new StructField(
              SpannerWriterUtils.resolveCanonicalColumnName(this.spannerTypes, field.name()),
              field.dataType(),
              field.nullable(),
              field.metadata());
    }
    return new StructType(fields);
  }

  private void truncateTable(CaseInsensitiveStringMap opts) {
    String projectId = SpannerUtils.getRequiredOption(opts, "projectId");
    String instanceId = SpannerUtils.getRequiredOption(opts, "instanceId");
    String databaseId = SpannerUtils.getRequiredOption(opts, "databaseId");
    String tableName = SpannerUtils.getRequiredOption(opts, "table");

    try (Spanner spanner = SpannerUtils.buildSpannerOptions(opts).getService()) {
      DatabaseClient dbClient =
          spanner.getDatabaseClient(DatabaseId.of(projectId, instanceId, databaseId));
      Dialect dialect = dbClient.getDialect();

      SpannerInformationSchema informationSchema = SpannerInformationSchema.create(dialect);

      truncateTable(dbClient, tableName, informationSchema);
    } catch (SpannerException e) {
      throw new SpannerConnectorException(
          SpannerErrorCode.SPANNER_FAILED_TO_EXECUTE_QUERY,
          "Error truncating table " + tableName,
          e);
    }
  }

  private long truncateTable(
      DatabaseClient dbClient, String tableName, SpannerInformationSchema informationSchema) {

    Statement statement = informationSchema.truncateTableDml(tableName);

    try {
      // Execute partitioned update. This is a blocking call.
      long deletedRowCount = dbClient.executePartitionedUpdate(statement);
      log.info("Successfully deleted " + deletedRowCount + " rows.");
      return deletedRowCount;

    } catch (SpannerException e) {
      log.error("Failed to execute Partitioned DML on table: " + tableName, e);
      throw e;
    }
  }
}
