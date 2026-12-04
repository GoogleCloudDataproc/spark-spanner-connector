// Copyright 2023 Google LLC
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

package com.google.cloud.spark.spanner.scan;

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerException;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.TransactionMutationLimitExceededException;
import com.google.cloud.spanner.connection.Connection;
import com.google.cloud.spark.spanner.SpannerConnectorException;
import com.google.cloud.spark.spanner.SpannerErrorCode;
import com.google.cloud.spark.spanner.SpannerInformationSchema;
import com.google.cloud.spark.spanner.SpannerTableSchema;
import com.google.cloud.spark.spanner.SpannerUtils;
import com.google.cloud.spark.spanner.SpannerWriteBuilder;
import com.google.cloud.spark.spanner.SparkFilterUtils;
import com.google.cloud.spark.spanner.binding.ParameterRegistry;
import com.google.cloud.spark.spanner.binding.SpannerTypeBinder;
import com.google.cloud.spark.spanner.planning.expression.LiteralExpr;
import com.google.cloud.spark.spanner.rendering.RenderResult;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ascii;
import com.google.common.base.Strings;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.spark.sql.connector.catalog.SupportsDelete;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.SupportsWrite;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.WriteBuilder;
import org.apache.spark.sql.sources.AlwaysFalse;
import org.apache.spark.sql.sources.AlwaysTrue;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * SpannerTable implements Table.
 */
public class SpannerTable implements Table, SupportsRead, SupportsWrite, SupportsDelete {

  private final String tableName;

  private final String instanceId;

  private final String databaseId;

  private final String projectId;
  private final boolean isPostgreSql;
  private final SpannerTableSchema dbSchema;
  private final @Nullable StructType dfSchema;

  /**
   * Catalog option that lets the catalog's tables accept DataFrames whose columns differ from the
   * table's, for partial-row, delete, and CDC writes. The connector then matches columns by name.
   */
  public static final String ACCEPT_ANY_SCHEMA_OPTION = "acceptAnySchema";

  private static final ImmutableSet<TableCapability> tableCapabilities =
      ImmutableSet.of(
          TableCapability.BATCH_READ,
          TableCapability.BATCH_WRITE,
          TableCapability.STREAMING_WRITE,
          TableCapability.TRUNCATE);
  private static final ImmutableSet<TableCapability> flexibleSchemaCapabilities =
      ImmutableSet.of(
          TableCapability.BATCH_READ,
          TableCapability.BATCH_WRITE,
          TableCapability.STREAMING_WRITE,
          TableCapability.TRUNCATE,
          TableCapability.ACCEPT_ANY_SCHEMA);
  private final CaseInsensitiveStringMap properties;
  protected Map<String, InterleaveTableMetadata> interleavedTables;

  private static final Logger log = LoggerFactory.getLogger(SpannerTable.class);

  public SpannerTable(Map<String, String> properties) {
    this(new CaseInsensitiveStringMap(properties), null);
  }

  public SpannerTable(CaseInsensitiveStringMap properties, StructType dfSchema) {
    this(
        SpannerUtils.getRequiredOption(properties, "projectId"),
        SpannerUtils.getRequiredOption(properties, "instanceId"),
        SpannerUtils.getRequiredOption(properties, "databaseId"),
        SpannerUtils.getRequiredOption(properties, "table"),
        properties,
        dfSchema);
  }

  private boolean checkIsPostgreSql(Connection conn) {
    boolean isPostgreSql;
    if (conn.getDialect().equals(Dialect.GOOGLE_STANDARD_SQL)) {
      isPostgreSql = false;
    } else if (conn.getDialect().equals(Dialect.POSTGRESQL)) {
      isPostgreSql = true;
    } else {
      throw new SpannerConnectorException(
          SpannerErrorCode.DATABASE_DIALECT_NOT_SUPPORTED,
          "The dialect used "
              + conn.getDialect()
              + " in the Spanner database "
              + this.databaseId
              + " is not supported.");
    }
    return isPostgreSql;
  }

  public SpannerTable(
      String projectId,
      String instanceId,
      String databaseId,
      String tableNameOption,
      CaseInsensitiveStringMap properties,
      StructType dfSchema) {
    Verify.verifyNotNull(projectId, "projectId");
    Verify.verifyNotNull(instanceId, "instanceId");
    Verify.verifyNotNull(databaseId, "databaseId");
    Verify.verifyNotNull(tableNameOption, "tableNameOption");
    Verify.verifyNotNull(properties, "properties");

    try (Connection conn =
        SpannerUtils.connectionFromProperties(
            projectId, instanceId, databaseId, properties.get("emulatorHost"))) {
      this.isPostgreSql = checkIsPostgreSql(conn);

      this.projectId = projectId;
      this.instanceId = instanceId;
      this.databaseId = databaseId;

      // Still get the DB schema for validation. The table name is the one that Spanner stores,
      // which SQL statements need: in PostgreSQL, it can differ from the table option.
      this.dbSchema = new SpannerTableSchema(conn, tableNameOption, isPostgreSql);
      this.tableName = this.dbSchema.name;
      this.dfSchema = dfSchema;

      Map<String, String> combinedProps = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
      combinedProps.putAll(properties.asCaseSensitiveMap());
      combinedProps.putAll(getOpenLineageDatasetProperties());
      combinedProps.put("table", tableName);
      this.properties = new CaseInsensitiveStringMap(combinedProps);

      this.interleavedTables = getInterleaving(conn);
    }
  }

  public static DataType ofSpannerStrType(String spannerStrType, boolean isNullable) {
    // Trim both ends of the string firstly, it could have come in as:
    // "   STRUCT<a STRING(10), b INT64>  "
    spannerStrType = spannerStrType.trim().toUpperCase();
    switch (spannerStrType) {
      case "BOOL":
        return DataTypes.BooleanType;

      case "BYTES":
        return DataTypes.BinaryType;

      case "DATE":
        return DataTypes.DateType;

      case "FLOAT64":
        return DataTypes.DoubleType;

      case "INT64":
        return DataTypes.LongType;

      case "JSON":
        return DataTypes.StringType;

      case "NUMERIC":
        return numericToCatalogDataType;

      case "STRING":
        return DataTypes.StringType;

      case "TIMESTAMP":
        return DataTypes.TimestampType;

      case "UUID":
        return DataTypes.StringType;
    }

    // STRING(MAX), STRING(10) are the correct type
    // definitions for STRING in Cloud Spanner.
    // Non-composite types like "STRING(N)" and "BYTES(N)"
    // can immediately be returned by prefix matching.
    if (spannerStrType.indexOf("STRING") == 0) {
      return DataTypes.StringType;
    }
    if (spannerStrType.indexOf("BYTES") == 0) {
      return DataTypes.BinaryType;
    }

    if (spannerStrType.indexOf("ARRAY") == 0) {
      // Sample argument: ARRAY<STRING(MAX)>
      int si = spannerStrType.indexOf("<");
      int se = spannerStrType.lastIndexOf(">");
      String str = spannerStrType.substring(si + 1, se);
      // At this point, str=STRING(MAX) or str=ARRAY<ARRAY<T>>
      // ARRAY<T>
      DataType innerDataType = SpannerTable.ofSpannerStrType(str, isNullable);
      return DataTypes.createArrayType(innerDataType, isNullable);
    }

    // Return NullType for non-supported fields.
    return DataTypes.NullType;
  }

  public static DataType ofSpannerStrTypePg(String spannerStrType, boolean isNullable) {
    spannerStrType = spannerStrType.trim().toLowerCase();
    switch (spannerStrType) {
      case "bool":
        return DataTypes.BooleanType;

      case "boolean":
        return DataTypes.BooleanType;

      case "bytea":
        return DataTypes.BinaryType;

      case "date":
        return DataTypes.DateType;

      case "float8":
        return DataTypes.DoubleType;

      case "double precision":
        return DataTypes.DoubleType;

      case "bigint":
        return DataTypes.LongType;

      case "int8":
        return DataTypes.LongType;

      case "jsonb":
        return DataTypes.StringType;

      case "numeric":
        return numericToCatalogDataType;

      case "decimal":
        return numericToCatalogDataType;

      case "character varying":
        return DataTypes.StringType;

      case "varchar":
        return DataTypes.StringType;

      case "text":
        return DataTypes.StringType;

      case "timestamp with time zone":
        return DataTypes.TimestampType;

      case "timestamptz":
        return DataTypes.TimestampType;

      case "spanner.commit_timestamp":
        return DataTypes.TimestampType;

      case "int":
        return DataTypes.IntegerType;

      case "uuid":
        return DataTypes.StringType;
    }

    Pattern pattern = Pattern.compile("\\[.*\\]");
    Matcher matcher = pattern.matcher(spannerStrType);
    if (matcher.find()) {
      // Sample argument: character varying[]
      int se = matcher.start();
      String str = spannerStrType.substring(0, se);

      DataType innerDataType = SpannerTable.ofSpannerStrTypePg(str, isNullable);
      return DataTypes.createArrayType(innerDataType, isNullable);
    }

    // character varying(MAX), character varying(10) are the correct type
    // definitions for STRING in Cloud Spanner.
    // Non-composite types like "character varying(N)" and "bytea(N)"
    // can immediately be returned by prefix matching.
    if (spannerStrType.indexOf("character varying") == 0
        || spannerStrType.indexOf("varchar") == 0
        || spannerStrType.indexOf("text") == 0) {
      return DataTypes.StringType;
    }
    if (spannerStrType.indexOf("bytea") == 0) {
      return DataTypes.BinaryType;
    }

    // Return NullType for non-supported fields.
    return DataTypes.NullType;
  }

  // Please see https://cloud.google.com/spanner/docs/storing-numeric-data#precision
  // We are using (decimalPrecision=38, scale=9)
  private static final DataType numericToCatalogDataType = DataTypes.createDecimalType(38, 9);

  @Override
  public StructType schema() {
    // Spark resolves reads against schema(), too, so a read that shares the options of a write
    // still gets the table's columns. As in 1.6.0, only enablePartialRowUpdates=true returns the
    // DataFrame schema. Spark accepts the other writes whose columns differ from the table's, such
    // as deletes, because capabilities() includes ACCEPT_ANY_SCHEMA for them.
    boolean partialRowUpdates =
        this.properties.getOrDefault("enablePartialRowUpdates", "false").equalsIgnoreCase("true");
    if (dfSchema != null && partialRowUpdates) {
      return this.dfSchema;
    }
    if ("true".equalsIgnoreCase(this.properties.get(SpannerUtils.CATALOG_INSERT_OPTION))
        && !"true".equalsIgnoreCase(this.properties.get(ACCEPT_ANY_SCHEMA_OPTION))) {
      return this.dbSchema.getWritableSchema();
    }
    return selectTableSchema(this.dbSchema.schema, this.dbSchema.getGeneratedColumns(), dfSchema);
  }

  /**
   * Returns the table schema that Spark resolves a read or write against.
   *
   * <p>Reads pass the inferred table schema (or a custom subset schema) as {@code dfSchema}, so
   * they keep every column, including STORED generated columns. Full-row writes pass a DataFrame
   * schema that covers every non-generated column of {@code tableSchema}: generated columns that it
   * omits are dropped, so that Spark does not require values that Spanner computes, while generated
   * columns that it includes are kept so write validation can accept them or explain why they are
   * rejected.
   */
  @VisibleForTesting
  public static StructType selectTableSchema(
      StructType tableSchema, Set<String> generatedColumns, @Nullable StructType dfSchema) {
    if (dfSchema == null || generatedColumns.isEmpty()) {
      return tableSchema;
    }
    Set<String> generated = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    generated.addAll(generatedColumns);
    Set<String> dfColumns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    dfColumns.addAll(Arrays.asList(dfSchema.fieldNames()));
    for (StructField field : tableSchema.fields()) {
      if (!generated.contains(field.name()) && !dfColumns.contains(field.name())) {
        return tableSchema;
      }
    }
    List<StructField> kept = new ArrayList<>();
    for (StructField field : tableSchema.fields()) {
      if (!generated.contains(field.name()) || dfColumns.contains(field.name())) {
        kept.add(field);
      }
    }
    return kept.size() == tableSchema.fields().length
        ? tableSchema
        : new StructType(kept.toArray(new StructField[0]));
  }

  public Map<String, String> getSpannerTypes() {
    return this.dbSchema.getSpannerTypes();
  }

  public List<String> getPrimaryKeyColumns() {
    return this.dbSchema.getPrimaryKeyColumns();
  }

  public Set<String> getGeneratedColumns() {
    return this.dbSchema.getGeneratedColumns();
  }

  public Set<String> getDefaultColumns() {
    return this.dbSchema.getDefaultColumns();
  }

  @Override
  public Set<TableCapability> capabilities() {
    if (SpannerUtils.usesCustomWriteSchema(this.properties)
        || "true".equalsIgnoreCase(this.properties.get(ACCEPT_ANY_SCHEMA_OPTION))) {
      return flexibleSchemaCapabilities;
    }
    return tableCapabilities;
  }

  @Override
  public String name() {
    return this.tableName;
  }

  @Override
  public ScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
    return new SpannerScanBuilder(this);
  }

  @Override
  public WriteBuilder newWriteBuilder(LogicalWriteInfo info) {
    CaseInsensitiveStringMap effectiveProperties = mergeWriteOptions(info);
    // Spark 4.1 and later fill the nullable columns that a DataFrame omits with nulls before they
    // call newWriteBuilder, so the partial-row checks use the DataFrame's own columns.
    StructType dataFrameSchema = this.dfSchema != null ? this.dfSchema : info.schema();
    Set<String> controlColumns = SpannerUtils.getControlColumns(effectiveProperties);
    if (SpannerUtils.isRecreateOverwriteMode(effectiveProperties)) {
      SpannerUtils.validateRecreateSchema(
          dataFrameSchema,
          this.tableName,
          effectiveProperties,
          controlColumns,
          this.isPostgreSql ? Dialect.POSTGRESQL : Dialect.GOOGLE_STANDARD_SQL);
    } else {
      validateAgainstExistingTable(info, dataFrameSchema, effectiveProperties, controlColumns);
    }

    Runnable existingTableValidation =
        () ->
            validateAgainstExistingTable(
                info, dataFrameSchema, effectiveProperties, controlColumns);
    WriteBuilder builder = createWriteBuilder(info, effectiveProperties, dataFrameSchema);
    if (builder instanceof SpannerWriteBuilder) {
      ((SpannerWriteBuilder) builder)
          .withExistingTableContext(this.dbSchema.schema, existingTableValidation);
    }
    return builder;
  }

  private void validateAgainstExistingTable(
      LogicalWriteInfo info,
      StructType dataFrameSchema,
      CaseInsensitiveStringMap effectiveProperties,
      Set<String> controlColumns) {
    Set<String> generatedColumns = this.dbSchema.getGeneratedColumns();
    List<String> primaryKeyColumns = this.dbSchema.getPrimaryKeyColumns();
    SpannerUtils.validateSchema(
        info.schema(),
        this.dbSchema.schema,
        this.tableName,
        controlColumns,
        generatedColumns,
        SpannerUtils.allowedGeneratedColumns(
            effectiveProperties, generatedColumns, primaryKeyColumns));
    SpannerUtils.validateIncrementalWriteOptions(
        dataFrameSchema,
        this.dbSchema.schema,
        primaryKeyColumns,
        this.tableName,
        effectiveProperties,
        generatedColumns,
        this.dbSchema.getDefaultColumns());
  }

  /**
   * Creates the write builder. {@code dataFrameSchema} is the DataFrame's own schema, with the
   * column metadata that Spark replaces in {@code info} when it resolves the write against the
   * table schema.
   */
  protected WriteBuilder createWriteBuilder(
      LogicalWriteInfo info,
      CaseInsensitiveStringMap effectiveProperties,
      StructType dataFrameSchema) {
    return new SpannerWriteBuilder(
        info,
        effectiveProperties,
        this.dbSchema.getSpannerTypes(),
        this.dbSchema.getPrimaryKeyColumns(),
        dataFrameSchema);
  }

  protected CaseInsensitiveStringMap mergeWriteOptions(LogicalWriteInfo info) {
    return mergeOptions(this.properties, info.options(), this.tableName);
  }

  /**
   * Overlays per-write options on the table options. Option names are compared ignoring case, so a
   * write option always replaces the table option with the same name.
   */
  @VisibleForTesting
  public static CaseInsensitiveStringMap mergeOptions(
      CaseInsensitiveStringMap tableOptions,
      @Nullable CaseInsensitiveStringMap writeOptions,
      String tableName) {
    if (writeOptions == null || writeOptions.isEmpty()) {
      return tableOptions;
    }
    Map<String, String> merged = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    merged.putAll(tableOptions.asCaseSensitiveMap());
    merged.putAll(writeOptions.asCaseSensitiveMap());
    merged.put("table", tableName);
    return new CaseInsensitiveStringMap(merged);
  }

  private static final boolean SPARK_HAS_V2_DELETE_PREDICATES = hasV2DeletePredicateApi();

  private static boolean hasV2DeletePredicateApi() {
    for (Method method : SupportsDelete.class.getMethods()) {
      if ("canDeleteWhere".equals(method.getName())
          && method.getParameterCount() == 1
          && !Filter[].class.equals(method.getParameterTypes()[0])) {
        return true;
      }
    }
    return false;
  }

  @Override
  public boolean canDeleteWhere(Filter[] filters) {
    if (SPARK_HAS_V2_DELETE_PREDICATES && !validatesV2DeletePredicates()) {
      return false;
    }
    return canTranslateDeleteFilters(filters, this.dbSchema.getColumnsMap(), this.isPostgreSql);
  }

  /**
   * Returns whether this table validates Spark 3.4+ DataSource V2 {@code Predicate} trees before
   * delegating {@code DELETE FROM} pushdown to V1 {@link Filter} translation. Overridden by {@code
   * Spark35SpannerTable}.
   */
  protected boolean validatesV2DeletePredicates() {
    return false;
  }

  /** Returns whether the connector can translate the filters of a DELETE to Spanner SQL. */
  @VisibleForTesting
  public static boolean canTranslateDeleteFilters(
      @Nullable Filter[] filters, @Nullable Map<String, StructField> fields, boolean isPostgreSql) {
    if (filters == null || fields == null || fields.isEmpty()) {
      return false;
    }
    for (Filter filter : filters) {
      if (filter == null) {
        return false;
      }
      // Spark 3.3 and later pass AlwaysTrue for a DELETE without a WHERE clause.
      if (filter instanceof AlwaysTrue || filter instanceof AlwaysFalse) {
        continue;
      }
      // A filter on a name that is not a column, such as a quoted name, cannot be translated.
      for (String column : filter.references()) {
        if (!hasColumn(fields, column)
            || (!isPostgreSql && hasUnsafeGoogleSqlIdentifierChars(column))) {
          return false;
        }
      }
      if (!SparkFilterUtils.isTopLevelFieldHandled(false, filter, fields, isPostgreSql)) {
        return false;
      }
    }
    return true;
  }

  private static boolean hasUnsafeGoogleSqlIdentifierChars(String identifier) {
    return identifier.indexOf('`') >= 0
        || identifier.indexOf('\\') >= 0
        || identifier.indexOf('\r') >= 0
        || identifier.indexOf('\n') >= 0
        || identifier.indexOf('\0') >= 0;
  }

  private static boolean hasColumn(Map<String, StructField> fields, String name) {
    return fields.keySet().stream().anyMatch(name::equalsIgnoreCase);
  }

  @Override
  public void deleteWhere(Filter[] filters) {
    if (SPARK_HAS_V2_DELETE_PREDICATES && !validatesV2DeletePredicates()) {
      throw new SpannerConnectorException(
          SpannerErrorCode.UNSUPPORTED,
          "DELETE FROM pushdown on Spark 3.4+ requires the spark-3.5-spanner (or newer)"
              + " connector jar so DataSource V2 predicates are validated before translation.");
    }
    if (this.dbSchema.getColumnsMap().isEmpty()) {
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT,
          "Cannot execute DELETE on table " + this.tableName + ": table schema has no columns.");
    }
    if (!canDeleteWhere(filters)) {
      throw new SpannerConnectorException(
          SpannerErrorCode.UNSUPPORTED,
          "Cannot translate one or more DELETE filters to Spanner SQL: "
              + Arrays.toString(filters));
    }
    // Spark combines the filters with AND.
    List<Filter> conditions = new ArrayList<>();
    for (Filter filter : filters) {
      if (filter instanceof AlwaysFalse) {
        log.info("DELETE on {} matches no rows.", this.tableName);
        return;
      }
      if (!(filter instanceof AlwaysTrue)) {
        conditions.add(filter);
      }
    }
    try (Spanner spanner = SpannerUtils.buildSpannerOptions(this.properties).getService()) {
      DatabaseClient dbClient =
          spanner.getDatabaseClient(
              DatabaseId.of(this.projectId, this.instanceId, this.databaseId));
      Statement deleteStmt =
          buildDeleteStatement(
              this.tableName,
              conditions.toArray(new Filter[0]),
              this.isPostgreSql,
              this.dbSchema.getColumnsMap());
      boolean forcePartitionedDml =
          conditions.isEmpty()
              || Boolean.parseBoolean(
                  this.properties.getOrDefault("deleteUsePartitionedDml", "false"));
      if (forcePartitionedDml) {
        long deletedCount = dbClient.executePartitionedUpdate(deleteStmt);
        log.info("Deleted {} rows from {} via Partitioned DML.", deletedCount, this.tableName);
      } else {
        try {
          Long deletedCount =
              dbClient.readWriteTransaction().run(tx -> tx.executeUpdate(deleteStmt));
          log.info("Deleted {} rows from {} via transactional DML.", deletedCount, this.tableName);
        } catch (SpannerException txErr) {
          if (isTransactionLimitExceeded(txErr)) {
            log.info(
                "Transactional DELETE on {} exceeded Spanner transaction limits; falling back to"
                    + " Partitioned DML.",
                this.tableName);
            long deletedCount = dbClient.executePartitionedUpdate(deleteStmt);
            log.info("Deleted {} rows from {} via Partitioned DML.", deletedCount, this.tableName);
          } else {
            throw txErr;
          }
        }
      }
    } catch (SpannerException e) {
      throw new SpannerConnectorException(
          SpannerErrorCode.SPANNER_FAILED_TO_EXECUTE_QUERY,
          "Error executing DELETE on table " + this.tableName,
          e);
    }
  }

  /**
   * Returns whether a transactional DML statement failed because the transaction exceeded Spanner's
   * mutation or resource limits, so the statement can run as Partitioned DML instead. Some client
   * versions report these errors as a plain {@link SpannerException}, so the message is checked as
   * well as the exception type.
   */
  @VisibleForTesting
  public static boolean isTransactionLimitExceeded(SpannerException e) {
    if (e instanceof TransactionMutationLimitExceededException) {
      return true;
    }
    String message = Ascii.toLowerCase(Strings.nullToEmpty(e.getMessage()));
    return e.getErrorCode() == ErrorCode.INVALID_ARGUMENT
        && (message.contains("too many mutations")
            || message.contains("mutation limit")
            || message.contains("resource limit"));
  }

  public static Statement buildDeleteStatement(
      String tableName, Filter[] filters, boolean isPostgreSql, Map<String, StructField> fields) {
    if (!canTranslateDeleteFilters(filters, fields, isPostgreSql)) {
      throw new SpannerConnectorException(
          SpannerErrorCode.UNSUPPORTED,
          "Cannot translate one or more DELETE filters to Spanner SQL: "
              + Arrays.toString(filters));
    }
    Dialect dialect = isPostgreSql ? Dialect.POSTGRESQL : Dialect.GOOGLE_STANDARD_SQL;
    SpannerInformationSchema infoSchema = SpannerInformationSchema.create(dialect);
    List<Filter> conditions = new ArrayList<>();
    for (Filter filter : filters) {
      if (filter instanceof AlwaysFalse) {
        return Statement.of(
            "DELETE FROM " + infoSchema.quoteIdentifier(tableName) + " WHERE false");
      }
      if (!(filter instanceof AlwaysTrue)) {
        conditions.add(filter);
      }
    }
    if (conditions.isEmpty()) {
      return infoSchema.truncateTableDml(tableName);
    }
    RenderResult compiled =
        SparkFilterUtils.compileFilters(
            conditions,
            isPostgreSql,
            fields,
            /* tableQualifier= */ null,
            ParameterRegistry.create(dialect));
    if (compiled.getSql().isEmpty()) {
      // Never delete every row for filters that did not translate.
      throw new SpannerConnectorException(
          SpannerErrorCode.UNSUPPORTED,
          "Cannot translate DELETE filters to Spanner SQL: " + conditions);
    }
    String sql =
        "DELETE FROM " + infoSchema.quoteIdentifier(tableName) + " WHERE " + compiled.getSql();
    Statement.Builder stmtBuilder = Statement.newBuilder(sql);
    for (Map.Entry<String, LiteralExpr> entry : compiled.getBindings().entrySet()) {
      SpannerTypeBinder.bind(stmtBuilder, entry.getKey(), entry.getValue(), dialect);
    }
    return stmtBuilder.build();
  }

  @Override
  public CaseInsensitiveStringMap properties() {
    return properties;
  }

  private Map<String, String> getOpenLineageDatasetProperties() {
    return ImmutableMap.of(
        "openlineage.dataset.name",
        String.format("%s/%s", databaseId, tableName),
        "openlineage.dataset.namespace",
        String.format("%s/%s", projectId, instanceId),
        "openlineage.dataset.storageDatasetFacet.storageLayer",
        "spanner");
  }

  private Map<String, InterleaveTableMetadata> getInterleaving(Connection connection) {
    Statement statement = SpannerInformationSchema.getInterleaving(checkIsPostgreSql(connection));
    try (ResultSet resultSet = connection.executeQuery(statement)) {
      Map<String, InterleaveTableMetadata> tables = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
      while (resultSet.next()) {
        final String tableName = resultSet.getString("table_name");
        InterleaveTableMetadata interleaveTableMetadata =
            new InterleaveTableMetadata(
                tableName,
                getNullableString(resultSet, "parent_table_name"),
                getNullableString(resultSet, "interleave_type"));
        tables.put(tableName, interleaveTableMetadata);
      }
      return tables;
    }
  }

  private static String getNullableString(ResultSet rs, String columnName) {
    return rs.isNull(columnName) ? null : rs.getString(columnName);
  }

  public String getDatabaseId() {
    return databaseId;
  }

  public String getInstanceId() {
    return instanceId;
  }

  public String getProjectId() {
    return projectId;
  }

  public boolean isPostgreSql() {
    return isPostgreSql;
  }

  public InterleaveTableMetadata getInterleavedTableMetadata() {
    log.info("getInterleavedTableMetadata retrieving tableName={}", this.tableName);
    InterleaveTableMetadata metadata = interleavedTables.get(this.tableName);
    log.info(metadata == null ? "metadata is null" : metadata.toString());
    return metadata;
  }
}
