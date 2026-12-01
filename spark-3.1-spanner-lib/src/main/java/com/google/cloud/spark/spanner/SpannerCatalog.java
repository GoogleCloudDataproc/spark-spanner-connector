// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.google.cloud.spark.spanner;

import com.google.api.gax.longrunning.OperationFuture;
import com.google.cloud.spanner.DatabaseAdminClient;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.ReadContext;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spark.spanner.graph.SpannerGraphBuilder;
import com.google.cloud.spark.spanner.scan.SpannerTable;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableMap;
import com.google.gson.Gson;
import com.google.gson.JsonSyntaxException;
import com.google.gson.reflect.TypeToken;
import com.google.spanner.admin.database.v1.UpdateDatabaseDdlMetadata;
import java.lang.reflect.InvocationTargetException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import javax.annotation.Nullable;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SpannerCatalog implements TableCatalog, AutoCloseable {
  public static final String GRAPH_IDENTIFIER_PREFIX = "__spanner_graph__";
  private static final Gson GSON = new Gson();

  public static final Metadata PRIMARY_KEY_METADATA =
      new MetadataBuilder().putBoolean(SpannerUtils.PRIMARY_KEY_TAG, true).build();
  private static final Logger log = LoggerFactory.getLogger(SpannerCatalog.class);

  // Version-specific SpannerTable subclasses, most specific first, with the oldest Spark version
  // that each needs. The first class that exists and that the running Spark supports is used, so a
  // newer version's jar on the classpath of an older Spark is ignored. Each class has the same
  // constructor as SpannerTable.
  private static final ImmutableMap<String, String> VERSIONED_TABLE_CLASSES =
      ImmutableMap.of(
          "com.google.cloud.spark.spanner.scan.Spark41SpannerTable", "4.1",
          "com.google.cloud.spark.spanner.scan.Spark35SpannerTable", "3.4",
          "com.google.cloud.spark.spanner.scan.Spark32SpannerTable", "3.2");

  private String catalogName;
  private CaseInsensitiveStringMap options;
  private Spanner spanner;
  private String projectId;
  private String instanceId;
  private String databaseId;
  private final ThreadLocal<Boolean> catalogInsertLoad = new ThreadLocal<>();

  // For testing purposes.
  protected Spanner createSpanner(CaseInsensitiveStringMap options) {
    return SpannerUtils.buildSpannerOptions(options).getService();
  }

  // For testing purposes.
  protected SpannerInformationSchema createSchemaInfo(Dialect dialect) {
    return SpannerInformationSchema.create(dialect);
  }

  @Override
  public void initialize(String name, CaseInsensitiveStringMap options) {
    this.catalogName = name;
    this.options = options;
    this.projectId = SpannerUtils.getRequiredOption(options, "projectId");
    this.instanceId = SpannerUtils.getRequiredOption(options, "instanceId");
    this.databaseId = SpannerUtils.getRequiredOption(options, "databaseId");
    this.spanner = createSpanner(options);
  }

  @Override
  public String name() {
    return catalogName;
  }

  @Override
  public Identifier[] listTables(String[] namespace) {
    if (namespace.length > 0) {
      log.warn("Invalid namespace for listing tables: {}", String.join(".", namespace));
      return new Identifier[0];
    }

    DatabaseClient dbClient = getDatabaseClient();

    try (ReadContext readContext = dbClient.readOnlyTransaction()) {
      Dialect dialect = dbClient.getDialect();
      return createSchemaInfo(dialect).listTables(readContext, namespace);
    } catch (Exception e) {
      log.error(
          "Error listing tables in namespace {}: {}", String.join(".", namespace), e.getMessage());
      return new Identifier[0];
    }
  }

  @Override
  public Table loadTable(Identifier ident) throws NoSuchTableException {
    if (ident.namespace().length != 0) {
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT,
          "Invalid identifier namespace: " + String.join(".", ident.namespace()));
    }
    if (isGraphIdentifier(ident)) {
      return factorySpannerGraph(ident);
    }
    if (!tableExists(ident)) {
      throw new NoSuchTableException(ident);
    }
    return factorySpannerTable(ident);
  }

  /**
   * Overrides {@code TableCatalog.loadTable(Identifier, Set<TableWritePrivilege>)} on Spark 3.4+.
   * When Spark resolves an {@code INSERT} or {@code DataFrameWriterV2} write, generated columns are
   * omitted from the table schema so Catalyst does not require values that Spanner computes, while
   * reads and {@code DELETE FROM} keep the full schema. Raw {@link Set} matches the JVM erasure of
   * {@code Set<TableWritePrivilege>} while compiling against Spark 3.1.
   */
  @SuppressWarnings("rawtypes")
  public Table loadTable(Identifier ident, @Nullable Set writePrivileges)
      throws NoSuchTableException {
    if (!hasInsertPrivilege(writePrivileges)) {
      return loadTable(ident);
    }
    Boolean previous = catalogInsertLoad.get();
    catalogInsertLoad.set(Boolean.TRUE);
    try {
      return loadTable(ident);
    } finally {
      if (previous == null) {
        catalogInsertLoad.remove();
      } else {
        catalogInsertLoad.set(previous);
      }
    }
  }

  @VisibleForTesting
  static boolean hasInsertPrivilege(@Nullable Set<?> writePrivileges) {
    if (writePrivileges == null) {
      return false;
    }
    for (Object privilege : writePrivileges) {
      if (privilege != null && "INSERT".equalsIgnoreCase(privilege.toString())) {
        return true;
      }
    }
    return false;
  }

  public static boolean isGraphIdentifier(Identifier ident) {
    return ident.name().startsWith(GRAPH_IDENTIFIER_PREFIX);
  }

  protected Table factorySpannerTable(Identifier ident) {
    return factorySpannerTable(ident, Boolean.TRUE.equals(catalogInsertLoad.get()));
  }

  protected Table factorySpannerTable(Identifier ident, boolean forCatalogInsert) {
    String table = ident.name();
    Verify.verifyNotNull(table, "table");

    CaseInsensitiveStringMap catalogTableOptions = buildCatalogTableOptions(forCatalogInsert);

    for (Map.Entry<String, String> versionedClass : VERSIONED_TABLE_CLASSES.entrySet()) {
      String className = versionedClass.getKey();
      if (!SparkVersion.isAtLeast(versionedClass.getValue())) {
        continue;
      }
      try {
        return (Table)
            Class.forName(className)
                .getConstructor(
                    String.class,
                    String.class,
                    String.class,
                    String.class,
                    CaseInsensitiveStringMap.class,
                    StructType.class)
                .newInstance(projectId, instanceId, databaseId, table, catalogTableOptions, null);
      } catch (InvocationTargetException e) {
        // The class exists but its constructor failed; a less specific class would fail too.
        Throwables.throwIfUnchecked(e.getCause());
        throw new IllegalStateException("Failed to create " + className, e.getCause());
      } catch (ReflectiveOperationException e) {
        // The connector jar for this Spark version does not include this class.
        log.debug("Skipping {} for catalog table {}: {}", className, table, e.toString());
      }
    }
    return new SpannerTable(projectId, instanceId, databaseId, table, catalogTableOptions, null);
  }

  @VisibleForTesting
  CaseInsensitiveStringMap buildCatalogTableOptions(boolean forCatalogInsert) {
    if (!forCatalogInsert) {
      return options;
    }
    Map<String, String> tableProps = new HashMap<>(options.asCaseSensitiveMap());
    tableProps.put(SpannerUtils.CATALOG_INSERT_OPTION, "true");
    return new CaseInsensitiveStringMap(tableProps);
  }

  protected Table factorySpannerGraph(Identifier ident) {
    String json = ident.name().substring(GRAPH_IDENTIFIER_PREFIX.length());
    if (json.isEmpty()) {
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT, "Graph identifier has no encoded properties");
    }
    Map<String, String> graphProps;
    try {
      graphProps = GSON.fromJson(json, new TypeToken<Map<String, String>>() {}.getType());
    } catch (JsonSyntaxException e) {
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT,
          "Malformed graph identifier JSON: " + e.getMessage(),
          e);
    }
    if (graphProps == null) {
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT, "Graph identifier decoded to null");
    }
    Map<String, String> allOptions = new HashMap<>(options.asCaseSensitiveMap());
    for (String key : SparkSpannerTableProviderBase.GRAPH_OPTION_KEYS) {
      String val = graphProps.get(key);
      if (val != null) {
        allOptions.put(key, val);
      }
    }
    return SpannerGraphBuilder.build(allOptions);
  }

  static StructType enrichSchemaWithPrimaryKeys(StructType schema, Map<String, String> properties) {
    String pkCols = properties.get("primaryKeys");
    if (pkCols == null || pkCols.isEmpty()) {
      return schema;
    }
    Set<String> pkSet = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    for (String col : pkCols.split(",")) {
      String trimmed = col.trim();
      if (!trimmed.isEmpty()) {
        pkSet.add(trimmed);
      }
    }
    StructField[] enrichedFields = new StructField[schema.fields().length];
    for (int i = 0; i < schema.fields().length; i++) {
      StructField field = schema.fields()[i];
      if (pkSet.contains(field.name())) {
        Metadata merged =
            new MetadataBuilder()
                .withMetadata(field.metadata())
                .putBoolean(SpannerUtils.PRIMARY_KEY_TAG, true)
                .build();
        enrichedFields[i] =
            new StructField(field.name(), field.dataType(), field.nullable(), merged);
      } else {
        enrichedFields[i] = field;
      }
    }
    return new StructType(enrichedFields);
  }

  @Override
  public Table createTable(
      Identifier ident, StructType schema, Transform[] partitions, Map<String, String> properties) {

    DatabaseClient dbClient = getDatabaseClient();
    Dialect dialect = dbClient.getDialect();
    SpannerInformationSchema schemaInfo = createSchemaInfo(dialect);
    StructType enrichedSchema = enrichSchemaWithPrimaryKeys(schema, properties);
    String ddl = schemaInfo.createTableDdl(ident, enrichedSchema);
    DatabaseAdminClient dbAdminClient = spanner.getDatabaseAdminClient();
    OperationFuture<Void, UpdateDatabaseDdlMetadata> op =
        dbAdminClient.updateDatabaseDdl(
            instanceId, databaseId, Collections.singletonList(ddl), null);

    try {
      op.get();
    } catch (ExecutionException | InterruptedException e) {
      throw new SpannerConnectorException(
          SpannerErrorCode.DDL_EXCEPTION,
          "Exception while creating table " + ident.name() + ": " + e.getMessage(),
          e);
    }

    return factorySpannerTable(ident);
  }

  @Override
  public boolean tableExists(Identifier ident) {
    if (ident.namespace().length > 0) {
      log.warn("Invalid namespace for listing tables: {}", String.join(".", ident.namespace()));
      return false;
    }

    String tableName = ident.name();

    DatabaseClient dbClient = getDatabaseClient();

    try (ReadContext readContext = dbClient.singleUse()) {
      Statement statement = createSchemaInfo(dbClient.getDialect()).tableExistsStatement(tableName);
      try (ResultSet resultSet = readContext.executeQuery(statement)) {
        return resultSet.next() && resultSet.getLong(0) > 0;
      }
    } catch (Exception e) {
      log.error("Error checking table existence {}: {}", tableName, e.getMessage());
      return false;
    }
  }

  @Override
  public Table alterTable(Identifier ident, TableChange... changes) {
    throw new UnsupportedOperationException("ALTER TABLE is not supported for SpannerCatalog");
  }

  @Override
  public boolean dropTable(Identifier ident) {
    if (ident.namespace().length > 0) {
      log.warn("Invalid namespace for dropping table: {}", String.join(".", ident.namespace()));
      return false;
    }
    DatabaseClient dbClient = getDatabaseClient();
    SpannerInformationSchema schemaInfo = createSchemaInfo(dbClient.getDialect());
    String storedTableName = resolveStoredTableName(dbClient, schemaInfo, ident.name());
    if (storedTableName == null) {
      return false;
    }

    DatabaseAdminClient dbAdminClient = spanner.getDatabaseAdminClient();
    OperationFuture<Void, UpdateDatabaseDdlMetadata> op =
        dbAdminClient.updateDatabaseDdl(
            instanceId,
            databaseId,
            Collections.singletonList(schemaInfo.dropTableDdl(storedTableName)),
            null);

    try {
      op.get();
      return true;
    } catch (ExecutionException | InterruptedException e) {
      log.warn("Exception while dropping table {}: {}", storedTableName, e.getMessage(), e);
    }
    return false;
  }

  @Nullable
  private String resolveStoredTableName(
      DatabaseClient dbClient, SpannerInformationSchema schemaInfo, String tableName) {
    Statement statement = schemaInfo.resolveTableNameStatement(tableName);
    if (statement == null) {
      return tableName;
    }
    try (ReadContext readContext = dbClient.singleUse()) {
      if (readContext == null) {
        return null;
      }
      try (ResultSet resultSet = readContext.executeQuery(statement)) {
        if (resultSet == null) {
          return null;
        }
        String resolved = null;
        while (resultSet.next()) {
          String candidate = resultSet.getString(0);
          if (tableName.equals(candidate)) {
            return candidate;
          }
          if (resolved == null) {
            resolved = candidate;
          }
        }
        return resolved;
      }
    } catch (Exception e) {
      log.warn("Error resolving stored table name for {}: {}", tableName, e.getMessage());
      return null;
    }
  }

  @Override
  public void renameTable(Identifier oldIdent, Identifier newIdent) {
    throw new UnsupportedOperationException("RENAME TABLE is not supported for SpannerCatalog");
  }

  private DatabaseClient getDatabaseClient() {
    return spanner.getDatabaseClient(DatabaseId.of(projectId, instanceId, databaseId));
  }

  @Override
  public void close() {
    if (spanner != null) {
      spanner.close();
    }
  }
}
