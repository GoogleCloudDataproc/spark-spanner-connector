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

import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.connection.Connection;
import com.google.cloud.spark.spanner.scan.SpannerTable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

public class SpannerTableSchema {

  private static final String QUERY_PREFIX =
      "SELECT COLUMN_NAME, IS_NULLABLE='YES' AS ISNULLABLE, SPANNER_TYPE, "
          + "IS_GENERATED='ALWAYS' AS ISGENERATED, TABLE_NAME, "
          + "(COLUMN_DEFAULT IS NOT NULL OR IS_IDENTITY = 'YES') AS HASDEFAULT "
          + "FROM INFORMATION_SCHEMA.COLUMNS WHERE ";
  private static final String QUERY_SUFFIX = " ORDER BY ORDINAL_POSITION";
  // The queries match only tables in the default schema, not tables with the same name in named
  // schemas or the INFORMATION_SCHEMA and SPANNER_SYS views.
  private static final String GOOGLESQL_SCHEMA =
      QUERY_PREFIX + "TABLE_SCHEMA = '' AND UPPER(TABLE_NAME)=UPPER(@tableName)" + QUERY_SUFFIX;
  private static final String POSTGRESQL_SCHEMA =
      QUERY_PREFIX + "columns.table_schema = 'public' AND columns.table_name=$1" + QUERY_SUFFIX;

  private final Map<String, StructField> columns;

  // The table name that Spanner stores. SQL statements use it, because it can differ from the name
  // that the table was looked up by.
  public final String name;
  // Spark schema of the table (includes generated columns for reads)
  public final StructType schema;
  // Spark schema of writable (non-generated) columns
  public final StructType writableSchema;

  // Maps column names of the table to Spanner types.
  // Note: this must be serializable so it can be passed to the executor nodes.
  public final Map<String, String> spannerTypes;

  // Ordered primary key column names in Spanner ORDINAL_POSITION order.
  public final List<String> primaryKeyColumns;

  // Case-insensitive set of generated column names (excluded from required writable columns).
  public final Set<String> generatedColumns;

  // Case-insensitive set of column names with a DEFAULT expression or IDENTITY sequence.
  public final Set<String> defaultColumns;

  static Statement buildSchemaQuery(String tableName, boolean isPostgreSql) {
    if (isPostgreSql) {
      return Statement.newBuilder(POSTGRESQL_SCHEMA).bind("p1").to(tableName).build();
    } else {
      return Statement.newBuilder(GOOGLESQL_SCHEMA).bind("tableName").to(tableName).build();
    }
  }

  public SpannerTableSchema(Connection conn, String tableName, boolean isPostgreSql) {
    this.columns = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    // 1. Get the columns of the table. PostgreSQL compares table names exactly. The exact name
    // matches tables created with a quoted mixed-case name, and PostgreSQL stores unquoted names in
    // lower case, so try that next. GoogleSQL compares names ignoring case. The primary key lookup
    // and the name field use the name that Spanner stores.
    String storedTableName = tableName;
    List<Struct> columnRows = queryColumns(conn, tableName, isPostgreSql);
    String lowerCaseTableName = tableName.toLowerCase(Locale.ROOT);
    if (columnRows.isEmpty() && isPostgreSql && !lowerCaseTableName.equals(tableName)) {
      List<Struct> lowerCaseRows = queryColumns(conn, lowerCaseTableName, isPostgreSql);
      if (!lowerCaseRows.isEmpty()) {
        storedTableName = lowerCaseTableName;
        columnRows = lowerCaseRows;
      }
    }
    if (!columnRows.isEmpty() && columnRows.get(0).getColumnCount() > 4) {
      storedTableName = columnRows.get(0).getString(4);
    }
    this.name = storedTableName;

    // 2. Get the primary keys for the table in ORDINAL_POSITION order.
    List<String> orderedPrimaryKeys = queryPrimaryKeys(conn, storedTableName, isPostgreSql);
    this.primaryKeyColumns = Collections.unmodifiableList(orderedPrimaryKeys);
    Set<String> primaryKeys = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    primaryKeys.addAll(orderedPrimaryKeys);

    // 3. Build the schema. Each column row has the fields
    //       COLUMN_NAME, IS_NULLABLE, SPANNER_TYPE, IS_GENERATED, TABLE_NAME, HASDEFAULT
    StructType schema = new StructType();
    StructType writableSchema = new StructType();
    Map<String, String> spannerTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    Set<String> generatedCols = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    Set<String> defaultCols = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    for (Struct row : columnRows) {
      String columnName = row.getString(0);
      boolean isPrimaryKey = primaryKeys.contains(columnName);
      boolean isGenerated = row.getColumnCount() >= 4 && !row.isNull(3) && row.getBoolean(3);
      boolean hasDefault = row.getColumnCount() >= 6 && !row.isNull(5) && row.getBoolean(5);
      StructField structField =
          getSparkStructField(
              columnName,
              row.getString(2),
              row.getBoolean(1),
              isPostgreSql,
              isPrimaryKey,
              isGenerated);
      schema = schema.add(structField);
      if (isGenerated) {
        generatedCols.add(columnName);
      } else {
        writableSchema = writableSchema.add(structField);
      }
      if (hasDefault) {
        defaultCols.add(columnName);
      }

      this.columns.put(columnName, structField);
      spannerTypes.put(columnName, row.getString(2));
    }
    this.schema = schema;
    this.writableSchema = writableSchema;
    this.spannerTypes = spannerTypes;
    this.generatedColumns = Collections.unmodifiableSet(generatedCols);
    this.defaultColumns = Collections.unmodifiableSet(defaultCols);
  }

  private static List<Struct> queryColumns(
      Connection conn, String tableName, boolean isPostgreSql) {
    List<Struct> rows = new ArrayList<>();
    try (final ResultSet rs = conn.executeQuery(buildSchemaQuery(tableName, isPostgreSql))) {
      while (rs.next()) {
        rows.add(rs.getCurrentRowAsStruct());
      }
    }
    return rows;
  }

  static Statement buildPrimaryKeyQuery(String tableName, boolean isPostgreSql) {
    if (isPostgreSql) {
      String sql =
          "SELECT kcu.COLUMN_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS AS tc JOIN"
              + " INFORMATION_SCHEMA.KEY_COLUMN_USAGE AS kcu ON tc.CONSTRAINT_NAME ="
              + " kcu.CONSTRAINT_NAME AND tc.TABLE_NAME = kcu.TABLE_NAME AND tc.TABLE_SCHEMA ="
              + " kcu.TABLE_SCHEMA WHERE tc.TABLE_NAME = $1 AND tc.CONSTRAINT_TYPE = 'PRIMARY KEY'"
              + " AND tc.TABLE_SCHEMA = 'public' ORDER BY kcu.ORDINAL_POSITION";
      return Statement.newBuilder(sql).bind("p1").to(tableName).build();
    }
    String sql =
        "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.INDEX_COLUMNS WHERE TABLE_SCHEMA = '' AND "
            + "INDEX_NAME = 'PRIMARY_KEY' AND UPPER(TABLE_NAME) = UPPER(@tableName) "
            + "ORDER BY ORDINAL_POSITION";
    return Statement.newBuilder(sql).bind("tableName").to(tableName).build();
  }

  private static List<String> queryPrimaryKeys(
      Connection conn, String tableName, boolean isPostgreSql) {
    Statement stmt = buildPrimaryKeyQuery(tableName, isPostgreSql);
    List<String> primaryKeys = new ArrayList<>();
    try (final ResultSet rs = conn.executeQuery(stmt)) {
      while (rs.next()) {
        primaryKeys.add(rs.getString(0));
      }
    }
    return primaryKeys;
  }

  public static StructField getSparkStructField(
      String name, String spannerType, boolean isNullable, boolean isPostgreSql) {
    return getSparkStructField(name, spannerType, isNullable, isPostgreSql, false);
  }

  public static StructField getSparkStructField(
      String name,
      String spannerType,
      boolean isNullable,
      boolean isPostgreSql,
      boolean isPrimaryKey) {
    return getSparkStructField(name, spannerType, isNullable, isPostgreSql, isPrimaryKey, false);
  }

  public static StructField getSparkStructField(
      String name,
      String spannerType,
      boolean isNullable,
      boolean isPostgreSql,
      boolean isPrimaryKey,
      boolean isGenerated) {
    DataType catalogType =
        isPostgreSql
            ? SpannerTable.ofSpannerStrTypePg(spannerType, isNullable)
            : SpannerTable.ofSpannerStrType(spannerType, isNullable);
    MetadataBuilder metadataBuilder = new MetadataBuilder();
    if (isJson(spannerType)) {
      metadataBuilder.putString(SpannerUtils.COLUMN_TYPE, "json");
    } else if (isJsonb(spannerType)) {
      metadataBuilder.putString(SpannerUtils.COLUMN_TYPE, "jsonb");
    } else if (isUuid(spannerType)) {
      metadataBuilder.putString(SpannerUtils.COLUMN_TYPE, "uuid");
    }
    if (isPrimaryKey) {
      metadataBuilder.putBoolean(SpannerUtils.PRIMARY_KEY_TAG, true);
    }
    if (isGenerated) {
      metadataBuilder.putBoolean(SpannerUtils.GENERATED_COLUMN_TAG, true);
    }
    return new StructField(name, catalogType, isNullable, metadataBuilder.build());
  }

  public StructField getStructFieldForColumn(String columnName) {
    return Objects.requireNonNull(columns.get(columnName));
  }

  public Map<String, String> getSpannerTypes() {
    return Collections.unmodifiableMap(spannerTypes);
  }

  public List<String> getPrimaryKeyColumns() {
    return primaryKeyColumns;
  }

  public Set<String> getGeneratedColumns() {
    return generatedColumns;
  }

  public Set<String> getDefaultColumns() {
    return defaultColumns;
  }

  public StructType getWritableSchema() {
    return writableSchema;
  }

  public Map<String, StructField> getColumnsMap() {
    return Collections.unmodifiableMap(columns);
  }

  public static boolean isJson(String spannerStrType) {
    return "json".equalsIgnoreCase(spannerStrType.trim());
  }

  public static boolean isJsonb(String spannerStrType) {
    return "jsonb".equalsIgnoreCase(spannerStrType.trim());
  }

  public static boolean isUuid(String spannerStrType) {
    return "uuid".equalsIgnoreCase(spannerStrType.trim());
  }
}
