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

package com.google.cloud.spark.spanner;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.ResultSets;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.Type;
import com.google.cloud.spanner.Value;
import com.google.cloud.spanner.connection.Connection;
import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.List;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.stubbing.Answer;

/** Unit tests for SpannerTableSchema.buildSchemaQuery() */
@RunWith(JUnit4.class)
public class SpannerTableSchemaTest {

  private static final Type PRIMARY_KEY_ROW_TYPE =
      Type.struct(Type.StructField.of("COLUMN_NAME", Type.string()));
  private static final Type SCHEMA_ROW_TYPE =
      Type.struct(
          Type.StructField.of("COLUMN_NAME", Type.string()),
          Type.StructField.of("ISNULLABLE", Type.bool()),
          Type.StructField.of("SPANNER_TYPE", Type.string()),
          Type.StructField.of("ISGENERATED", Type.bool()),
          Type.StructField.of("TABLE_NAME", Type.string()));

  private static ResultSet primaryKeyRows(String... columnNames) {
    ImmutableList.Builder<Struct> rows = ImmutableList.builder();
    for (String columnName : columnNames) {
      rows.add(Struct.newBuilder().set("COLUMN_NAME").to(columnName).build());
    }
    return ResultSets.forRows(PRIMARY_KEY_ROW_TYPE, rows.build());
  }

  private static Struct schemaRow(
      String name, boolean nullable, String spannerType, String tableName) {
    return Struct.newBuilder()
        .set("COLUMN_NAME")
        .to(name)
        .set("ISNULLABLE")
        .to(nullable)
        .set("SPANNER_TYPE")
        .to(spannerType)
        .set("ISGENERATED")
        .to(false)
        .set("TABLE_NAME")
        .to(tableName)
        .build();
  }

  @Test
  public void testBuildSchemaQuery_googleSql_usesCaseInsensitiveComparison() {
    Statement stmt = SpannerTableSchema.buildSchemaQuery("MyTable", false);
    String query = stmt.getSql();

    // Verify GoogleSQL uses UPPER() for case-insensitive table name comparison
    assertThat(query).contains("UPPER(TABLE_NAME)=UPPER(@tableName)");
    // Only the default schema, not named schemas or INFORMATION_SCHEMA views with the same name.
    assertThat(query).contains("TABLE_SCHEMA = ''");
  }

  @Test
  public void testBuildSchemaQuery_googleSql_differentCasing() {
    // Test with different table name casings
    Statement stmt1 = SpannerTableSchema.buildSchemaQuery("mytable", false);
    Statement stmt2 = SpannerTableSchema.buildSchemaQuery("MyTable", false);
    Statement stmt3 = SpannerTableSchema.buildSchemaQuery("MYTABLE", false);

    // All should generate the same query structure with UPPER()
    assertThat(stmt1.getSql()).contains("UPPER(TABLE_NAME)=UPPER(@tableName)");
    assertThat(stmt2.getSql()).contains("UPPER(TABLE_NAME)=UPPER(@tableName)");
    assertThat(stmt3.getSql()).contains("UPPER(TABLE_NAME)=UPPER(@tableName)");
  }

  @Test
  public void testBuildSchemaQuery_postgreSql_usesDirectComparison() {
    Statement stmt = SpannerTableSchema.buildSchemaQuery("myTable", true);
    String query = stmt.getSql();

    // Verify PostgreSQL uses direct comparison without UPPER()
    assertThat(query).contains("columns.table_name=$1");
    assertThat(query).contains("columns.table_schema = 'public'");
    assertThat(query).doesNotContain("UPPER");
  }

  @Test
  public void testBuildPrimaryKeyQuery_googleSql() {
    Statement stmt = SpannerTableSchema.buildPrimaryKeyQuery("MyTable", false);
    String query = stmt.getSql();
    assertThat(query).contains("INDEX_NAME = 'PRIMARY_KEY'");
    assertThat(query).contains("UPPER(TABLE_NAME) = UPPER(@tableName)");
    assertThat(query).contains("TABLE_SCHEMA = ''");
  }

  @Test
  public void testBuildPrimaryKeyQuery_postgreSql() {
    Statement stmt = SpannerTableSchema.buildPrimaryKeyQuery("MyTable", true);
    String query = stmt.getSql();
    assertThat(query).contains("CONSTRAINT_TYPE = 'PRIMARY KEY'");
    assertThat(query).contains("TABLE_NAME = $1");
    assertThat(query).contains("tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA");
    // The exact name is bound so that quoted mixed-case tables are found.
    assertThat(stmt.getParameters().get("p1")).isEqualTo(Value.string("MyTable"));
  }

  @Test
  public void testPostgreSqlFallsBackToLowerCaseTableName() {
    List<String> columnLookups = new ArrayList<>();
    List<String> primaryKeyLookups = new ArrayList<>();
    // PostgreSQL stores the unquoted table name MyTable as mytable.
    Connection conn = postgreSqlConnection("mytable", columnLookups, primaryKeyLookups);

    SpannerTableSchema schema = new SpannerTableSchema(conn, "MyTable", true);

    assertThat(columnLookups).containsExactly("MyTable", "mytable").inOrder();
    assertThat(primaryKeyLookups).containsExactly("mytable");
    // SQL statements use the stored name.
    assertThat(schema.name).isEqualTo("mytable");
    assertThat(schema.schema.fieldNames()).asList().containsExactly("id", "name").inOrder();
    assertThat(schema.getPrimaryKeyColumns()).containsExactly("id");
    assertThat(
            schema.getStructFieldForColumn("id").metadata().contains(SpannerUtils.PRIMARY_KEY_TAG))
        .isTrue();
  }

  @Test
  public void testPostgreSqlQuotedMixedCaseTableUsesExactName() {
    List<String> columnLookups = new ArrayList<>();
    List<String> primaryKeyLookups = new ArrayList<>();
    Connection conn = postgreSqlConnection("MyTable", columnLookups, primaryKeyLookups);

    SpannerTableSchema schema = new SpannerTableSchema(conn, "MyTable", true);

    assertThat(columnLookups).containsExactly("MyTable");
    assertThat(primaryKeyLookups).containsExactly("MyTable");
    assertThat(schema.name).isEqualTo("MyTable");
    assertThat(schema.getPrimaryKeyColumns()).containsExactly("id");
  }

  @Test
  public void testMissingPostgreSqlTableKeepsTheGivenName() {
    List<String> columnLookups = new ArrayList<>();
    List<String> primaryKeyLookups = new ArrayList<>();
    Connection conn = postgreSqlConnection("other", columnLookups, primaryKeyLookups);

    SpannerTableSchema schema = new SpannerTableSchema(conn, "MyTable", true);

    assertThat(columnLookups).containsExactly("MyTable", "mytable").inOrder();
    assertThat(primaryKeyLookups).containsExactly("MyTable");
    assertThat(schema.name).isEqualTo("MyTable");
    assertThat(schema.schema.fields()).isEmpty();
  }

  @Test
  public void testGoogleSqlUsesTheStoredTableName() {
    Connection conn = mock(Connection.class);
    when(conn.executeQuery(any(Statement.class)))
        .thenReturn(
            ResultSets.forRows(
                SCHEMA_ROW_TYPE, ImmutableList.of(schemaRow("Id", false, "INT64", "MyTable"))))
        .thenReturn(primaryKeyRows("Id"));

    // GoogleSQL matches the table name ignoring case.
    SpannerTableSchema schema = new SpannerTableSchema(conn, "MYTABLE", false);

    assertThat(schema.name).isEqualTo("MyTable");
    assertThat(schema.getPrimaryKeyColumns()).containsExactly("Id");
  }

  /**
   * Returns a PostgreSQL connection with one table, stored as {@code storedName}, that has the
   * columns {@code id} (the primary key) and {@code name}. Records the table names that the column
   * and primary key queries look up.
   */
  private static Connection postgreSqlConnection(
      String storedName, List<String> columnLookups, List<String> primaryKeyLookups) {
    Connection conn = mock(Connection.class);
    when(conn.executeQuery(any(Statement.class)))
        .thenAnswer(postgreSqlTable(storedName, columnLookups, primaryKeyLookups));
    return conn;
  }

  private static Answer<ResultSet> postgreSqlTable(
      String storedName, List<String> columnLookups, List<String> primaryKeyLookups) {
    return invocation -> {
      Statement stmt = invocation.getArgument(0);
      String tableName = stmt.getParameters().get("p1").getString();
      boolean found = tableName.equals(storedName);
      if (stmt.getSql().contains("KEY_COLUMN_USAGE")) {
        primaryKeyLookups.add(tableName);
        return found ? primaryKeyRows("id") : primaryKeyRows();
      }
      columnLookups.add(tableName);
      return ResultSets.forRows(
          SCHEMA_ROW_TYPE,
          found
              ? ImmutableList.of(
                  schemaRow("id", false, "bigint", storedName),
                  schemaRow("name", true, "character varying", storedName))
              : ImmutableList.<Struct>of());
    };
  }

  @Test
  public void testIsJson() {
    assertTrue(SpannerTableSchema.isJson("JSON"));
    assertTrue(SpannerTableSchema.isJson("json"));
    assertTrue(SpannerTableSchema.isJson(" json "));
    assertFalse(SpannerTableSchema.isJson("jsonb"));
    assertFalse(SpannerTableSchema.isJson("STRING"));
  }

  @Test
  public void testIsJsonb() {
    assertTrue(SpannerTableSchema.isJsonb("JSONB"));
    assertTrue(SpannerTableSchema.isJsonb("jsonb"));
    assertTrue(SpannerTableSchema.isJsonb(" jsonb "));
    assertFalse(SpannerTableSchema.isJsonb("json"));
    assertFalse(SpannerTableSchema.isJsonb("STRING"));
  }

  @Test
  public void testIsUuid() {
    assertTrue(SpannerTableSchema.isUuid("UUID"));
    assertTrue(SpannerTableSchema.isUuid("uuid"));
    assertTrue(SpannerTableSchema.isUuid(" uuid "));
    assertFalse(SpannerTableSchema.isUuid("STRING"));
  }

  @Test
  public void testGetSparkStructField_basic() {
    StructField field = SpannerTableSchema.getSparkStructField("col", "INT64", true, false);
    assertEquals("col", field.name());
    assertEquals(DataTypes.LongType, field.dataType());
    assertTrue(field.nullable());
  }

  @Test
  public void testGetSparkStructField_primaryKey() {
    StructField field = SpannerTableSchema.getSparkStructField("id", "INT64", false, false, true);
    assertEquals("id", field.name());
    assertFalse(field.nullable());
    assertTrue(field.metadata().contains(SpannerUtils.PRIMARY_KEY_TAG));
    assertTrue(field.metadata().getBoolean(SpannerUtils.PRIMARY_KEY_TAG));
  }

  @Test
  public void testGetSparkStructField_jsonMetadata() {
    StructField field = SpannerTableSchema.getSparkStructField("data", "JSON", true, false);
    assertTrue(field.metadata().contains(SpannerUtils.COLUMN_TYPE));
    assertEquals("json", field.metadata().getString(SpannerUtils.COLUMN_TYPE));
  }

  @Test
  public void testGetSparkStructField_jsonbMetadata() {
    StructField field = SpannerTableSchema.getSparkStructField("data", "jsonb", true, true);
    assertTrue(field.metadata().contains(SpannerUtils.COLUMN_TYPE));
    assertEquals("jsonb", field.metadata().getString(SpannerUtils.COLUMN_TYPE));
  }

  @Test
  public void testGetSparkStructField_uuid() {
    StructField gsqlField = SpannerTableSchema.getSparkStructField("id", "UUID", true, false);
    assertEquals(DataTypes.StringType, gsqlField.dataType());
    assertTrue(gsqlField.metadata().contains(SpannerUtils.COLUMN_TYPE));
    assertEquals("uuid", gsqlField.metadata().getString(SpannerUtils.COLUMN_TYPE));
    StructField pgField = SpannerTableSchema.getSparkStructField("id", "uuid", true, true);
    assertEquals(DataTypes.StringType, pgField.dataType());
    assertTrue(pgField.metadata().contains(SpannerUtils.COLUMN_TYPE));
    assertEquals("uuid", pgField.metadata().getString(SpannerUtils.COLUMN_TYPE));
  }

  @Test
  public void testBuildSchemaQuery_includesIsGeneratedFlag() {
    Statement gsqlStmt = SpannerTableSchema.buildSchemaQuery("MyTable", false);
    assertThat(gsqlStmt.getSql()).contains("IS_GENERATED='ALWAYS' AS ISGENERATED");
    assertThat(gsqlStmt.getSql())
        .contains("(COLUMN_DEFAULT IS NOT NULL OR IS_IDENTITY = 'YES') AS HASDEFAULT");

    Statement pgStmt = SpannerTableSchema.buildSchemaQuery("myTable", true);
    assertThat(pgStmt.getSql()).contains("IS_GENERATED='ALWAYS' AS ISGENERATED");
    assertThat(pgStmt.getSql())
        .contains("(COLUMN_DEFAULT IS NOT NULL OR IS_IDENTITY = 'YES') AS HASDEFAULT");
    assertThat(pgStmt.getSql()).doesNotContain("UPPER");
  }

  @Test
  public void testDefaultColumnsCollectedCaseInsensitively() {
    Type schemaRowWithDefault =
        Type.struct(
            Type.StructField.of("COLUMN_NAME", Type.string()),
            Type.StructField.of("ISNULLABLE", Type.bool()),
            Type.StructField.of("SPANNER_TYPE", Type.string()),
            Type.StructField.of("ISGENERATED", Type.bool()),
            Type.StructField.of("TABLE_NAME", Type.string()),
            Type.StructField.of("HASDEFAULT", Type.bool()));
    Connection conn = mock(Connection.class);
    when(conn.executeQuery(any(Statement.class)))
        .thenReturn(
            ResultSets.forRows(
                schemaRowWithDefault,
                ImmutableList.of(
                    Struct.newBuilder()
                        .set("COLUMN_NAME")
                        .to("Id")
                        .set("ISNULLABLE")
                        .to(false)
                        .set("SPANNER_TYPE")
                        .to("INT64")
                        .set("ISGENERATED")
                        .to(false)
                        .set("TABLE_NAME")
                        .to("MyTable")
                        .set("HASDEFAULT")
                        .to(true)
                        .build(),
                    Struct.newBuilder()
                        .set("COLUMN_NAME")
                        .to("Val")
                        .set("ISNULLABLE")
                        .to(true)
                        .set("SPANNER_TYPE")
                        .to("STRING(MAX)")
                        .set("ISGENERATED")
                        .to(false)
                        .set("TABLE_NAME")
                        .to("MyTable")
                        .set("HASDEFAULT")
                        .to(false)
                        .build())))
        .thenReturn(primaryKeyRows("Id"));

    SpannerTableSchema schema = new SpannerTableSchema(conn, "MyTable", false);

    assertThat(schema.getDefaultColumns()).containsExactly("Id");
    assertThat(schema.getDefaultColumns().contains("id")).isTrue();
    assertThat(schema.getDefaultColumns().contains("Val")).isFalse();
  }

  @Test
  public void testGetSparkStructField_generatedColumnMetadata() {
    StructField genField =
        SpannerTableSchema.getSparkStructField("fullName", "STRING(MAX)", true, false, false, true);
    assertTrue(genField.metadata().contains(SpannerUtils.GENERATED_COLUMN_TAG));
    assertTrue(genField.metadata().getBoolean(SpannerUtils.GENERATED_COLUMN_TAG));

    StructField normalField =
        SpannerTableSchema.getSparkStructField(
            "firstName", "STRING(64)", true, false, false, false);
    assertFalse(normalField.metadata().contains(SpannerUtils.GENERATED_COLUMN_TAG));
  }
}
