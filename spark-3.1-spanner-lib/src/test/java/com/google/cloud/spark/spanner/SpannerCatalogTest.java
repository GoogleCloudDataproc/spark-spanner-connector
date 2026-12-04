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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.longrunning.OperationFuture;
import com.google.cloud.spanner.DatabaseAdminClient;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.ReadContext;
import com.google.cloud.spanner.ReadOnlyTransaction;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spark.spanner.scan.SpannerTable;
import com.google.spanner.admin.database.v1.UpdateDatabaseDdlMetadata;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

@RunWith(Parameterized.class)
public class SpannerCatalogTest {

  @Parameters
  public static Collection<Dialect> dialects() {
    return Arrays.asList(Dialect.GOOGLE_STANDARD_SQL, Dialect.POSTGRESQL);
  }

  @Rule public ExpectedException thrown = ExpectedException.none();

  private SpannerCatalog catalog;
  private final Dialect dialect;

  @Mock private Spanner spanner;
  @Mock private DatabaseClient dbClient;
  @Mock private SpannerInformationSchema spannerInfoSchema;
  @Mock private ReadContext singleUseReadContext;

  public SpannerCatalogTest(Dialect dialect) {
    this.dialect = dialect;
  }

  @Before
  public void setUp() {
    MockitoAnnotations.openMocks(this);

    catalog =
        new SpannerCatalog() {
          @Override
          protected Spanner createSpanner(CaseInsensitiveStringMap options) {
            return spanner;
          }

          @Override
          protected SpannerInformationSchema createSchemaInfo(Dialect dialect) {
            return spannerInfoSchema;
          }

          @Override
          protected SpannerTable factorySpannerTable(Identifier ident, boolean forCatalogInsert) {
            SpannerTable mockSpannerTable = mock(SpannerTable.class);
            when(mockSpannerTable.name()).thenReturn(ident.name());
            when(mockSpannerTable.properties())
                .thenReturn(buildCatalogTableOptions(forCatalogInsert));
            return mockSpannerTable;
          }
        };

    Map<String, String> opts = new HashMap<>();
    opts.put("projectId", "p");
    opts.put("instanceId", "i");
    opts.put("databaseId", "d");
    opts.put("emulatorHost", "localhost:9010");
    CaseInsensitiveStringMap options = new CaseInsensitiveStringMap(opts);
    catalog.initialize("test-catalog", options);

    when(spanner.getDatabaseClient(any(DatabaseId.class))).thenReturn(dbClient);
    when(dbClient.getDialect()).thenReturn(dialect);
    ReadOnlyTransaction mockRoTransaction = mock(ReadOnlyTransaction.class);
    when(dbClient.readOnlyTransaction()).thenReturn(mockRoTransaction);
    when(dbClient.singleUse()).thenReturn(singleUseReadContext);
  }

  @Test
  public void testName() {
    assertEquals("test-catalog", catalog.name());
  }

  @Test
  public void listTablesShouldReturnTables() {
    String[] namespace = new String[0];
    Identifier[] expectedTables = {Identifier.of(namespace, "t1"), Identifier.of(namespace, "t2")};
    when(spannerInfoSchema.listTables(any(ReadContext.class), any(String[].class)))
        .thenReturn(expectedTables);

    Identifier[] tables = catalog.listTables(namespace);
    verify(spannerInfoSchema).listTables(any(ReadContext.class), eq(namespace));
    assertArrayEquals(expectedTables, tables);
  }

  @Test
  public void listTablesShouldReturnEmptyForInvalidNamespace() {
    String[] namespace = new String[] {"p", "i"};
    Identifier[] tables = catalog.listTables(namespace);
    assertEquals(0, tables.length);
  }

  @Test
  public void loadTableShouldThrowNoSuchTableException() throws NoSuchTableException {
    Identifier ident = Identifier.of(new String[0], "non_existent");
    thrown.expect(NoSuchTableException.class);
    catalog.loadTable(ident);
  }

  @Test
  public void loadTableShouldReturnSpannerTable() throws NoSuchTableException {
    Identifier ident = Identifier.of(new String[0], "t1");
    Statement mockStatement = Statement.of("");
    when(spannerInfoSchema.tableExistsStatement("t1")).thenReturn(mockStatement);
    ResultSet mockResultSet = mock(ResultSet.class);
    when(singleUseReadContext.executeQuery(mockStatement)).thenReturn(mockResultSet);
    when(mockResultSet.next()).thenReturn(true);
    when(mockResultSet.getLong(0)).thenReturn(1L);
    Table table = catalog.loadTable(ident);
    assertNotNull(table);
    assertTrue(table instanceof SpannerTable);
    assertEquals("t1", table.name());
  }

  @Test
  public void loadTableShouldThrowExceptionForInvalidNamespace() throws NoSuchTableException {
    Identifier ident = Identifier.of(new String[] {"p", "i"}, "t1");
    thrown.expect(SpannerConnectorException.class);
    catalog.loadTable(ident);
  }

  @Test
  public void tableExistsShouldReturnTrue() {
    Identifier ident = Identifier.of(new String[0], "t1");
    Statement mockStatement = Statement.of("");
    when(spannerInfoSchema.tableExistsStatement(any(String.class))).thenReturn(mockStatement);
    ResultSet mockResultSet = mock(ResultSet.class);
    when(singleUseReadContext.executeQuery(mockStatement)).thenReturn(mockResultSet);
    when(mockResultSet.next()).thenReturn(true);
    when(mockResultSet.getLong(0)).thenReturn(1L);
    assertTrue(catalog.tableExists(ident));
  }

  @Test
  public void tableExistsShouldReturnFalse() {
    Identifier ident = Identifier.of(new String[] {"p", "i", "d"}, "non_existent");
    assertFalse(catalog.tableExists(ident));
  }

  @Test
  public void tableExistsShouldReturnFalseForInvalidNamespace() {
    Identifier ident = Identifier.of(new String[] {"p", "i"}, "t1");
    assertFalse(catalog.tableExists(ident));
  }

  @Test
  public void createTableShouldThrowExceptionOnNoPrimaryKey() {
    Identifier ident = Identifier.of(new String[] {"p", "i", "d"}, "no_pk_table");
    StructType schema =
        new StructType(
            new StructField[] {
              new StructField("id", DataTypes.LongType, false, Metadata.empty()),
              new StructField("name", DataTypes.StringType, true, Metadata.empty())
            });

    thrown.expect(SpannerConnectorException.class);
    thrown.expectMessage(
        "No primary key found for table no_pk_table. Please specify at least one primary key"
            + " column.");

    SpannerInformationSchema.create(dialect).createTableDdl(ident, schema);
  }

  @Test
  public void isGraphIdentifierShouldReturnTrue() {
    Identifier ident =
        Identifier.of(new String[0], SpannerCatalog.GRAPH_IDENTIFIER_PREFIX + "{\"graph\":\"G\"}");
    assertTrue(SpannerCatalog.isGraphIdentifier(ident));
  }

  @Test
  public void isGraphIdentifierShouldReturnFalse() {
    Identifier ident = Identifier.of(new String[0], "my_table");
    assertFalse(SpannerCatalog.isGraphIdentifier(ident));
  }

  @Test
  public void loadTableShouldRejectGraphIdentifierWithNamespace() throws NoSuchTableException {
    Identifier ident =
        Identifier.of(
            new String[] {"ns"}, SpannerCatalog.GRAPH_IDENTIFIER_PREFIX + "{\"graph\":\"G\"}");
    thrown.expect(SpannerConnectorException.class);
    catalog.loadTable(ident);
  }

  @Test
  public void loadTableShouldRejectEmptyGraphIdentifier() throws NoSuchTableException {
    Identifier ident = Identifier.of(new String[0], SpannerCatalog.GRAPH_IDENTIFIER_PREFIX);
    thrown.expect(SpannerConnectorException.class);
    thrown.expectMessage("Graph identifier has no encoded properties");
    catalog.loadTable(ident);
  }

  @Test
  public void loadTableShouldRejectMalformedGraphJson() throws NoSuchTableException {
    Identifier ident =
        Identifier.of(new String[0], SpannerCatalog.GRAPH_IDENTIFIER_PREFIX + "not-valid-json");
    thrown.expect(SpannerConnectorException.class);
    thrown.expectMessage("Malformed graph identifier JSON");
    catalog.loadTable(ident);
  }

  @Test
  public void alterTableShouldThrowException() {
    thrown.expect(UnsupportedOperationException.class);
    catalog.alterTable(null, (org.apache.spark.sql.connector.catalog.TableChange[]) null);
  }

  @Test
  public void renameTableShouldThrowException() {
    thrown.expect(UnsupportedOperationException.class);
    catalog.renameTable(null, null);
  }

  @Test
  public void testToDdl() {
    Identifier ident = Identifier.of(new String[] {"p", "i", "d"}, "my_table");
    StructType schema =
        new StructType(
            new StructField[] {
              new StructField("id", DataTypes.LongType, false, SpannerCatalog.PRIMARY_KEY_METADATA),
              new StructField(
                  "id2", DataTypes.StringType, false, SpannerCatalog.PRIMARY_KEY_METADATA),
              new StructField("name", DataTypes.StringType, true, Metadata.empty()),
              new StructField("active", DataTypes.BooleanType, false, Metadata.empty()),
              new StructField("amount", DataTypes.DoubleType, true, Metadata.empty()),
              new StructField("data", DataTypes.BinaryType, true, Metadata.empty()),
              new StructField("created_at", DataTypes.TimestampType, true, Metadata.empty()),
              new StructField("created_on", DataTypes.DateType, true, Metadata.empty()),
              new StructField("price", DataTypes.createDecimalType(10, 2), true, Metadata.empty()),
            });

    String ddl = SpannerInformationSchema.create(dialect).createTableDdl(ident, schema);

    if (dialect == Dialect.POSTGRESQL) {
      assertEquals(
          "CREATE TABLE \"my_table\" (\"id\" bigint NOT NULL, \"id2\" varchar NOT NULL, \"name\""
              + " varchar, \"active\" boolean NOT NULL, \"amount\" float8, \"data\" bytea,"
              + " \"created_at\" timestamptz, \"created_on\" date, \"price\" numeric, PRIMARY KEY"
              + " (\"id\", \"id2\"))",
          ddl);
    } else {
      assertEquals(
          "CREATE TABLE `my_table` (`id` INT64 NOT NULL, `id2` STRING(MAX) NOT NULL, `name`"
              + " STRING(MAX), `active` BOOL NOT NULL, `amount` FLOAT64, `data` BYTES(MAX),"
              + " `created_at` TIMESTAMP, `created_on` DATE, `price` NUMERIC, PRIMARY KEY (`id`,"
              + " `id2`))",
          ddl);
    }
  }

  @Test
  public void enrichSchemaWithPrimaryKeysShouldAddMetadata() {
    StructType schema =
        new StructType(
            new StructField[] {
              new StructField("id", DataTypes.LongType, false, Metadata.empty()),
              new StructField("name", DataTypes.StringType, true, Metadata.empty()),
            });
    Map<String, String> props = new HashMap<>();
    props.put("primaryKeys", "id");

    StructType enriched = SpannerCatalog.enrichSchemaWithPrimaryKeys(schema, props);
    assertTrue(enriched.fields()[0].metadata().getBoolean(SpannerUtils.PRIMARY_KEY_TAG));
    assertFalse(enriched.fields()[1].metadata().contains(SpannerUtils.PRIMARY_KEY_TAG));
  }

  @Test
  public void enrichSchemaWithPrimaryKeysShouldHandleMultipleKeys() {
    StructType schema =
        new StructType(
            new StructField[] {
              new StructField("id", DataTypes.LongType, false, Metadata.empty()),
              new StructField("id2", DataTypes.StringType, false, Metadata.empty()),
              new StructField("name", DataTypes.StringType, true, Metadata.empty()),
            });
    Map<String, String> props = new HashMap<>();
    props.put("primaryKeys", "id, id2");

    StructType enriched = SpannerCatalog.enrichSchemaWithPrimaryKeys(schema, props);
    assertTrue(enriched.fields()[0].metadata().getBoolean(SpannerUtils.PRIMARY_KEY_TAG));
    assertTrue(enriched.fields()[1].metadata().getBoolean(SpannerUtils.PRIMARY_KEY_TAG));
    assertFalse(enriched.fields()[2].metadata().contains(SpannerUtils.PRIMARY_KEY_TAG));
  }

  @Test
  public void enrichSchemaWithPrimaryKeysShouldBeNoOpWhenAbsent() {
    StructType schema =
        new StructType(
            new StructField[] {
              new StructField("id", DataTypes.LongType, false, Metadata.empty()),
            });
    Map<String, String> props = new HashMap<>();

    StructType enriched = SpannerCatalog.enrichSchemaWithPrimaryKeys(schema, props);
    assertFalse(enriched.fields()[0].metadata().contains(SpannerUtils.PRIMARY_KEY_TAG));
  }

  @Test
  public void enrichSchemaWithPrimaryKeysShouldMatchCaseInsensitively() {
    StructType schema =
        new StructType(
            new StructField[] {
              new StructField("AccountId", DataTypes.StringType, false, Metadata.empty()),
              new StructField("DisplayName", DataTypes.StringType, true, Metadata.empty()),
            });
    Map<String, String> props = new HashMap<>();
    props.put("primaryKeys", "accountid");

    StructType enriched = SpannerCatalog.enrichSchemaWithPrimaryKeys(schema, props);
    assertTrue(enriched.fields()[0].metadata().getBoolean(SpannerUtils.PRIMARY_KEY_TAG));
    assertFalse(enriched.fields()[1].metadata().contains(SpannerUtils.PRIMARY_KEY_TAG));
  }

  @Test
  public void tableExistsStatementShouldMatchTableCaseRules() {
    Statement stmt = SpannerInformationSchema.create(dialect).tableExistsStatement("IncrUnquoted");
    if (dialect == Dialect.POSTGRESQL) {
      assertTrue(stmt.getSql().contains("table_name = $1 OR table_name = LOWER($1)"));
    } else {
      assertTrue(stmt.getSql().contains("UPPER(TABLE_NAME) = UPPER(@tableName)"));
    }
  }

  @Test
  public void loadTableWithWritePrivilegesSetsCatalogInsertOptionOnlyForInsert()
      throws NoSuchTableException {
    Identifier ident = Identifier.of(new String[0], "t1");
    Statement mockStatement = Statement.of("");
    when(spannerInfoSchema.tableExistsStatement("t1")).thenReturn(mockStatement);
    ResultSet mockResultSet = mock(ResultSet.class);
    when(singleUseReadContext.executeQuery(mockStatement)).thenReturn(mockResultSet);
    when(mockResultSet.next()).thenReturn(true);
    when(mockResultSet.getLong(0)).thenReturn(1L);

    assertTrue(SpannerCatalog.hasInsertPrivilege(java.util.Collections.singleton("INSERT")));
    assertFalse(SpannerCatalog.hasInsertPrivilege(java.util.Collections.singleton("DELETE")));
    assertEquals(
        "true", catalog.buildCatalogTableOptions(true).get(SpannerUtils.CATALOG_INSERT_OPTION));
    assertFalse(
        catalog.buildCatalogTableOptions(false).containsKey(SpannerUtils.CATALOG_INSERT_OPTION));
    Table insertTable = catalog.loadTable(ident, java.util.Collections.singleton("INSERT"));
    assertEquals("true", insertTable.properties().get(SpannerUtils.CATALOG_INSERT_OPTION));
    Table deleteTable = catalog.loadTable(ident, java.util.Collections.singleton("DELETE"));
    assertFalse(deleteTable.properties().containsKey(SpannerUtils.CATALOG_INSERT_OPTION));
  }

  @Test
  public void dropTableShouldResolveStoredTableName() throws Exception {
    Statement resolveSql =
        SpannerInformationSchema.create(dialect).resolveTableNameStatement("IncrUnquoted");
    assertNotNull(resolveSql);
    if (dialect == Dialect.POSTGRESQL) {
      assertTrue(resolveSql.getSql().contains("table_name = $1 OR table_name = LOWER($1)"));
    } else {
      assertTrue(resolveSql.getSql().contains("UPPER(TABLE_NAME) = UPPER(@tableName)"));
    }

    DatabaseAdminClient dbAdminClient = mock(DatabaseAdminClient.class);
    when(spanner.getDatabaseAdminClient()).thenReturn(dbAdminClient);
    @SuppressWarnings("unchecked")
    OperationFuture<Void, UpdateDatabaseDdlMetadata> op = mock(OperationFuture.class);
    when(op.get()).thenReturn(null);
    when(dbAdminClient.updateDatabaseDdl(eq("i"), eq("d"), any(), eq(null))).thenReturn(op);

    // 1. Falls back to the stored lower-case table name when no exact match exists.
    Statement lookupStmt = Statement.of("lookup");
    when(spannerInfoSchema.resolveTableNameStatement("IncrUnquoted")).thenReturn(lookupStmt);
    ResultSet fallbackRs = mock(ResultSet.class);
    when(singleUseReadContext.executeQuery(lookupStmt)).thenReturn(fallbackRs);
    when(fallbackRs.next()).thenReturn(true, false);
    when(fallbackRs.getString(0)).thenReturn("incrunquoted");
    when(spannerInfoSchema.dropTableDdl("incrunquoted")).thenReturn("DROP TABLE \"incrunquoted\"");

    assertTrue(catalog.dropTable(Identifier.of(new String[0], "IncrUnquoted")));
    verify(dbAdminClient)
        .updateDatabaseDdl(
            eq("i"),
            eq("d"),
            eq(Collections.singletonList("DROP TABLE \"incrunquoted\"")),
            eq(null));

    // 2. Prefers an exact table-name match over a lower-case fallback when both exist.
    ResultSet exactRs = mock(ResultSet.class);
    when(singleUseReadContext.executeQuery(lookupStmt)).thenReturn(exactRs);
    when(exactRs.next()).thenReturn(true, true, false);
    when(exactRs.getString(0)).thenReturn("incrunquoted", "IncrUnquoted");
    when(spannerInfoSchema.dropTableDdl("IncrUnquoted")).thenReturn("DROP TABLE \"IncrUnquoted\"");

    assertTrue(catalog.dropTable(Identifier.of(new String[0], "IncrUnquoted")));
    verify(dbAdminClient)
        .updateDatabaseDdl(
            eq("i"),
            eq("d"),
            eq(Collections.singletonList("DROP TABLE \"IncrUnquoted\"")),
            eq(null));

    // 3. Rejects non-empty namespaces and missing tables without issuing DDL.
    assertFalse(catalog.dropTable(Identifier.of(new String[] {"other_schema"}, "IncrUnquoted")));
    ResultSet emptyRs = mock(ResultSet.class);
    when(singleUseReadContext.executeQuery(lookupStmt)).thenReturn(emptyRs);
    when(emptyRs.next()).thenReturn(false);
    assertFalse(catalog.dropTable(Identifier.of(new String[0], "IncrUnquoted")));
    verify(dbAdminClient, never())
        .updateDatabaseDdl(
            eq("i"), eq("d"), eq(Collections.singletonList("DROP TABLE \"missing\"")), eq(null));

    // 4. GoogleSQL identifier quoting uses backslash escapes and rejects control characters.
    if (dialect == Dialect.GOOGLE_STANDARD_SQL) {
      SpannerInformationSchema gsql = SpannerInformationSchema.create(Dialect.GOOGLE_STANDARD_SQL);
      assertEquals(
          "`RealTable\\`\\\\\\` WHERE true -- `",
          gsql.quoteIdentifier("RealTable`\\` WHERE true -- "));
      thrown.expect(SpannerConnectorException.class);
      gsql.quoteIdentifier("bad\nname");
    }
  }

  @Test
  public void loadTableWithInsertPrivilegeRoutesThroughOneArgFactoryHook()
      throws NoSuchTableException {
    Identifier ident = Identifier.of(new String[0], "t1");
    Statement mockStatement = Statement.of("");
    when(spannerInfoSchema.tableExistsStatement("t1")).thenReturn(mockStatement);
    ResultSet mockResultSet = mock(ResultSet.class);
    when(singleUseReadContext.executeQuery(mockStatement)).thenReturn(mockResultSet);
    when(mockResultSet.next()).thenReturn(true);
    when(mockResultSet.getLong(0)).thenReturn(1L);

    // 1. A 1.6.0-style subclass overriding only factorySpannerTable(Identifier) is still invoked.
    List<Identifier> oneArgCalls = new ArrayList<>();
    Table customTable = mock(Table.class);
    SpannerCatalog directSubclass =
        new SpannerCatalog() {
          @Override
          protected Spanner createSpanner(CaseInsensitiveStringMap options) {
            return spanner;
          }

          @Override
          protected SpannerInformationSchema createSchemaInfo(Dialect dialect) {
            return spannerInfoSchema;
          }

          @Override
          protected Table factorySpannerTable(Identifier tableIdent) {
            oneArgCalls.add(tableIdent);
            return customTable;
          }
        };
    Map<String, String> opts = new HashMap<>();
    opts.put("projectId", "p");
    opts.put("instanceId", "i");
    opts.put("databaseId", "d");
    directSubclass.initialize("custom-catalog", new CaseInsensitiveStringMap(opts));

    assertEquals(customTable, directSubclass.loadTable(ident, Collections.singleton("INSERT")));
    assertEquals(Collections.singletonList(ident), oneArgCalls);

    // 2. A wrapping subclass calling super.factorySpannerTable(ident) propagates forCatalogInsert
    // and clears thread-local state afterward.
    List<Boolean> insertFlags = new ArrayList<>();
    SpannerCatalog wrappingSubclass =
        new SpannerCatalog() {
          @Override
          protected Spanner createSpanner(CaseInsensitiveStringMap options) {
            return spanner;
          }

          @Override
          protected SpannerInformationSchema createSchemaInfo(Dialect dialect) {
            return spannerInfoSchema;
          }

          @Override
          protected Table factorySpannerTable(Identifier tableIdent) {
            return super.factorySpannerTable(tableIdent);
          }

          @Override
          protected Table factorySpannerTable(Identifier tableIdent, boolean forCatalogInsert) {
            insertFlags.add(forCatalogInsert);
            return customTable;
          }
        };
    wrappingSubclass.initialize("wrap-catalog", new CaseInsensitiveStringMap(opts));

    wrappingSubclass.loadTable(ident, Collections.singleton("INSERT"));
    wrappingSubclass.loadTable(ident);
    assertEquals(Arrays.asList(true, false), insertFlags);
  }
}
