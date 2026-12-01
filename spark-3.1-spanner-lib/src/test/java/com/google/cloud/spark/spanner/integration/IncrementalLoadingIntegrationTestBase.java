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

package com.google.cloud.spark.spanner.integration;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.spanner.DatabaseAdminClient;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.Value;
import com.google.cloud.spark.spanner.SpannerCatalog;
import com.google.cloud.spark.spanner.SpannerInformationSchema;
import com.google.cloud.spark.spanner.scan.SpannerTable;
import com.google.common.collect.Range;
import com.google.common.io.CharStreams;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.sources.EqualTo;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/**
 * Integration tests for the incremental loading write paths: PK-only {@code mutationType=delete},
 * STORED generated columns (including a generated primary key column), and partial-column updates.
 * Also checks that unsafe {@code SaveMode.Overwrite} writes leave the table intact, that {@code
 * overwriteMode=recreate} keeps column types and the primary key, and that a mixed-case {@code
 * table} option finds a table that PostgreSQL stores in lower case. Every test runs against both a
 * GoogleSQL and a PostgreSQL database, on the Spanner emulator or a real instance, depending on the
 * {@link SpannerTestBase} environment variables.
 *
 * <p>The tables come from {@code db/populate_ddl_incremental.sql} and {@code
 * db/populate_ddl_incremental_pg.sql}. This class adds them to the databases that {@link
 * SpannerTestBase} creates, and deletes all of their rows before each test. Expected table state is
 * read with a plain Spanner client, so a write-path check does not depend on the connector's read
 * path.
 */
@RunWith(Parameterized.class)
public abstract class IncrementalLoadingIntegrationTestBase
    extends SparkSpannerIntegrationTestBase {

  private static final String COMPOSITE_PK_TABLE = "incr_composite_pk";
  // Quoted (case-sensitive) in the PostgreSQL database.
  private static final String MIXED_CASE_TABLE = "IncrMixedCase";
  private static final String GENERATED_TABLE = "incr_generated";
  private static final String GENERATED_PK_TABLE = "incr_generated_pk";
  private static final String NOT_NULL_TABLE = "incr_not_null";
  private static final String UUID_PK_TABLE = "incr_uuid_pk";
  private static final String COMMIT_TS_TABLE = "incr_commit_ts";
  private static final String RECREATE_TABLE = "incr_recreate";
  private static final String RECREATE_TYPES_TABLE = "incr_recreate_types";
  private static final String TYPES_TABLE = "incr_types";
  private static final String QUOTED_KEY_TABLE = "incr_quoted_key";
  private static final String DEFAULT_PK_TABLE = "incr_default_pk";
  private static final String IDENTITY_PK_TABLE = "incr_identity_pk";
  private static final String SINGLETON_TABLE = "incr_singleton";
  // Created without quotes, so PostgreSQL stores it as incrunquoted.
  private static final String UNQUOTED_TABLE = "IncrUnquoted";
  private static final List<String> TABLES =
      Arrays.asList(
          COMPOSITE_PK_TABLE,
          MIXED_CASE_TABLE,
          GENERATED_TABLE,
          GENERATED_PK_TABLE,
          NOT_NULL_TABLE,
          UUID_PK_TABLE,
          COMMIT_TS_TABLE,
          RECREATE_TABLE,
          RECREATE_TYPES_TABLE,
          TYPES_TABLE,
          QUOTED_KEY_TABLE,
          DEFAULT_PK_TABLE,
          IDENTITY_PK_TABLE);
  private static final AtomicInteger nextCatalogId = new AtomicInteger();

  private static final StructType COMPOSITE_PK_KEY_SCHEMA =
      new StructType(
          new StructField[] {
            DataTypes.createStructField("src_id", DataTypes.StringType, false),
            DataTypes.createStructField("dst_id", DataTypes.StringType, false),
          });
  private static final StructType COMPOSITE_PK_ROW_SCHEMA =
      COMPOSITE_PK_KEY_SCHEMA
          .add("payload", DataTypes.StringType, false)
          .add("score", DataTypes.DoubleType, true);
  private static final StructType COMPOSITE_PK_CDC_SCHEMA =
      COMPOSITE_PK_ROW_SCHEMA
          .add("op", DataTypes.StringType, false)
          .add("ver", DataTypes.LongType, false);
  private static final StructType GENERATED_WRITABLE_SCHEMA =
      new StructType(
          new StructField[] {
            DataTypes.createStructField("id", DataTypes.LongType, false),
            DataTypes.createStructField("label", DataTypes.StringType, false),
            DataTypes.createStructField("qty", DataTypes.LongType, false),
            DataTypes.createStructField("unit_price", DataTypes.LongType, false),
          });
  private static final StructType GENERATED_FULL_SCHEMA =
      GENERATED_WRITABLE_SCHEMA.add("total", DataTypes.LongType, true);
  private static final StructType GENERATED_PK_WRITABLE_SCHEMA =
      new StructType(
          new StructField[] {
            DataTypes.createStructField("id", DataTypes.StringType, false),
            DataTypes.createStructField("val", DataTypes.StringType, false),
            DataTypes.createStructField("note", DataTypes.StringType, true),
          });

  private static Spanner fixtureSpanner;
  private static DatabaseClient googleSqlClient;
  private static DatabaseClient postgreSqlClient;

  @Rule public final TemporaryFolder tempFolder = new TemporaryFolder();

  private final boolean usePostgreSql;

  @Parameters(name = "usePostgreSql={0}")
  public static Collection<Object[]> usePostgreSqlValues() {
    return Arrays.asList(new Object[][] {{false}, {true}});
  }

  protected IncrementalLoadingIntegrationTestBase(boolean usePostgreSql) {
    super();
    this.usePostgreSql = usePostgreSql;
  }

  @Override
  protected boolean getUsePostgreSql() {
    return usePostgreSql;
  }

  /** Runs after {@link SpannerTestBase#setUp()}, which creates both test databases. */
  @BeforeClass
  public static void createIncrementalLoadingTables() throws Exception {
    Map<String, String> googleSqlProps = connectionProperties(/* usePostgreSql= */ false);
    Map<String, String> postgreSqlProps = connectionProperties(/* usePostgreSql= */ true);
    String projectId = googleSqlProps.get("projectId");
    String instanceId = googleSqlProps.get("instanceId");
    String googleSqlDatabase = googleSqlProps.get("databaseId");
    String postgreSqlDatabase = postgreSqlProps.get("databaseId");

    SpannerOptions.Builder options = SpannerOptions.newBuilder().setProjectId(projectId);
    if (googleSqlProps.get("emulatorHost") != null) {
      options.setEmulatorHost(googleSqlProps.get("emulatorHost"));
    }
    fixtureSpanner = options.build().getService();

    DatabaseAdminClient admin = fixtureSpanner.getDatabaseAdminClient();
    admin
        .updateDatabaseDdl(
            instanceId,
            googleSqlDatabase,
            readStatements("/db/populate_ddl_incremental.sql"),
            /* operationId= */ null)
        .get();
    admin
        .updateDatabaseDdl(
            instanceId,
            postgreSqlDatabase,
            readStatements("/db/populate_ddl_incremental_pg.sql"),
            /* operationId= */ null)
        .get();

    googleSqlClient =
        fixtureSpanner.getDatabaseClient(DatabaseId.of(projectId, instanceId, googleSqlDatabase));
    postgreSqlClient =
        fixtureSpanner.getDatabaseClient(DatabaseId.of(projectId, instanceId, postgreSqlDatabase));
  }

  @AfterClass
  public static void closeFixtureClient() {
    if (fixtureSpanner != null) {
      fixtureSpanner.close();
      fixtureSpanner = null;
    }
  }

  @Before
  public void deleteAllRows() {
    List<Mutation> deletes = new ArrayList<>();
    for (String table : TABLES) {
      deletes.add(Mutation.delete(table, KeySet.all()));
    }
    deletes.add(
        Mutation.delete(
            usePostgreSql ? UNQUOTED_TABLE.toLowerCase(Locale.ROOT) : UNQUOTED_TABLE,
            KeySet.all()));
    if (!usePostgreSql) {
      deletes.add(Mutation.delete(SINGLETON_TABLE, KeySet.all()));
    }
    dbClient().write(deletes);
  }

  // -----------------------------------------------------------------------------------------------
  // PK-only deletes on a composite primary key.
  // -----------------------------------------------------------------------------------------------

  @Test
  public void testDeleteWithReversedPkOnlyColumnsUsingBatchWrite() {
    verifyDeleteWithReversedPkOnlyColumns(COMPOSITE_PK_TABLE, /* assumeIdempotentRows= */ true);
  }

  @Test
  public void testDeleteWithReversedPkOnlyColumnsUsingTransactions() {
    verifyDeleteWithReversedPkOnlyColumns(COMPOSITE_PK_TABLE, /* assumeIdempotentRows= */ false);
  }

  @Test
  public void testDeleteWithReversedPkOnlyColumnsOnMixedCaseTable() {
    verifyDeleteWithReversedPkOnlyColumns(MIXED_CASE_TABLE, /* assumeIdempotentRows= */ false);
  }

  private void verifyDeleteWithReversedPkOnlyColumns(String table, boolean assumeIdempotentRows) {
    seedCompositePkRows(table);

    // Key columns in the reverse order of PRIMARY KEY (src_id, dst_id). The NOT NULL non-key
    // column payload is intentionally absent.
    StructType reversedKeySchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("dst_id", DataTypes.StringType, false),
              DataTypes.createStructField("src_id", DataTypes.StringType, false),
            });
    List<Row> keys =
        Arrays.asList(
            RowFactory.create("b", "a"), // Deletes (src_id=a, dst_id=b).
            RowFactory.create("no-such-dst", "a")); // Key does not exist: must be a no-op.
    Map<String, String> options = deleteOptions(table);
    if (assumeIdempotentRows) {
      options.put("assumeIdempotentRows", "true");
    }

    write(spark.createDataFrame(keys, reversedKeySchema), options);

    // b->a must survive: it is the row that a key built in DataFrame column order would delete.
    assertThat(compositePkKeys(table)).containsExactly("a->c", "b->a");
  }

  @Test
  public void testDeleteFailsWhenPrimaryKeyColumnIsMissing() {
    seedCompositePkRows(COMPOSITE_PK_TABLE);
    StructType partialKeySchema =
        new StructType(
            new StructField[] {DataTypes.createStructField("src_id", DataTypes.StringType, false)});
    Dataset<Row> df =
        spark.createDataFrame(Collections.singletonList(RowFactory.create("a")), partialKeySchema);

    Exception e = assertThrows(Exception.class, () -> write(df, deleteOptions(COMPOSITE_PK_TABLE)));

    String message = messageChain(e).toLowerCase(Locale.ROOT);
    assertThat(message).contains("primary key");
    assertThat(message).contains("dst_id");
    assertThat(compositePkKeys(COMPOSITE_PK_TABLE)).containsExactly("a->b", "a->c", "b->a");
  }

  @Test
  public void testOverwriteWithDeleteMutationTypeIsRejected() {
    seedCompositePkRows(COMPOSITE_PK_TABLE);
    Dataset<Row> df =
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("a", "b")), COMPOSITE_PK_KEY_SCHEMA);

    Exception thrown =
        assertThrows(
            Exception.class,
            () ->
                df.write()
                    .format("cloud-spanner")
                    .options(deleteOptions(COMPOSITE_PK_TABLE))
                    .mode(SaveMode.Overwrite)
                    .save());

    // Overwrite must not have truncated the table before the write was rejected.
    assertThat(compositePkKeys(COMPOSITE_PK_TABLE)).containsExactly("a->b", "a->c", "b->a");
    String message = messageChain(thrown).toLowerCase(Locale.ROOT);
    assertThat(message).contains("overwrite");
    assertThat(message).contains("delete");
  }

  @Test
  public void testOverwriteWithInvalidMutationTypeKeepsRows() {
    seedCompositePkRows(COMPOSITE_PK_TABLE);
    Map<String, String> options = writeOptions(COMPOSITE_PK_TABLE);
    options.put("mutationType", "delet");

    Exception thrown =
        assertThrows(
            Exception.class,
            () -> overwrite(compositePkRows(RowFactory.create("x", "y", "x to y", null)), options));

    // The driver rejects the value before Overwrite empties the table.
    assertThat(compositePkKeys(COMPOSITE_PK_TABLE)).containsExactly("a->b", "a->c", "b->a");
    assertThat(messageChain(thrown)).contains("Invalid value for mutationType: delet");
  }

  @Test
  public void testOverwriteWithUpdateIsRejected() {
    seedCompositePkRows(COMPOSITE_PK_TABLE);
    Map<String, String> options = writeOptions(COMPOSITE_PK_TABLE);
    options.put("mutationType", "update");

    Exception thrown =
        assertThrows(
            Exception.class,
            () -> overwrite(compositePkRows(RowFactory.create("a", "b", "changed", 1.0)), options));

    assertThat(messageChain(thrown)).contains("SaveMode.Overwrite is not supported");
    assertThat(compositePkKeys(COMPOSITE_PK_TABLE)).containsExactly("a->b", "a->c", "b->a");
  }

  @Test
  public void testOverwriteWithPartialRowWriteReplacesTheRows() {
    seedCompositePkRows(COMPOSITE_PK_TABLE);
    Map<String, String> options = writeOptions(COMPOSITE_PK_TABLE);
    options.put("enablePartialRowUpdates", "true");

    // The DataFrame omits the nullable score column.
    overwrite(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("x", "y", "x to y")),
            COMPOSITE_PK_KEY_SCHEMA.add("payload", DataTypes.StringType, false)),
        options);

    assertThat(compositePkPayloads(COMPOSITE_PK_TABLE)).containsExactly("x->y", "x to y");
  }

  @Test
  public void testRecreateThatCannotDefineTheTableKeepsIt() {
    dbClient()
        .write(
            Collections.singletonList(
                Mutation.newInsertBuilder(COMMIT_TS_TABLE)
                    .set("id")
                    .to(1L)
                    .set("note")
                    .to("kept")
                    .build()));
    // A table built from the DataFrame would not allow commit timestamps.
    Map<String, String> commitTsOptions = writeOptions(COMMIT_TS_TABLE);
    commitTsOptions.put("commitTimestampColumns", "updated_at");
    commitTsOptions.put("overwriteMode", "recreate");
    Exception commitTsThrown =
        assertThrows(
            Exception.class,
            () -> overwrite(commitTsRows(RowFactory.create(2L, "new")), commitTsOptions));
    assertThat(messageChain(commitTsThrown))
        .contains("overwriteMode=recreate is not supported with commitTimestampColumns");
    assertThat(query("SELECT id FROM " + COMMIT_TS_TABLE)).hasSize(1);

    // The DataFrame omits the generated primary key column, so it cannot define the key.
    Dataset<Row> generatedPkRows =
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("k1", "v1", null)),
            GENERATED_PK_WRITABLE_SCHEMA);
    write(generatedPkRows, writeOptions(GENERATED_PK_TABLE));
    Map<String, String> generatedPkOptions = writeOptions(GENERATED_PK_TABLE);
    generatedPkOptions.put("overwriteMode", "recreate");
    Exception generatedPkThrown =
        assertThrows(Exception.class, () -> overwrite(generatedPkRows, generatedPkOptions));
    assertThat(messageChain(generatedPkThrown))
        .contains("overwriteMode=recreate needs the primary key column 'shard_id'");
    // Neither table was dropped, and each still has its row.
    assertThat(query("SELECT id FROM " + GENERATED_PK_TABLE)).hasSize(1);
  }

  @Test
  public void testRecreateKeepsThePrimaryKey() {
    StructType schema =
        new StructType()
            .add("name", DataTypes.StringType, true)
            .add("id", DataTypes.LongType, false);
    write(
        spark.createDataFrame(Collections.singletonList(RowFactory.create("old", 1L)), schema),
        writeOptions(RECREATE_TABLE));
    Map<String, String> options = writeOptions(RECREATE_TABLE);
    options.put("overwriteMode", "recreate");

    // A DataFrame from outside Spanner has no primary key metadata, so the new table takes the key
    // of the table that it replaces.
    overwrite(
        spark.createDataFrame(Collections.singletonList(RowFactory.create("new", 2L)), schema),
        options);

    List<Struct> rows = query("SELECT id, name FROM " + RECREATE_TABLE);
    assertThat(rows).hasSize(1);
    assertThat(rows.get(0).getLong(0)).isEqualTo(2L);
    assertThat(rows.get(0).getString(1)).isEqualTo("new");
    assertThat(createSpannerTable(writeOptions(RECREATE_TABLE)).getPrimaryKeyColumns())
        .containsExactly("id");
  }

  @Test
  public void testRecreateTakesThePrimaryKeyFromColumnMetadata() {
    Metadata keyTag = new MetadataBuilder().putBoolean("spanner.primaryKey", true).build();
    Map<String, String> options = writeOptions(RECREATE_TABLE);
    options.put("overwriteMode", "recreate");

    overwrite(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("n1", 1L)),
            new StructType()
                .add("name", DataTypes.StringType, false, keyTag)
                .add("id", DataTypes.LongType, false)),
        options);
    SpannerTable keyedByName = createSpannerTable(writeOptions(RECREATE_TABLE));
    assertThat(keyedByName.getPrimaryKeyColumns()).containsExactly("name");
    assertThat(keyedByName.schema().apply("name").nullable()).isFalse();

    // Restores the primary key of the fixture and relaxes name back to nullable.
    overwrite(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create(null, 2L)),
            new StructType()
                .add("name", DataTypes.StringType, true)
                .add("id", DataTypes.LongType, false, keyTag)),
        options);
    SpannerTable restored = createSpannerTable(writeOptions(RECREATE_TABLE));
    assertThat(restored.getPrimaryKeyColumns()).containsExactly("id");
    assertThat(restored.schema().apply("name").nullable()).isTrue();
    List<Struct> rows = query("SELECT id, name FROM " + RECREATE_TABLE);
    assertThat(rows).hasSize(1);
    assertThat(rows.get(0).isNull(1)).isTrue();
  }

  @Test
  public void testRecreateKeepsColumnTypesAndKeyOrder() throws Exception {
    String uid = "00000000-0000-4000-8000-000000000001";
    StructType schema =
        new StructType()
            .add("src_id", DataTypes.StringType, false)
            .add("doc", DataTypes.StringType, true)
            .add("uid", DataTypes.StringType, true)
            .add("dst_id", DataTypes.StringType, false);
    Map<String, String> options = writeOptions(RECREATE_TYPES_TABLE);
    options.put("overwriteMode", "recreate");

    try {
      overwrite(
          spark.createDataFrame(
              Collections.singletonList(RowFactory.create("a", "{\"k\":1}", uid, "b")), schema),
          options);

      // The JSON and UUID columns keep their types, and the primary key keeps its order, which
      // differs from the column order.
      SpannerTable table = createSpannerTable(writeOptions(RECREATE_TYPES_TABLE));
      assertThat(table.getPrimaryKeyColumns()).containsExactly("dst_id", "src_id").inOrder();
      assertThat(table.schema().fieldNames())
          .asList()
          .containsExactly("src_id", "doc", "uid", "dst_id")
          .inOrder();
      assertThat(table.getSpannerTypes().get("doc")).isEqualTo(usePostgreSql ? "jsonb" : "JSON");
      assertThat(table.getSpannerTypes().get("uid")).isEqualTo(usePostgreSql ? "uuid" : "UUID");
      String sql =
          usePostgreSql
              ? "SELECT doc::text, CAST(uid AS varchar) FROM incr_recreate_types"
              : "SELECT TO_JSON_STRING(doc), CAST(uid AS STRING) FROM incr_recreate_types";
      List<Struct> rows = query(sql);
      assertThat(rows).hasSize(1);
      assertThat(rows.get(0).getString(0).replace(" ", "")).isEqualTo("{\"k\":1}");
      assertThat(rows.get(0).getString(1)).isEqualTo(uid);

      // SaveMode.Append sharing overwriteMode=recreate still validates against the existing table.
      Dataset<Row> appendWithUnknownColumn =
          spark.createDataFrame(
              Collections.singletonList(RowFactory.create("c", "d", true)),
              new StructType()
                  .add("src_id", DataTypes.StringType, false)
                  .add("dst_id", DataTypes.StringType, false)
                  .add("extra", DataTypes.BooleanType, false));
      Exception appendErr =
          assertThrows(Exception.class, () -> write(appendWithUnknownColumn, options));
      assertThat(messageChain(appendErr)).contains("extra");

      // Schema-evolving recreate: reorders columns, keeps doc as JSON/jsonb, changes uid from
      // UUID (StringType) to LongType (INT64/bigint), and adds a NOT NULL boolean column.
      StructType evolvedSchema =
          new StructType()
              .add("dst_id", DataTypes.StringType, false)
              .add("extra", DataTypes.BooleanType, false)
              .add("uid", DataTypes.LongType, true)
              .add("doc", DataTypes.StringType, true)
              .add("src_id", DataTypes.StringType, false);
      overwrite(
          spark.createDataFrame(
              Collections.singletonList(RowFactory.create("b2", true, 42L, "{\"k\":2}", "a2")),
              evolvedSchema),
          options);

      SpannerTable evolved = createSpannerTable(writeOptions(RECREATE_TYPES_TABLE));
      assertThat(evolved.getPrimaryKeyColumns()).containsExactly("dst_id", "src_id").inOrder();
      assertThat(evolved.schema().fieldNames())
          .asList()
          .containsExactly("dst_id", "extra", "uid", "doc", "src_id")
          .inOrder();
      assertThat(evolved.schema().apply("extra").nullable()).isFalse();
      assertThat(evolved.schema().apply("uid").dataType()).isEqualTo(DataTypes.LongType);
      assertThat(evolved.getSpannerTypes().get("doc")).isEqualTo(usePostgreSql ? "jsonb" : "JSON");
      String evolvedSql =
          usePostgreSql
              ? "SELECT extra, uid, doc::text FROM incr_recreate_types"
              : "SELECT extra, uid, TO_JSON_STRING(doc) FROM incr_recreate_types";
      List<Struct> evolvedRows = query(evolvedSql);
      assertThat(evolvedRows).hasSize(1);
      assertThat(evolvedRows.get(0).getBoolean(0)).isTrue();
      assertThat(evolvedRows.get(0).getLong(1)).isEqualTo(42L);
      assertThat(evolvedRows.get(0).getString(2).replace(" ", "")).isEqualTo("{\"k\":2}");
    } finally {
      restoreRecreateTypesTable();
    }
  }

  private void restoreRecreateTypesTable() throws Exception {
    Map<String, String> props = connectionProperties(usePostgreSql);
    SpannerInformationSchema schemaInfo = infoSchema();
    List<String> ddl = new ArrayList<>();
    for (String existing : storedTablesMatchingIgnoreCase(RECREATE_TYPES_TABLE)) {
      ddl.add(schemaInfo.dropTableDdl(existing));
    }
    ddl.add(
        usePostgreSql
            ? "CREATE TABLE incr_recreate_types ("
                + "src_id varchar(64) NOT NULL, doc jsonb, uid uuid, dst_id varchar(64) NOT NULL,"
                + " PRIMARY KEY (dst_id, src_id))"
            : "CREATE TABLE incr_recreate_types ("
                + "src_id STRING(64) NOT NULL, doc JSON, uid UUID, dst_id STRING(64) NOT NULL"
                + ") PRIMARY KEY (dst_id, src_id)");
    fixtureSpanner
        .getDatabaseAdminClient()
        .updateDatabaseDdl(props.get("instanceId"), props.get("databaseId"), ddl, null)
        .get();
  }

  @Test
  public void testCommitTimestampColumnsAreSet() {
    Map<String, String> options = writeOptions(COMMIT_TS_TABLE);
    options.put("commitTimestampColumns", "updated_at");

    write(commitTsRows(RowFactory.create(1L, "a"), RowFactory.create(2L, "b")), options);

    List<Long> stamped = new ArrayList<>();
    for (Struct row :
        query("SELECT id FROM " + COMMIT_TS_TABLE + " WHERE updated_at IS NOT NULL ORDER BY id")) {
      stamped.add(row.getLong(0));
    }
    assertThat(stamped).containsExactly(1L, 2L).inOrder();
  }

  /** Returns a DataFrame of {@code incr_commit_ts} rows without the commit timestamp column. */
  private Dataset<Row> commitTsRows(Row... rows) {
    return spark.createDataFrame(
        Arrays.asList(rows),
        new StructType()
            .add("id", DataTypes.LongType, false)
            .add("note", DataTypes.StringType, true));
  }

  // -----------------------------------------------------------------------------------------------
  // CDC writes.
  // -----------------------------------------------------------------------------------------------

  @Test
  public void testCdcFeedAcrossPartitionsAppliesTheNewestVersions() {
    seedCompositePkRows(COMPOSITE_PK_TABLE);
    List<Row> changes =
        Arrays.asList(
            // a->b: a Debezium snapshot read, then an update with a newer version.
            RowFactory.create("a", "b", "read", 1.0, "r", 1L),
            RowFactory.create("a", "b", "updated", 2.0, "u", 2L),
            // a->c: deleted at version 3; the update at version 2 is stale.
            RowFactory.create("a", "c", "deleted", null, "d", 3L),
            RowFactory.create("a", "c", "stale", 9.0, "update_postimage", 2L),
            // b->a: the preimage is skipped, and the postimage applies.
            RowFactory.create("b", "a", "before", 0.0, "update_preimage", 4L),
            RowFactory.create("b", "a", "after", 4.0, "update_postimage", 5L),
            // c->a: a new row from a Debezium create.
            RowFactory.create("c", "a", "created", 3.0, "c", 1L));
    Map<String, String> options = writeOptions(COMPOSITE_PK_TABLE);
    options.put("operationColumn", "op");
    options.put("versionColumn", "ver");
    if (sparkClustersBatchWrites()) {
      // Spread the rows over partitions; Spark clusters them by primary key and sorts them.
      write(spark.createDataFrame(changes, COMPOSITE_PK_CDC_SCHEMA).repartition(4), options);
    } else {
      // Spark 3.1 does not cluster, so the input must already be clustered and sorted.
      options.put("inputClusteredByPrimaryKey", "true");
      write(
          spark
              .createDataFrame(changes, COMPOSITE_PK_CDC_SCHEMA)
              .repartition(4, functions.col("src_id"), functions.col("dst_id"))
              .sortWithinPartitions("src_id", "dst_id", "ver"),
          options);
    }

    assertThat(compositePkPayloads(COMPOSITE_PK_TABLE))
        .containsExactly("a->b", "updated", "b->a", "after", "c->a", "created");
  }

  @Test
  public void testCdcFeedOnAKeyColumnThatNeedsQuoting() {
    StructType schema =
        new StructType()
            .add("user-id", DataTypes.StringType, false)
            .add("note", DataTypes.StringType, true)
            .add("op", DataTypes.StringType, false)
            .add("ver", DataTypes.LongType, false);
    List<Row> changes =
        Arrays.asList(
            RowFactory.create("u1", "old", "insert", 1L),
            RowFactory.create("u1", "new", "update", 2L),
            RowFactory.create("u2", "gone", "insert", 1L),
            RowFactory.create("u2", null, "delete", 2L));
    Map<String, String> options = writeOptions(QUOTED_KEY_TABLE);
    options.put("operationColumn", "op");
    options.put("versionColumn", "ver");
    Dataset<Row> df = spark.createDataFrame(changes, schema);
    if (sparkClustersBatchWrites()) {
      // Spark clusters and sorts by `user-id`, which the connector quotes.
      df = df.repartition(4);
    } else {
      options.put("inputClusteredByPrimaryKey", "true");
      df = df.coalesce(1).sortWithinPartitions("user-id", "ver");
    }

    write(df, options);

    String keyColumn = usePostgreSql ? "\"user-id\"" : "`user-id`";
    List<Struct> rows = query("SELECT " + keyColumn + ", note FROM " + QUOTED_KEY_TABLE);
    assertThat(rows).hasSize(1);
    assertThat(rows.get(0).getString(0)).isEqualTo("u1");
    assertThat(rows.get(0).getString(1)).isEqualTo("new");
  }

  @Test
  public void testDeduplicationAcrossBatchesKeepsTheLastRow() {
    // Without clustering, the rows reach one writer in input order, two keys per batch, so x->a
    // and x->b are written by several batches, which must commit in order.
    List<Row> rows =
        Arrays.asList(
            RowFactory.create("x", "a", "1", null),
            RowFactory.create("x", "b", "1", null),
            RowFactory.create("x", "c", "1", null),
            RowFactory.create("x", "a", "2", null),
            RowFactory.create("x", "b", "2", null),
            RowFactory.create("x", "a", "3", null));
    Map<String, String> options = writeOptions(COMPOSITE_PK_TABLE);
    options.put("deduplicateByPrimaryKey", "true");
    options.put("clusterByPrimaryKey", "false");
    options.put("mutationsPerTransaction", "2");

    write(spark.createDataFrame(rows, COMPOSITE_PK_ROW_SCHEMA).coalesce(1), options);

    assertThat(compositePkPayloads(COMPOSITE_PK_TABLE))
        .containsExactly("x->a", "3", "x->b", "2", "x->c", "1");
  }

  // -----------------------------------------------------------------------------------------------
  // JSON and widened numeric writes.
  // -----------------------------------------------------------------------------------------------

  @Test
  public void testJsonStringsAndNarrowNumbersAreWritten() {
    StructType schema =
        new StructType()
            .add("id", DataTypes.IntegerType, false)
            .add("doc", DataTypes.StringType, true)
            .add("docs", DataTypes.createArrayType(DataTypes.StringType), true)
            .add("small", DataTypes.ShortType, true)
            .add("ratio", DataTypes.FloatType, true);
    write(
        spark.createDataFrame(
            Collections.singletonList(
                RowFactory.create(
                    7, "{\"a\":1}", Arrays.asList("{\"b\":2}", "[3]"), (short) 12, 0.5f)),
            schema),
        writeOptions(TYPES_TABLE));

    String sql =
        usePostgreSql
            ? "SELECT id, doc::text, array_length(docs, 1), small, ratio FROM incr_types"
            : "SELECT id, TO_JSON_STRING(doc), ARRAY_LENGTH(docs), small, ratio FROM incr_types";
    List<Struct> rows = query(sql);
    assertThat(rows).hasSize(1);
    Struct row = rows.get(0);
    assertThat(row.getLong(0)).isEqualTo(7L);
    assertThat(row.getString(1).replace(" ", "")).isEqualTo("{\"a\":1}");
    assertThat(row.getLong(2)).isEqualTo(2L);
    assertThat(row.getLong(3)).isEqualTo(12L);
    assertThat(row.getDouble(4)).isEqualTo(0.5);
  }

  // -----------------------------------------------------------------------------------------------
  // SpannerCatalog SQL and writes.
  // -----------------------------------------------------------------------------------------------

  @Test
  public void testCatalogInsertIsPositional() {
    String table = registerCatalog() + "." + COMPOSITE_PK_TABLE;

    // INSERT INTO matches columns by position, whatever the source columns are called.
    spark.sql(
        "INSERT INTO "
            + table
            + " SELECT dst_id, src_id, payload, score"
            + " FROM VALUES ('x', 'y', 'p', 1.5D) AS src(src_id, dst_id, payload, score)");

    assertThat(compositePkKeys(COMPOSITE_PK_TABLE)).containsExactly("y->x");
  }

  @Test
  public void testCatalogDeleteFrom() {
    seedCompositePkRows(COMPOSITE_PK_TABLE);
    String table = registerCatalog() + "." + COMPOSITE_PK_TABLE;

    spark.sql("DELETE FROM " + table + " WHERE src_id = 'a' AND dst_id = 'c'");
    assertThat(compositePkKeys(COMPOSITE_PK_TABLE)).containsExactly("a->b", "b->a");

    // A condition with an untranslatable OR branch (column = column) is rejected instead of
    // dropping the untranslatable disjunct and over-deleting rows.
    String untranslatableDelete =
        "DELETE FROM " + table + " WHERE NOT (src_id = 'a' OR src_id = dst_id)";
    assertThrows(Exception.class, () -> spark.sql(untranslatableDelete));
    assertThat(compositePkKeys(COMPOSITE_PK_TABLE)).containsExactly("a->b", "b->a");

    // A condition that is always false deletes nothing, and no condition deletes every row.
    spark.sql("DELETE FROM " + table + " WHERE 1 = 0");
    assertThat(compositePkKeys(COMPOSITE_PK_TABLE)).containsExactly("a->b", "b->a");
    spark.sql("DELETE FROM " + table);
    assertThat(compositePkKeys(COMPOSITE_PK_TABLE)).isEmpty();
  }

  @Test
  public void testCatalogInsertCastsValuesAndOverwriteReplacesRows() {
    String table = registerCatalog() + "." + COMPOSITE_PK_TABLE;

    // Spark casts the decimal literal and NULL to the FLOAT64 column, as for any catalog table.
    spark.sql("INSERT INTO " + table + " VALUES ('a', 'b', 'literal', 95.5)");
    spark
        .createDataFrame(
            Collections.singletonList(RowFactory.create("x", "y", "staged")),
            new StructType()
                .add("from_id", DataTypes.StringType, false)
                .add("to_id", DataTypes.StringType, false)
                .add("note", DataTypes.StringType, false))
        .createOrReplaceTempView("staging");
    spark.sql("INSERT INTO " + table + " SELECT from_id, to_id, note, NULL FROM staging");
    assertThat(compositePkPayloads(COMPOSITE_PK_TABLE))
        .containsExactly("a->b", "literal", "x->y", "staged");
    assertThat(scoreOf("a", "b")).isEqualTo(95.5);

    // INSERT OVERWRITE empties the table when the write starts.
    spark.sql("INSERT OVERWRITE " + table + " SELECT 'o', 'p', 'replaced', 1.0D");
    assertThat(compositePkPayloads(COMPOSITE_PK_TABLE)).containsExactly("o->p", "replaced");
  }

  @Test
  public void testCatalogWritesWithIncrementalOptions() throws Exception {
    seedCompositePkRows(COMPOSITE_PK_TABLE);
    String table = registerCatalog(/* acceptAnySchema= */ true) + "." + COMPOSITE_PK_TABLE;

    // A partial-row update, a key-only delete, and a CDC insert through df.writeTo.
    spark
        .createDataFrame(
            Collections.singletonList(RowFactory.create("a", "b", 9.5)),
            COMPOSITE_PK_KEY_SCHEMA.add("score", DataTypes.DoubleType, true))
        .writeTo(table)
        .option("enablePartialRowUpdates", "true")
        .option("mutationType", "update")
        .append();
    spark
        .createDataFrame(
            Collections.singletonList(RowFactory.create("a", "c")), COMPOSITE_PK_KEY_SCHEMA)
        .writeTo(table)
        .option("mutationType", "delete")
        .append();
    spark
        .createDataFrame(
            Collections.singletonList(RowFactory.create("d", "e", "cdc", null, "insert", 1L)),
            COMPOSITE_PK_CDC_SCHEMA)
        .drop("ver")
        .writeTo(table)
        .option("operationColumn", "op")
        .append();

    assertThat(compositePkPayloads(COMPOSITE_PK_TABLE))
        .containsExactly("a->b", "a to b", "b->a", "b to a", "d->e", "cdc");
    assertThat(scoreOf("a", "b")).isEqualTo(9.5);

    // With acceptAnySchema=true, SQL INSERT INTO also matches columns by name, not SELECT position.
    spark.sql(
        "INSERT INTO "
            + table
            + " SELECT 'by-name' AS payload, 2.5D AS score, 'n2' AS dst_id, 'n1' AS src_id");
    assertThat(compositePkPayloads(COMPOSITE_PK_TABLE)).containsEntry("n1->n2", "by-name");
  }

  @Test
  public void testCatalogWritesToGeneratedColumnTableAndMixedCaseLookup() throws Exception {
    if (sparkPassesCatalogWritePrivileges()) {
      String defaultCatalog = registerCatalog();
      String generatedTable = defaultCatalog + "." + GENERATED_TABLE;
      spark.sql("INSERT INTO " + generatedTable + " VALUES (1, 'one', 2, 5)");
      spark.sql(
          "INSERT INTO "
              + generatedTable
              + " (unit_price, qty, label, id) VALUES (7, 3, 'two', 2)");
      spark
          .createDataFrame(
              Collections.singletonList(RowFactory.create(3L, "three", 4L, 1L)),
              GENERATED_WRITABLE_SCHEMA)
          .writeTo(generatedTable)
          .append();
      assertThat(generatedTotals()).containsExactly(1L, 10L, 2L, 21L, 3L, 4L);

      // Reads and DELETE FROM still see the STORED generated column.
      assertThat(spark.table(generatedTable).columns())
          .asList()
          .containsExactly("id", "label", "qty", "unit_price", "total");
      spark.sql("DELETE FROM " + generatedTable + " WHERE total > 15");
      assertThat(generatedTotals()).containsExactly(1L, 10L, 3L, 4L);

      // Writing an explicit value to the generated column is rejected.
      String writeGeneratedSql = "INSERT INTO " + generatedTable + " VALUES (4, 'four', 1, 1, 999)";
      assertThrows(Exception.class, () -> spark.sql(writeGeneratedSql));

      // Mixed-case table lookup finds unquoted PostgreSQL tables and case-insensitive GoogleSQL
      // tables, matching SpannerTableSchema.
      assertThat(spark.table(defaultCatalog + "." + UNQUOTED_TABLE).columns())
          .asList()
          .containsExactly("id", "name");
    }

    String flexibleCatalog = registerCatalog(/* acceptAnySchema= */ true);
    spark
        .createDataFrame(
            Collections.singletonList(RowFactory.create(10L, "ten", 3L, 6L)),
            GENERATED_WRITABLE_SCHEMA)
        .writeTo(flexibleCatalog + "." + GENERATED_TABLE)
        .append();
    assertThat(generatedTotals().get(10L)).isEqualTo(18L);
  }

  // -----------------------------------------------------------------------------------------------
  // Structured Streaming.
  // -----------------------------------------------------------------------------------------------

  @Test
  public void testStreamingCdcMicroBatch() throws Exception {
    seedCompositePkRows(COMPOSITE_PK_TABLE);
    Path root = tempFolder.newFolder("stream").toPath();
    Path input = Files.createDirectories(root.resolve("input"));
    Files.write(
        input.resolve("batch_0.json"),
        ("{\"src_id\":\"a\",\"dst_id\":\"b\",\"payload\":\"streamed\",\"op\":\"update\"}\n"
                + "{\"src_id\":\"a\",\"dst_id\":\"c\",\"payload\":\"x\",\"op\":\"delete\"}\n"
                + "{\"src_id\":\"z\",\"dst_id\":\"z\",\"payload\":\"new\",\"op\":\"insert\"}\n")
            .getBytes(StandardCharsets.UTF_8));
    Map<String, String> options = writeOptions(COMPOSITE_PK_TABLE);
    options.put("operationColumn", "op");

    copyWithStreaming(
        COMPOSITE_PK_ROW_SCHEMA.add("op", DataTypes.StringType, false),
        input.toString(),
        options,
        root.resolve("checkpoint").toString());

    assertThat(compositePkPayloads(COMPOSITE_PK_TABLE))
        .containsExactly("a->b", "streamed", "b->a", "b to a", "z->z", "new");
  }

  /**
   * Copies the JSON files in {@code inputDir} to Spanner in one streaming micro-batch. The Spark 4
   * subclasses repeat this method, because Spark 4 changed the binary signatures of the streaming
   * reader and writer methods, and this class is compiled against Spark 3.1.
   */
  protected void copyWithStreaming(
      StructType schema, String inputDir, Map<String, String> options, String checkpointDir)
      throws Exception {
    StreamingQuery query =
        spark
            .readStream()
            .schema(schema)
            .json(inputDir)
            .writeStream()
            .format("cloud-spanner")
            .options(options)
            .option("checkpointLocation", checkpointDir)
            .trigger(Trigger.Once())
            .start();
    awaitStreamingQuery(query);
  }

  /** Waits for a streaming query that processes the available input and then stops. */
  protected static void awaitStreamingQuery(StreamingQuery query) throws Exception {
    if (!query.awaitTermination(120_000L)) {
      query.stop();
      throw new IllegalStateException("The streaming query did not finish in 120 seconds.");
    }
    if (query.exception().isDefined()) {
      throw query.exception().get();
    }
  }

  /** Registers a SpannerCatalog for this test's database and returns its name. */
  private String registerCatalog() {
    return registerCatalog(/* acceptAnySchema= */ false);
  }

  private String registerCatalog(boolean acceptAnySchema) {
    // Allocate a fresh catalog name per call so Spark instantiates a new SpannerCatalog without
    // calling CatalogManager.reset(), whose receiver changed from a class (Spark 3.1) to an
    // interface (Spark 4.2).
    String catalog = "incr_cat_" + nextCatalogId.incrementAndGet();
    for (Map.Entry<String, String> option : connectionProperties(usePostgreSql).entrySet()) {
      spark.conf().set("spark.sql.catalog." + catalog + "." + option.getKey(), option.getValue());
    }
    if (acceptAnySchema) {
      spark
          .conf()
          .set(
              "spark.sql.catalog." + catalog + "." + SpannerTable.ACCEPT_ANY_SCHEMA_OPTION, "true");
    }
    spark
        .conf()
        .set("spark.sql.catalog." + catalog, "com.google.cloud.spark.spanner.SpannerCatalog");
    return catalog;
  }

  /** Whether Spark passes TableWritePrivilege to TableCatalog.loadTable, which it does from 3.4. */
  private boolean sparkPassesCatalogWritePrivileges() {
    String[] version = spark.version().split("\\.");
    int major = Integer.parseInt(version[0]);
    return major > 3 || (major == 3 && Integer.parseInt(version[1]) >= 4);
  }

  /** Whether Spark clusters batch writes by primary key, which it does from Spark 3.2. */
  private boolean sparkClustersBatchWrites() {
    String[] version = spark.version().split("\\.");
    int major = Integer.parseInt(version[0]);
    return major > 3 || (major == 3 && Integer.parseInt(version[1]) >= 2);
  }

  // -----------------------------------------------------------------------------------------------
  // Table name case.
  // -----------------------------------------------------------------------------------------------

  @Test
  public void testMixedCaseTableOptionFindsUnquotedTable() {
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.LongType, false),
              DataTypes.createStructField("name", DataTypes.StringType, true),
            });
    write(
        spark.createDataFrame(
            Arrays.asList(RowFactory.create(1L, "one"), RowFactory.create(2L, "two")), schema),
        writeOptions(UNQUOTED_TABLE));
    write(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create(1L)),
            new StructType().add("id", DataTypes.LongType, false)),
        deleteOptions(UNQUOTED_TABLE));

    assertThat(unquotedTableRows()).containsExactly("2|two");

    // Reads, SaveMode.Overwrite, and DELETE use the name that Spanner stores in SQL statements.
    SpannerTable table = createSpannerTable(writeOptions(UNQUOTED_TABLE));
    assertThat(table.name()).isEqualTo(usePostgreSql ? "incrunquoted" : UNQUOTED_TABLE);
    assertThat(read(UNQUOTED_TABLE).collectAsList()).hasSize(1);
    overwrite(
        spark.createDataFrame(
            Arrays.asList(RowFactory.create(3L, "three"), RowFactory.create(4L, "four")), schema),
        writeOptions(UNQUOTED_TABLE));
    assertThat(unquotedTableRows()).containsExactly("3|three", "4|four").inOrder();
    spark.sql("DELETE FROM " + registerCatalog() + "." + UNQUOTED_TABLE + " WHERE id = 3");
    assertThat(unquotedTableRows()).containsExactly("4|four");
    table.deleteWhere(new Filter[] {new EqualTo("id", 4L)});
    assertThat(unquotedTableRows()).isEmpty();
  }

  @Test
  public void testCatalogDropAndSaveAsTableOverwriteOnUnquotedTable() throws Exception {
    StructType writeSchema =
        new StructType(
            new StructField[] {
              new StructField("id", DataTypes.LongType, false, SpannerCatalog.PRIMARY_KEY_METADATA),
              DataTypes.createStructField("name", DataTypes.StringType, true),
            });
    try {
      // 1. DROP TABLE with mixed-case name drops the lower-case unquoted table on PostgreSQL.
      write(
          spark.createDataFrame(
              Collections.singletonList(RowFactory.create(1L, "one")), writeSchema),
          writeOptions(UNQUOTED_TABLE));
      String catalog = registerCatalog();
      spark.sql("DROP TABLE " + catalog + "." + UNQUOTED_TABLE);
      assertThat(storedTablesMatchingIgnoreCase(UNQUOTED_TABLE)).isEmpty();

      // 2. SaveMode.Overwrite saveAsTable drops the lower-case unquoted table before creating the
      // replacement table, leaving a single table with the overwritten data.
      restoreUnquotedTable();
      write(
          spark.createDataFrame(
              Collections.singletonList(RowFactory.create(1L, "old")), writeSchema),
          writeOptions(UNQUOTED_TABLE));
      String overwriteCatalog = registerCatalog();
      spark
          .createDataFrame(
              Collections.singletonList(RowFactory.create(2L, "replaced")), writeSchema)
          .write()
          .format("cloud-spanner")
          .mode(SaveMode.Overwrite)
          .saveAsTable(overwriteCatalog + "." + UNQUOTED_TABLE);

      assertThat(storedTablesMatchingIgnoreCase(UNQUOTED_TABLE)).hasSize(1);
      List<Row> rows = spark.table(overwriteCatalog + "." + UNQUOTED_TABLE).collectAsList();
      assertThat(rows).hasSize(1);
      assertThat(rows.get(0).getLong(0)).isEqualTo(2L);
      assertThat(rows.get(0).getString(1)).isEqualTo("replaced");
    } finally {
      restoreUnquotedTable();
    }
  }

  @Test
  public void testPartialRowInsertOmittingDefaultAndIdentityPrimaryKeys() throws Exception {
    StructType valOnly = new StructType().add("val", DataTypes.StringType, true);
    Dataset<Row> upsertDf =
        spark.createDataFrame(Collections.singletonList(RowFactory.create("from-upsert")), valOnly);
    Dataset<Row> insertDf =
        spark.createDataFrame(Collections.singletonList(RowFactory.create("from-insert")), valOnly);

    // 1. DEFAULT (GENERATE_UUID()) primary key column.
    Map<String, String> defaultUpsertOpts = writeOptions(DEFAULT_PK_TABLE);
    defaultUpsertOpts.put("enablePartialRowUpdates", "true");
    write(upsertDf, defaultUpsertOpts);

    Map<String, String> defaultInsertOpts = writeOptions(DEFAULT_PK_TABLE);
    defaultInsertOpts.put("enablePartialRowUpdates", "true");
    defaultInsertOpts.put("mutationType", "insert");
    write(insertDf, defaultInsertOpts);

    List<Struct> defaultRows = query("SELECT id, val FROM " + DEFAULT_PK_TABLE + " ORDER BY val");
    assertThat(defaultRows).hasSize(2);
    assertThat(defaultRows.get(0).getString(0)).isNotEmpty();
    assertThat(defaultRows.get(0).getString(1)).isEqualTo("from-insert");
    assertThat(defaultRows.get(1).getString(0)).isNotEmpty();
    assertThat(defaultRows.get(1).getString(1)).isEqualTo("from-upsert");
    assertThat(defaultRows.get(0).getString(0)).isNotEqualTo(defaultRows.get(1).getString(0));

    // UPDATE, DELETE, and primary-key deduplication still reject omitting the DEFAULT key.
    Map<String, String> defaultUpdateOpts = writeOptions(DEFAULT_PK_TABLE);
    defaultUpdateOpts.put("enablePartialRowUpdates", "true");
    defaultUpdateOpts.put("mutationType", "update");
    Exception updateEx = assertThrows(Exception.class, () -> write(upsertDf, defaultUpdateOpts));
    assertThat(messageChain(updateEx)).contains("Missing primary key column 'id'");

    Exception deleteEx =
        assertThrows(Exception.class, () -> write(upsertDf, deleteOptions(DEFAULT_PK_TABLE)));
    assertThat(messageChain(deleteEx)).contains("Missing primary key column 'id'");

    Map<String, String> defaultDedupOpts = writeOptions(DEFAULT_PK_TABLE);
    defaultDedupOpts.put("enablePartialRowUpdates", "true");
    defaultDedupOpts.put("deduplicateByPrimaryKey", "true");
    Exception dedupEx = assertThrows(Exception.class, () -> write(upsertDf, defaultDedupOpts));
    assertThat(messageChain(dedupEx)).contains("Missing primary key column 'id'");

    // 2. GENERATED BY DEFAULT AS IDENTITY primary key column.
    Map<String, String> identityUpsertOpts = writeOptions(IDENTITY_PK_TABLE);
    identityUpsertOpts.put("enablePartialRowUpdates", "true");
    write(upsertDf, identityUpsertOpts);

    Map<String, String> identityInsertOpts = writeOptions(IDENTITY_PK_TABLE);
    identityInsertOpts.put("enablePartialRowUpdates", "true");
    identityInsertOpts.put("mutationType", "insert");
    write(insertDf, identityInsertOpts);

    List<Struct> identityRows = query("SELECT id, val FROM " + IDENTITY_PK_TABLE + " ORDER BY val");
    assertThat(identityRows).hasSize(2);
    assertThat(identityRows.get(0).isNull(0)).isFalse();
    assertThat(identityRows.get(0).getString(1)).isEqualTo("from-insert");
    assertThat(identityRows.get(1).isNull(0)).isFalse();
    assertThat(identityRows.get(1).getString(1)).isEqualTo("from-upsert");
    assertThat(identityRows.get(0).getLong(0)).isNotEqualTo(identityRows.get(1).getLong(0));

    // 3. PostgreSQL SERIAL primary key column.
    if (usePostgreSql) {
      Map<String, String> props = connectionProperties(/* usePostgreSql= */ true);
      String instanceId = props.get("instanceId");
      String databaseId = props.get("databaseId");
      String serialTable = "incr_serial_pk";
      try {
        SpannerInformationSchema pgSchema = infoSchema();
        fixtureSpanner
            .getDatabaseAdminClient()
            .updateDatabaseDdl(
                instanceId,
                databaseId,
                Arrays.asList(
                    "ALTER DATABASE "
                        + pgSchema.quoteIdentifier(databaseId)
                        + " SET spanner.default_sequence_kind = 'bit_reversed_positive'",
                    "CREATE TABLE IF NOT EXISTS "
                        + pgSchema.quoteIdentifier(serialTable)
                        + " (id serial PRIMARY KEY, val text, note text)"),
                /* operationId= */ null)
            .get();

        Map<String, String> serialUpsertOpts = writeOptions(serialTable);
        serialUpsertOpts.put("enablePartialRowUpdates", "true");
        write(upsertDf, serialUpsertOpts);

        Map<String, String> serialInsertOpts = writeOptions(serialTable);
        serialInsertOpts.put("enablePartialRowUpdates", "true");
        serialInsertOpts.put("mutationType", "insert");
        write(insertDf, serialInsertOpts);

        List<Struct> serialRows = query("SELECT id, val FROM " + serialTable + " ORDER BY val");
        assertThat(serialRows).hasSize(2);
        assertThat(serialRows.get(0).isNull(0)).isFalse();
        assertThat(serialRows.get(0).getString(1)).isEqualTo("from-insert");
        assertThat(serialRows.get(1).isNull(0)).isFalse();
        assertThat(serialRows.get(1).getString(1)).isEqualTo("from-upsert");
        assertThat(serialRows.get(0).getLong(0)).isNotEqualTo(serialRows.get(1).getLong(0));
      } finally {
        fixtureSpanner
            .getDatabaseAdminClient()
            .updateDatabaseDdl(
                instanceId,
                databaseId,
                Collections.singletonList("DROP TABLE IF EXISTS " + serialTable),
                /* operationId= */ null)
            .get();
      }
    }
  }

  @Test
  public void testGoogleSqlSingletonTablePartialAndCommitTimestampWrites() {
    Assume.assumeFalse("PostgreSQL does not support empty PRIMARY KEY () tables.", usePostgreSql);

    // 1. enablePartialRowUpdates=true write on a PRIMARY KEY () table.
    Map<String, String> partialOpts = writeOptions(SINGLETON_TABLE);
    partialOpts.put("enablePartialRowUpdates", "true");
    write(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("v1")),
            new StructType().add("val", DataTypes.StringType, true)),
        partialOpts);
    List<Struct> afterPartial = query("SELECT val, note, updated_at FROM " + SINGLETON_TABLE);
    assertThat(afterPartial).hasSize(1);
    assertThat(afterPartial.get(0).getString(0)).isEqualTo("v1");
    assertThat(afterPartial.get(0).isNull(1)).isTrue();
    assertThat(afterPartial.get(0).isNull(2)).isTrue();

    // 2. Partial-row write with commitTimestampColumns preserves val and stamps updated_at.
    Map<String, String> partialTsOpts = writeOptions(SINGLETON_TABLE);
    partialTsOpts.put("enablePartialRowUpdates", "true");
    partialTsOpts.put("commitTimestampColumns", "updated_at");
    write(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("n2")),
            new StructType().add("note", DataTypes.StringType, true)),
        partialTsOpts);
    List<Struct> afterPartialTs = query("SELECT val, note, updated_at FROM " + SINGLETON_TABLE);
    assertThat(afterPartialTs).hasSize(1);
    assertThat(afterPartialTs.get(0).getString(0)).isEqualTo("v1");
    assertThat(afterPartialTs.get(0).getString(1)).isEqualTo("n2");
    assertThat(afterPartialTs.get(0).isNull(2)).isFalse();

    // 3. Full-row write with commitTimestampColumns (no enablePartialRowUpdates).
    Map<String, String> fullTsOpts = writeOptions(SINGLETON_TABLE);
    fullTsOpts.put("commitTimestampColumns", "updated_at");
    write(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("v3", "n3")),
            new StructType()
                .add("val", DataTypes.StringType, true)
                .add("note", DataTypes.StringType, true)),
        fullTsOpts);
    List<Struct> afterFullTs = query("SELECT val, note, updated_at FROM " + SINGLETON_TABLE);
    assertThat(afterFullTs).hasSize(1);
    assertThat(afterFullTs.get(0).getString(0)).isEqualTo("v3");
    assertThat(afterFullTs.get(0).getString(1)).isEqualTo("n3");
    assertThat(afterFullTs.get(0).isNull(2)).isFalse();

    // 4. DELETE, UPDATE, and deduplicateByPrimaryKey still fail closed on empty primary keys.
    Dataset<Row> singleVal =
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("v4")),
            new StructType().add("val", DataTypes.StringType, true));
    Exception delEx =
        assertThrows(Exception.class, () -> write(singleVal, deleteOptions(SINGLETON_TABLE)));
    assertThat(messageChain(delEx)).contains("Could not determine the primary key columns");

    Map<String, String> updateOpts = writeOptions(SINGLETON_TABLE);
    updateOpts.put("enablePartialRowUpdates", "true");
    updateOpts.put("mutationType", "update");
    Exception updEx = assertThrows(Exception.class, () -> write(singleVal, updateOpts));
    assertThat(messageChain(updEx)).contains("Could not determine the primary key columns");

    Map<String, String> dedupOpts = writeOptions(SINGLETON_TABLE);
    dedupOpts.put("enablePartialRowUpdates", "true");
    dedupOpts.put("deduplicateByPrimaryKey", "true");
    Exception dedupEx = assertThrows(Exception.class, () -> write(singleVal, dedupOpts));
    assertThat(messageChain(dedupEx)).contains("Could not determine the primary key columns");
  }

  private List<String> storedTablesMatchingIgnoreCase(String tableName) {
    Statement stmt =
        usePostgreSql
            ? Statement.newBuilder(
                    "SELECT table_name FROM information_schema.tables"
                        + " WHERE table_schema = 'public' AND LOWER(table_name) = LOWER($1)")
                .bind("p1")
                .to(tableName)
                .build()
            : Statement.newBuilder(
                    "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES"
                        + " WHERE TABLE_SCHEMA = '' AND UPPER(TABLE_NAME) = UPPER(@tableName)")
                .bind("tableName")
                .to(tableName)
                .build();
    List<String> names = new ArrayList<>();
    for (Struct row : query(stmt)) {
      names.add(row.getString(0));
    }
    return names;
  }

  private void restoreUnquotedTable() throws Exception {
    Map<String, String> props = connectionProperties(usePostgreSql);
    SpannerInformationSchema schemaInfo = infoSchema();
    List<String> ddl = new ArrayList<>();
    for (String existing : storedTablesMatchingIgnoreCase(UNQUOTED_TABLE)) {
      ddl.add(schemaInfo.dropTableDdl(existing));
    }
    ddl.add(
        usePostgreSql
            ? "CREATE TABLE IncrUnquoted (id bigint NOT NULL, name text, PRIMARY KEY (id))"
            : "CREATE TABLE IncrUnquoted (id INT64 NOT NULL, name STRING(MAX)) PRIMARY KEY (id)");
    fixtureSpanner
        .getDatabaseAdminClient()
        .updateDatabaseDdl(props.get("instanceId"), props.get("databaseId"), ddl, null)
        .get();
  }

  /** Returns the rows of {@code IncrUnquoted} as "id|name", ordered by id. */
  private List<String> unquotedTableRows() {
    List<String> rows = new ArrayList<>();
    // Unquoted in both dialects, so PostgreSQL also folds it to lower case.
    for (Struct row : query("SELECT id, name FROM " + UNQUOTED_TABLE + " ORDER BY id")) {
      rows.add(row.getLong(0) + "|" + row.getString(1));
    }
    return rows;
  }

  // -----------------------------------------------------------------------------------------------
  // STORED generated non-key column.
  // -----------------------------------------------------------------------------------------------

  @Test
  public void testReadIncludesGeneratedColumn() {
    seedGeneratedRows();

    Dataset<Row> df = read(GENERATED_TABLE);

    assertThat(Arrays.asList(df.columns()))
        .containsExactly("id", "label", "qty", "unit_price", "total");
    Map<Long, Long> totals = new TreeMap<>();
    for (Row row : df.collectAsList()) {
      totals.put(row.<Long>getAs("id"), row.<Long>getAs("total"));
    }
    assertThat(totals).containsExactly(1L, 10L, 2L, 21L, 3L, 4L);
    // The generated column can also be filtered on.
    List<Long> filteredIds =
        df.filter("total > 15").select("id").collectAsList().stream()
            .map(row -> row.getLong(0))
            .collect(Collectors.toList());
    assertThat(filteredIds).containsExactly(2L);
  }

  @Test
  public void testUpsertOmittingGeneratedColumnLetsSpannerComputeIt() {
    // A full-row write of the writable columns: enablePartialRowUpdates is not needed.
    write(
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(1L, "one", 2L, 5L), RowFactory.create(2L, "two", 3L, 7L)),
            GENERATED_WRITABLE_SCHEMA),
        writeOptions(GENERATED_TABLE));
    assertThat(generatedTotals()).containsExactly(1L, 10L, 2L, 21L);

    // Upserting an existing row recomputes its generated value.
    write(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create(1L, "one-v2", 4L, 5L)),
            GENERATED_WRITABLE_SCHEMA),
        writeOptions(GENERATED_TABLE));
    assertThat(generatedTotals()).containsExactly(1L, 20L, 2L, 21L);
  }

  @Test
  public void testWriteIncludingGeneratedColumnIsRejected() {
    Dataset<Row> df =
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create(1L, "one", 2L, 5L, 999L)),
            GENERATED_FULL_SCHEMA);

    Exception e = assertThrows(Exception.class, () -> write(df, writeOptions(GENERATED_TABLE)));

    assertThat(messageChain(e).toLowerCase(Locale.ROOT)).contains("generated column");
    assertThat(generatedTotals()).isEmpty();
  }

  @Test
  public void testPartialUpdateIncludingGeneratedColumnIsRejected() {
    seedGeneratedRows();
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.LongType, false),
              DataTypes.createStructField("total", DataTypes.LongType, true),
            });
    Dataset<Row> df =
        spark.createDataFrame(Collections.singletonList(RowFactory.create(1L, 999L)), schema);

    Exception e =
        assertThrows(Exception.class, () -> write(df, partialUpdateOptions(GENERATED_TABLE)));

    assertThat(messageChain(e).toLowerCase(Locale.ROOT)).contains("generated column");
    assertThat(generatedTotals()).containsExactly(1L, 10L, 2L, 21L, 3L, 4L);
  }

  @Test
  public void testDeleteWithFullRowsReadBackIncludingGeneratedColumn() {
    seedGeneratedRows();
    Dataset<Row> toDelete = read(GENERATED_TABLE).filter("id IN (1, 2)");
    // Precondition: rows read back from the connector carry the generated column.
    assertThat(Arrays.asList(toDelete.columns())).contains("total");

    write(toDelete, deleteOptions(GENERATED_TABLE));

    assertThat(generatedTotals()).containsExactly(3L, 4L);
  }

  @Test
  public void testDeleteWithExplicitFullRowsIncludingGeneratedColumn() {
    seedGeneratedRows();
    Dataset<Row> toDelete =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(1L, "one", 2L, 5L, 10L),
                RowFactory.create(2L, "two", 3L, 7L, 21L)),
            GENERATED_FULL_SCHEMA);

    write(toDelete, deleteOptions(GENERATED_TABLE));

    assertThat(generatedTotals()).containsExactly(3L, 4L);
  }

  // -----------------------------------------------------------------------------------------------
  // STORED generated column in the primary key: PRIMARY KEY (shard_id, id).
  // -----------------------------------------------------------------------------------------------

  @Test
  public void testUpsertOmittingGeneratedPrimaryKeyColumn() {
    write(
        spark.createDataFrame(
            Arrays.asList(RowFactory.create("k1", "v1", null), RowFactory.create("k2", "v2", "n2")),
            GENERATED_PK_WRITABLE_SCHEMA),
        writeOptions(GENERATED_PK_TABLE));
    // Upserting an existing row updates it in place (no second row under another shard_id).
    write(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("k1", "v1-v2", "n1")),
            GENERATED_PK_WRITABLE_SCHEMA),
        writeOptions(GENERATED_PK_TABLE));

    Map<String, Struct> rows = generatedPkRows();
    assertThat(rows.keySet()).containsExactly("k1", "k2");
    assertThat(rows.get("k1").getString("val")).isEqualTo("v1-v2");
    assertThat(rows.get("k1").getString("note")).isEqualTo("n1");
    assertThat(rows.get("k2").getString("val")).isEqualTo("v2");
    assertThat(rows.get("k2").getString("note")).isEqualTo("n2");
    for (Struct row : rows.values()) {
      assertThat(row.getLong("shard_id")).isIn(Range.closedOpen(0L, 16L));
    }
  }

  @Test
  public void testUpsertIncludingGeneratedPrimaryKeyColumnIsRejected() {
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("shard_id", DataTypes.LongType, false),
              DataTypes.createStructField("id", DataTypes.StringType, false),
              DataTypes.createStructField("val", DataTypes.StringType, false),
              DataTypes.createStructField("note", DataTypes.StringType, true),
            });
    Dataset<Row> df =
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create(0L, "k1", "v1", null)), schema);

    Exception e = assertThrows(Exception.class, () -> write(df, writeOptions(GENERATED_PK_TABLE)));

    String message = messageChain(e).toLowerCase(Locale.ROOT);
    // Not just "generated": the table name incr_generated_pk appears in unrelated errors too.
    assertThat(message).containsMatch("generated (primary key )?column");
    assertThat(message).contains("shard_id");
    assertThat(generatedPkRows()).isEmpty();
  }

  @Test
  public void testInsertAndReplaceOmittingGeneratedPrimaryKeyColumn() {
    Map<String, String> insertOptions = writeOptions(GENERATED_PK_TABLE);
    insertOptions.put("mutationType", "insert");
    write(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("k1", "v1", "n1")),
            GENERATED_PK_WRITABLE_SCHEMA),
        insertOptions);
    Map<String, String> replaceOptions = writeOptions(GENERATED_PK_TABLE);
    replaceOptions.put("mutationType", "replace");
    write(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("k1", "v1-replaced", null)),
            GENERATED_PK_WRITABLE_SCHEMA),
        replaceOptions);

    Map<String, Struct> rows = generatedPkRows();
    assertThat(rows.keySet()).containsExactly("k1");
    assertThat(rows.get("k1").getString("val")).isEqualTo("v1-replaced");
    assertThat(rows.get("k1").isNull("note")).isTrue();
    assertThat(rows.get("k1").getLong("shard_id")).isIn(Range.closedOpen(0L, 16L));
  }

  @Test
  public void testDeleteIncludingGeneratedPrimaryKeyColumn() {
    seedGeneratedPkRows();
    long shardOfK1 = shardIdOf("k1");
    // Key columns in the reverse order of PRIMARY KEY (shard_id, id).
    StructType keySchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.StringType, false),
              DataTypes.createStructField("shard_id", DataTypes.LongType, false),
            });
    Dataset<Row> toDelete =
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("k1", shardOfK1)), keySchema);

    write(toDelete, deleteOptions(GENERATED_PK_TABLE));

    assertThat(generatedPkRows().keySet()).containsExactly("k2", "k3");
  }

  @Test
  public void testDeleteWithFullRowsReadBackIncludingGeneratedPrimaryKey() {
    seedGeneratedPkRows();
    Dataset<Row> toDelete = read(GENERATED_PK_TABLE).filter("id = 'k1'");
    // Precondition: rows read back from the connector carry the generated key column.
    assertThat(Arrays.asList(toDelete.columns())).contains("shard_id");

    write(toDelete, deleteOptions(GENERATED_PK_TABLE));

    assertThat(generatedPkRows().keySet()).containsExactly("k2", "k3");
  }

  @Test
  public void testDeleteWithoutGeneratedPrimaryKeyColumnFails() {
    seedGeneratedPkRows();
    StructType idOnlySchema =
        new StructType(
            new StructField[] {DataTypes.createStructField("id", DataTypes.StringType, false)});
    Dataset<Row> df =
        spark.createDataFrame(Collections.singletonList(RowFactory.create("k1")), idOnlySchema);

    Exception e = assertThrows(Exception.class, () -> write(df, deleteOptions(GENERATED_PK_TABLE)));

    String message = messageChain(e).toLowerCase(Locale.ROOT);
    assertThat(message).contains("key");
    assertThat(message).contains("shard_id");
    assertThat(generatedPkRows().keySet()).containsExactly("k1", "k2", "k3");
  }

  @Test
  public void testPartialUpdateIncludingGeneratedPrimaryKeyColumn() {
    seedGeneratedPkRows();
    long shardOfK1 = shardIdOf("k1");
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("shard_id", DataTypes.LongType, false),
              DataTypes.createStructField("id", DataTypes.StringType, false),
              DataTypes.createStructField("note", DataTypes.StringType, true),
            });
    Dataset<Row> update =
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create(shardOfK1, "k1", "updated")), schema);

    write(update, partialUpdateOptions(GENERATED_PK_TABLE));

    Map<String, Struct> rows = generatedPkRows();
    assertThat(rows.keySet()).containsExactly("k1", "k2", "k3");
    assertThat(rows.get("k1").getLong("shard_id")).isEqualTo(shardOfK1);
    assertThat(rows.get("k1").getString("val")).isEqualTo("v1");
    assertThat(rows.get("k1").getString("note")).isEqualTo("updated");
    assertThat(rows.get("k2").getString("note")).isEqualTo("n2");
  }

  @Test
  public void testPartialUpdateWithoutGeneratedPrimaryKeyColumn() {
    seedGeneratedPkRows();
    long shardOfK1 = shardIdOf("k1");
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.StringType, false),
              DataTypes.createStructField("note", DataTypes.StringType, true),
            });
    Dataset<Row> update =
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("k1", "updated")), schema);

    write(update, partialUpdateOptions(GENERATED_PK_TABLE));

    Map<String, Struct> rows = generatedPkRows();
    assertThat(rows.keySet()).containsExactly("k1", "k2", "k3");
    assertThat(rows.get("k1").getLong("shard_id")).isEqualTo(shardOfK1);
    assertThat(rows.get("k1").getString("val")).isEqualTo("v1");
    assertThat(rows.get("k1").getString("note")).isEqualTo("updated");
    assertThat(rows.get("k2").getString("note")).isEqualTo("n2");
  }

  // -----------------------------------------------------------------------------------------------
  // Partial-column updates on a table with NOT NULL non-key columns.
  // -----------------------------------------------------------------------------------------------

  @Test
  public void testPartialUpdateWithNotNullColumnsUpdatesOnlyProvidedColumns() {
    seedNotNullRows();

    // The key plus one NOT NULL column, in a different order than the table.
    StructType statusSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("status", DataTypes.StringType, false),
              DataTypes.createStructField("id", DataTypes.LongType, false),
            });
    write(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create("inactive", 1L)), statusSchema),
        partialUpdateOptions(NOT_NULL_TABLE));
    // The key plus a NOT NULL and a nullable column of another row.
    StructType counterSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.LongType, false),
              DataTypes.createStructField("counter", DataTypes.LongType, false),
              DataTypes.createStructField("note", DataTypes.StringType, true),
            });
    write(
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create(2L, 21L, "second")), counterSchema),
        partialUpdateOptions(NOT_NULL_TABLE));

    assertThat(notNullRows())
        .containsExactly("1|alpha|inactive|10|first", "2|beta|active|21|second")
        .inOrder();
  }

  @Test
  public void testDuplicateColumnNamesAreRejected() {
    seedNotNullRows();
    // "status" and "STATUS" name the same Spanner column.
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.LongType, false),
              DataTypes.createStructField("status", DataTypes.StringType, false),
              DataTypes.createStructField("STATUS", DataTypes.StringType, false),
            });
    Dataset<Row> df =
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create(1L, "inactive", "deleted")), schema);

    Exception e =
        assertThrows(Exception.class, () -> write(df, partialUpdateOptions(NOT_NULL_TABLE)));

    assertThat(messageChain(e).toLowerCase(Locale.ROOT)).contains("duplicate");
    assertThat(notNullRows())
        .containsExactly("1|alpha|active|10|first", "2|beta|active|20|null")
        .inOrder();
  }

  // -----------------------------------------------------------------------------------------------
  // UUID primary key.
  // -----------------------------------------------------------------------------------------------

  @Test
  public void testDeleteByUuidPrimaryKey() {
    UUID keep = UUID.fromString("00000000-0000-4000-8000-000000000001");
    UUID drop = UUID.fromString("00000000-0000-4000-8000-000000000002");
    dbClient().write(Arrays.asList(uuidPkRow(keep, "keep"), uuidPkRow(drop, "drop")));
    // Spark has no UUID type, so the key-only DataFrame carries the id as a string.
    StructType keySchema =
        new StructType(
            new StructField[] {DataTypes.createStructField("id", DataTypes.StringType, false)});
    Dataset<Row> toDelete =
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create(drop.toString())), keySchema);

    write(toDelete, deleteOptions(UUID_PK_TABLE));

    assertThat(uuidPkRows()).containsExactly(keep + "->keep");
  }

  @Test
  public void testMixedCaseUuidPrimaryKeysAreCoalesced() {
    String upper = "550E8400-E29B-41D4-A716-446655440000";
    String between = "550F8400-E29B-41D4-A716-446655440000";
    String lower = "550e8400-e29b-41d4-a716-446655440000";
    StructType rowSchema =
        new StructType()
            .add("id", DataTypes.StringType, false)
            .add("val", DataTypes.StringType, true);
    Dataset<Row> deduplicated =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(upper, "first"),
                RowFactory.create(between, "between"),
                RowFactory.create(lower, "second")),
            rowSchema);
    Map<String, String> dedupOptions = writeOptions(UUID_PK_TABLE);
    dedupOptions.put("deduplicateByPrimaryKey", "true");

    // Put all rows in one partition sorted upper < between < lower non-adjacently in the same task;
    // the writer still coalesces the two cases of the same UUID key.
    if (sparkClustersBatchWrites()) {
      String previousPartitions = spark.conf().get("spark.sql.shuffle.partitions");
      try {
        spark.conf().set("spark.sql.shuffle.partitions", "1");
        write(deduplicated, dedupOptions);
      } finally {
        spark.conf().set("spark.sql.shuffle.partitions", previousPartitions);
      }
    } else {
      write(deduplicated.coalesce(1).sortWithinPartitions("id"), dedupOptions);
    }
    assertThat(uuidPkRows())
        .containsExactly(lower + "->second", between.toLowerCase(Locale.ROOT) + "->between");

    // versionColumn rejects mixed-case UUID keys until the caller normalizes their case.
    StructType versionedSchema = rowSchema.add("ver", DataTypes.LongType, false);
    Dataset<Row> versioned =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(upper, "newer", 2L), RowFactory.create(lower, "stale", 1L)),
            versionedSchema);
    Map<String, String> unnormalizedOptions = writeOptions(UUID_PK_TABLE);
    unnormalizedOptions.put("versionColumn", "ver");
    Exception rejected =
        assertThrows(Exception.class, () -> write(versioned.repartition(2), unnormalizedOptions));
    assertThat(messageChain(rejected)).contains("inputClusteredByPrimaryKey=true");

    Dataset<Row> normalized = versioned.withColumn("id", functions.lower(functions.col("id")));
    Map<String, String> normalizedOptions = writeOptions(UUID_PK_TABLE);
    normalizedOptions.put("versionColumn", "ver");
    normalizedOptions.put("inputClusteredByPrimaryKey", "true");
    if (sparkClustersBatchWrites()) {
      write(normalized.repartition(2), normalizedOptions);
    } else {
      write(
          normalized.repartition(2, functions.col("id")).sortWithinPartitions("id", "ver"),
          normalizedOptions);
    }
    assertThat(uuidPkRows())
        .containsExactly(lower + "->newer", between.toLowerCase(Locale.ROOT) + "->between");
  }

  // -----------------------------------------------------------------------------------------------
  // Helpers.
  // -----------------------------------------------------------------------------------------------

  /** Builds the {@link SpannerTable} class that this Spark version's table provider creates. */
  protected SpannerTable createSpannerTable(Map<String, String> options) {
    return new SpannerTable(options);
  }

  private DatabaseClient dbClient() {
    return usePostgreSql ? postgreSqlClient : googleSqlClient;
  }

  private SpannerInformationSchema infoSchema() {
    return SpannerInformationSchema.create(
        usePostgreSql ? Dialect.POSTGRESQL : Dialect.GOOGLE_STANDARD_SQL);
  }

  /** Returns {@code table} quoted as an SQL identifier for the active dialect. */
  private String sqlTable(String table) {
    return infoSchema().quoteIdentifier(table);
  }

  private Map<String, String> writeOptions(String table) {
    Map<String, String> options = connectionProperties(usePostgreSql);
    options.put("table", table);
    return options;
  }

  private Map<String, String> deleteOptions(String table) {
    Map<String, String> options = writeOptions(table);
    options.put("mutationType", "delete");
    return options;
  }

  private Map<String, String> partialUpdateOptions(String table) {
    Map<String, String> options = writeOptions(table);
    options.put("enablePartialRowUpdates", "true");
    options.put("mutationType", "update");
    return options;
  }

  private static void write(Dataset<Row> df, Map<String, String> options) {
    df.write().format("cloud-spanner").options(options).mode(SaveMode.Append).save();
  }

  private static void overwrite(Dataset<Row> df, Map<String, String> options) {
    df.write().format("cloud-spanner").options(options).mode(SaveMode.Overwrite).save();
  }

  /** Returns a DataFrame of full {@code incr_composite_pk} rows: src_id, dst_id, payload, score. */
  private Dataset<Row> compositePkRows(Row... rows) {
    return spark.createDataFrame(Arrays.asList(rows), COMPOSITE_PK_ROW_SCHEMA);
  }

  private Dataset<Row> read(String table) {
    return spark.read().format("cloud-spanner").options(writeOptions(table)).load();
  }

  private List<Struct> query(String sql) {
    return query(Statement.of(sql));
  }

  private List<Struct> query(Statement statement) {
    List<Struct> rows = new ArrayList<>();
    try (ResultSet resultSet = dbClient().singleUse().executeQuery(statement)) {
      while (resultSet.next()) {
        rows.add(resultSet.getCurrentRowAsStruct());
      }
    }
    return rows;
  }

  private void seedCompositePkRows(String table) {
    dbClient()
        .write(
            Arrays.asList(
                compositePkRow(table, "a", "b"),
                compositePkRow(table, "b", "a"),
                compositePkRow(table, "a", "c")));
  }

  private static Mutation compositePkRow(String table, String srcId, String dstId) {
    return Mutation.newInsertBuilder(table)
        .set("src_id")
        .to(srcId)
        .set("dst_id")
        .to(dstId)
        .set("payload")
        .to(srcId + " to " + dstId)
        .build();
  }

  private double scoreOf(String srcId, String dstId) {
    Statement stmt =
        usePostgreSql
            ? Statement.newBuilder(
                    "SELECT score FROM "
                        + sqlTable(COMPOSITE_PK_TABLE)
                        + " WHERE src_id = $1 AND dst_id = $2")
                .bind("p1")
                .to(srcId)
                .bind("p2")
                .to(dstId)
                .build()
            : Statement.newBuilder(
                    "SELECT score FROM "
                        + sqlTable(COMPOSITE_PK_TABLE)
                        + " WHERE src_id = @srcId AND dst_id = @dstId")
                .bind("srcId")
                .to(srcId)
                .bind("dstId")
                .to(dstId)
                .build();
    List<Struct> rows = query(stmt);
    assertThat(rows).hasSize(1);
    return rows.get(0).getDouble(0);
  }

  /** Returns the payloads of {@code table} by key, as "src_id->dst_id". */
  private Map<String, String> compositePkPayloads(String table) {
    Map<String, String> payloads = new TreeMap<>();
    for (Struct row : query("SELECT src_id, dst_id, payload FROM " + sqlTable(table))) {
      payloads.put(row.getString(0) + "->" + row.getString(1), row.getString(2));
    }
    return payloads;
  }

  /** Returns the keys of {@code table} as "src_id->dst_id". */
  private List<String> compositePkKeys(String table) {
    List<String> keys = new ArrayList<>();
    for (Struct row : query("SELECT src_id, dst_id FROM " + sqlTable(table))) {
      keys.add(row.getString(0) + "->" + row.getString(1));
    }
    return keys;
  }

  /** Seeds ids 1, 2 and 3, whose generated totals are 10, 21 and 4. */
  private void seedGeneratedRows() {
    dbClient()
        .write(
            Arrays.asList(
                generatedRow(1L, "one", 2L, 5L),
                generatedRow(2L, "two", 3L, 7L),
                generatedRow(3L, "three", 4L, 1L)));
  }

  private static Mutation generatedRow(long id, String label, long qty, long unitPrice) {
    return Mutation.newInsertBuilder(GENERATED_TABLE)
        .set("id")
        .to(id)
        .set("label")
        .to(label)
        .set("qty")
        .to(qty)
        .set("unit_price")
        .to(unitPrice)
        .build();
  }

  /** Returns id -> generated total for every row of {@code incr_generated}. */
  private Map<Long, Long> generatedTotals() {
    Map<Long, Long> totals = new TreeMap<>();
    for (Struct row : query("SELECT id, total FROM incr_generated")) {
      totals.put(row.getLong(0), row.isNull(1) ? null : row.getLong(1));
    }
    return totals;
  }

  /** Seeds ids k1, k2 and k3. Spanner computes their shard_id. */
  private void seedGeneratedPkRows() {
    dbClient()
        .write(
            Arrays.asList(
                generatedPkRow("k1", "v1", "n1"),
                generatedPkRow("k2", "v2", "n2"),
                generatedPkRow("k3", "v3", "n3")));
  }

  private static Mutation generatedPkRow(String id, String val, String note) {
    return Mutation.newInsertBuilder(GENERATED_PK_TABLE)
        .set("id")
        .to(id)
        .set("val")
        .to(val)
        .set("note")
        .to(note)
        .build();
  }

  /** Returns id -> row (id, shard_id, val, note) for every row of {@code incr_generated_pk}. */
  private Map<String, Struct> generatedPkRows() {
    Map<String, Struct> rows = new TreeMap<>();
    for (Struct row : query("SELECT id, shard_id, val, note FROM incr_generated_pk")) {
      rows.put(row.getString("id"), row);
    }
    return rows;
  }

  private long shardIdOf(String id) {
    Statement stmt =
        usePostgreSql
            ? Statement.newBuilder("SELECT shard_id FROM incr_generated_pk WHERE id = $1")
                .bind("p1")
                .to(id)
                .build()
            : Statement.newBuilder("SELECT shard_id FROM incr_generated_pk WHERE id = @id")
                .bind("id")
                .to(id)
                .build();
    List<Struct> rows = query(stmt);
    assertThat(rows).hasSize(1);
    return rows.get(0).getLong(0);
  }

  private void seedNotNullRows() {
    dbClient()
        .write(
            Arrays.asList(
                notNullRow(1L, "alpha", "active", 10L, "first"),
                notNullRow(2L, "beta", "active", 20L, null)));
  }

  private static Mutation notNullRow(
      long id, String name, String status, long counter, String note) {
    return Mutation.newInsertBuilder(NOT_NULL_TABLE)
        .set("id")
        .to(id)
        .set("name")
        .to(name)
        .set("status")
        .to(status)
        .set("counter")
        .to(counter)
        .set("note")
        .to(note)
        .build();
  }

  /** Returns the rows of {@code incr_not_null} as "id|name|status|counter|note", ordered by id. */
  private List<String> notNullRows() {
    List<String> rows = new ArrayList<>();
    for (Struct row :
        query("SELECT id, name, status, counter, note FROM incr_not_null ORDER BY id")) {
      rows.add(
          row.getLong(0)
              + "|"
              + row.getString(1)
              + "|"
              + row.getString(2)
              + "|"
              + row.getLong(3)
              + "|"
              + (row.isNull(4) ? "null" : row.getString(4)));
    }
    return rows;
  }

  private static Mutation uuidPkRow(UUID id, String val) {
    return Mutation.newInsertBuilder(UUID_PK_TABLE)
        .set("id")
        .to(Value.uuid(id))
        .set("val")
        .to(val)
        .build();
  }

  /** Returns the rows of {@code incr_uuid_pk} as "id->val". */
  private List<String> uuidPkRows() {
    String idAsString = usePostgreSql ? "CAST(id AS varchar)" : "CAST(id AS STRING)";
    List<String> rows = new ArrayList<>();
    for (Struct row : query("SELECT " + idAsString + ", val FROM incr_uuid_pk")) {
      rows.add(row.getString(0) + "->" + row.getString(1));
    }
    return rows;
  }

  /** Joins the class names and messages of {@code t} and all of its causes. */
  private static String messageChain(Throwable t) {
    StringBuilder chain = new StringBuilder();
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cur = t; cur != null && seen.add(cur); cur = cur.getCause()) {
      chain.append(cur.getClass().getName()).append(": ").append(cur.getMessage()).append('\n');
    }
    return chain.toString();
  }

  /** Reads a DDL file from the test classpath and splits it into statements. */
  private static List<String> readStatements(String resource) throws IOException {
    try (InputStream stream =
        IncrementalLoadingIntegrationTestBase.class.getResourceAsStream(resource)) {
      String content =
          CharStreams.toString(
              new InputStreamReader(
                  Objects.requireNonNull(stream, resource), StandardCharsets.UTF_8));
      String withoutComments =
          Arrays.stream(content.split("\\r?\\n"))
              .map(String::trim)
              .filter(line -> !line.startsWith("--"))
              .collect(Collectors.joining("\n"));
      return Arrays.stream(withoutComments.split(";"))
          .map(String::trim)
          .filter(statement -> !statement.isEmpty())
          .collect(Collectors.toList());
    }
  }
}
