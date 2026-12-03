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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.rpc.ServerStream;
import com.google.cloud.spanner.BatchClient;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.MutationGroup;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerExceptionFactory;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Value;
import com.google.cloud.spark.spanner.scan.SpannerTable;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.testing.TestingExecutors;
import com.google.rpc.Code;
import com.google.rpc.Status;
import com.google.spanner.v1.BatchWriteResponse;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.catalyst.util.GenericArrayData;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.PhysicalWriteInfo;
import org.apache.spark.sql.connector.write.streaming.StreamingWrite;
import org.apache.spark.sql.sources.AlwaysFalse;
import org.apache.spark.sql.sources.AlwaysTrue;
import org.apache.spark.sql.sources.EqualTo;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.sources.LessThan;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;

@RunWith(JUnit4.class)
public class SpannerIncrementalWriteTest {

  private Spanner mockSpanner;
  private DatabaseClient mockDatabaseClient;
  private BatchClient mockBatchClient;
  private BatchClientWithCloser batchClientWithCloser;
  private final ExecutorService executor = MoreExecutors.newDirectExecutorService();
  private final ScheduledExecutorService scheduledExecutor =
      TestingExecutors.sameThreadScheduledExecutor();

  @Before
  public void setUp() {
    mockSpanner = mock(Spanner.class);
    mockDatabaseClient = mock(DatabaseClient.class);
    mockBatchClient = mock(BatchClient.class);
    batchClientWithCloser =
        new BatchClientWithCloser(mockSpanner, mockBatchClient, mockDatabaseClient);
  }

  private static UTF8String utf8(String s) {
    return s == null ? null : UTF8String.fromString(s);
  }

  private static StructField generatedField(String name, DataType type) {
    return new StructField(
        name,
        type,
        true,
        new MetadataBuilder().putBoolean(SpannerUtils.GENERATED_COLUMN_TAG, true).build());
  }

  // A hash-sharded edge table:
  //   ShardId INT64 AS (MOD(FARM_FINGERPRINT(SrcId), 16)) STORED,
  //   Label STRING(MAX) AS (CONCAT(SrcId, '->', DstId)) STORED,
  //   PRIMARY KEY (ShardId, SrcId, DstId)
  private static final StructType SHARDED_EDGES_SCHEMA =
      new StructType(
          new StructField[] {
            generatedField("ShardId", DataTypes.LongType),
            DataTypes.createStructField("SrcId", DataTypes.StringType, false),
            DataTypes.createStructField("DstId", DataTypes.StringType, false),
            DataTypes.createStructField("Weight", DataTypes.DoubleType, true),
            generatedField("Label", DataTypes.StringType),
          });
  private static final List<String> SHARDED_EDGES_PK = Arrays.asList("ShardId", "SrcId", "DstId");
  private static final Set<String> SHARDED_EDGES_GENERATED = ImmutableSet.of("ShardId", "Label");

  private static StructType edgeColumns(String... names) {
    StructField[] fields = new StructField[names.length];
    for (int i = 0; i < names.length; i++) {
      fields[i] = SHARDED_EDGES_SCHEMA.apply(names[i]);
    }
    return new StructType(fields);
  }

  /** Runs the same write validation as {@code SpannerTable.newWriteBuilder} on the edge table. */
  private static void validateEdgeWrite(StructType dfSchema, Map<String, String> options) {
    CaseInsensitiveStringMap opts = new CaseInsensitiveStringMap(options);
    SpannerUtils.validateSchema(
        dfSchema,
        SHARDED_EDGES_SCHEMA,
        "Edges",
        Collections.emptySet(),
        SHARDED_EDGES_GENERATED,
        SpannerUtils.allowedGeneratedColumns(opts, SHARDED_EDGES_GENERATED, SHARDED_EDGES_PK));
    SpannerUtils.validateIncrementalWriteOptions(
        dfSchema, SHARDED_EDGES_SCHEMA, SHARDED_EDGES_PK, "Edges", opts, SHARDED_EDGES_GENERATED);
  }

  private ServerStream<BatchWriteResponse> mockBatchWriteOkStream(int groupCount) {
    BatchWriteResponse.Builder builder =
        BatchWriteResponse.newBuilder().setStatus(Status.newBuilder().setCode(Code.OK_VALUE));
    for (int i = 0; i < groupCount; i++) {
      builder.addIndexes(i);
    }
    @SuppressWarnings("unchecked")
    ServerStream<BatchWriteResponse> stream = mock(ServerStream.class);
    when(stream.iterator()).thenReturn(Collections.singletonList(builder.build()).iterator());
    return stream;
  }

  @Test
  public void testPrimaryKeyQueryOrdersByOrdinalPositionForGoogleSql() {
    Statement stmt = SpannerTableSchema.buildPrimaryKeyQuery("Follows", false);
    assertThat(stmt.getSql()).contains("ORDER BY ORDINAL_POSITION");
  }

  @Test
  public void testDeleteModeCompositeKeyPreservesOrdinalPositionWhenDfColumnsReversed()
      throws IOException {
    // Spanner table Follows has PRIMARY KEY(accountId, targetAccountId),
    // while input DataFrame has columns in reversed order: (targetAccountId, accountId).
    StructType reversedPkSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("targetAccountId", DataTypes.StringType, false),
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
            });
    Map<String, String> spannerTypes = new HashMap<>();
    spannerTypes.put("accountId", "STRING(19)");
    spannerTypes.put("targetAccountId", "STRING(19)");
    List<String> pkColsInOrdinalOrder = Arrays.asList("accountId", "targetAccountId");

    Map<String, String> props = new HashMap<>();
    props.put("table", "Follows");
    props.put("mutationType", "delete");

    try (SpannerDataWriter writer =
        new SpannerDataWriter(
            0,
            0L,
            props,
            reversedPkSchema,
            spannerTypes,
            pkColsInOrdinalOrder,
            batchClientWithCloser,
            executor,
            scheduledExecutor)) {
      when(mockDatabaseClient.write(any())).thenReturn(null);
      InternalRow row = new GenericInternalRow(new Object[] {utf8("dst_200"), utf8("src_100")});
      writer.write(row);
      writer.commit();
    }

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> captor = ArgumentCaptor.forClass(List.class);
    verify(mockDatabaseClient).write(captor.capture());

    List<Mutation> mutations = captor.getValue();
    assertThat(mutations).hasSize(1);
    Mutation del = mutations.get(0);
    assertThat(del.getOperation()).isEqualTo(Mutation.Op.DELETE);
    assertThat(del.getTable()).isEqualTo("Follows");
    Key deletedKey = Iterables.getOnlyElement(del.getKeySet().getKeys());
    assertThat(deletedKey).isEqualTo(Key.of("src_100", "dst_200"));
  }

  @Test
  public void testDeleteModeSupportsIdempotentBatchWrite() throws IOException {
    StructType pkSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("targetAccountId", DataTypes.StringType, false),
            });
    Map<String, String> spannerTypes = new HashMap<>();
    spannerTypes.put("accountId", "STRING(19)");
    spannerTypes.put("targetAccountId", "STRING(19)");
    List<String> pkCols = Arrays.asList("accountId", "targetAccountId");

    Map<String, String> props = new HashMap<>();
    props.put("table", "Follows");
    props.put("mutationType", "delete");
    props.put("assumeIdempotentRows", "true");

    when(mockDatabaseClient.batchWriteAtLeastOnce(any()))
        .thenAnswer(inv -> mockBatchWriteOkStream(Iterables.size(inv.getArgument(0))));

    try (SpannerDataWriter writer =
        new SpannerDataWriter(
            0,
            0L,
            props,
            pkSchema,
            spannerTypes,
            pkCols,
            batchClientWithCloser,
            executor,
            scheduledExecutor)) {
      writer.write(new GenericInternalRow(new Object[] {utf8("a1"), utf8("b1")}));
      writer.write(new GenericInternalRow(new Object[] {utf8("a2"), utf8("b2")}));
      writer.commit();
    }

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<MutationGroup>> captor = ArgumentCaptor.forClass(List.class);
    verify(mockDatabaseClient, times(1)).batchWriteAtLeastOnce(captor.capture());
    List<MutationGroup> groups = captor.getValue();
    assertThat(groups).hasSize(2);
    assertThat(groups.get(0).getMutations().get(0))
        .isEqualTo(Mutation.delete("Follows", Key.of("a1", "b1")));
    assertThat(groups.get(1).getMutations().get(0))
        .isEqualTo(Mutation.delete("Follows", Key.of("a2", "b2")));
  }

  @Test
  public void testCdcMixedOperationsAndVersionCoalescing() throws IOException {
    StructType cdcSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("targetAccountId", DataTypes.StringType, false),
              DataTypes.createStructField("eventTimestamp", DataTypes.LongType, true),
              DataTypes.createStructField("_change_type", DataTypes.StringType, false),
              DataTypes.createStructField("_commit_version", DataTypes.LongType, false),
            });
    Map<String, String> spannerTypes = new HashMap<>();
    spannerTypes.put("accountId", "STRING(19)");
    spannerTypes.put("targetAccountId", "STRING(19)");
    spannerTypes.put("eventTimestamp", "INT64");
    List<String> pkCols = Arrays.asList("accountId", "targetAccountId");

    Map<String, String> props = new HashMap<>();
    props.put("table", "Follows");
    props.put("operationColumn", "_change_type");
    props.put("versionColumn", "_commit_version");

    try (SpannerDataWriter writer =
        new SpannerDataWriter(
            0,
            0L,
            props,
            cdcSchema,
            spannerTypes,
            pkCols,
            batchClientWithCloser,
            executor,
            scheduledExecutor)) {
      when(mockDatabaseClient.write(any())).thenReturn(null);

      // Key (a1, b1): v1 insert -> v2 update_preimage (ignored) -> v2 update_postimage -> v3 delete
      writer.write(
          new GenericInternalRow(new Object[] {utf8("a1"), utf8("b1"), 100L, utf8("insert"), 1L}));
      writer.write(
          new GenericInternalRow(
              new Object[] {utf8("a1"), utf8("b1"), 100L, utf8("update_preimage"), 2L}));
      writer.write(
          new GenericInternalRow(
              new Object[] {utf8("a1"), utf8("b1"), 200L, utf8("update_postimage"), 2L}));
      // Note NULL in non-key column eventTimestamp on delete row!
      writer.write(
          new GenericInternalRow(new Object[] {utf8("a1"), utf8("b1"), null, utf8("delete"), 3L}));

      // Key (a2, b2): out-of-order versions across non-adjacent rows:
      // v5 update_postimage arrives first, then (a3, b3) v1 insert, then stale (a2, b2) v2 delete!
      writer.write(
          new GenericInternalRow(
              new Object[] {utf8("a2"), utf8("b2"), 500L, utf8("update_postimage"), 5L}));
      writer.write(
          new GenericInternalRow(new Object[] {utf8("a3"), utf8("b3"), 300L, utf8("insert"), 1L}));
      writer.write(
          new GenericInternalRow(new Object[] {utf8("a2"), utf8("b2"), null, utf8("delete"), 2L}));

      writer.commit();
    }

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> captor = ArgumentCaptor.forClass(List.class);
    verify(mockDatabaseClient).write(captor.capture());

    List<Mutation> mutations = captor.getValue();
    assertThat(mutations).hasSize(3);

    // 1. (a1, b1) collapsed to DELETE
    assertThat(mutations.get(0)).isEqualTo(Mutation.delete("Follows", Key.of("a1", "b1")));

    // 2. (a2, b2) kept v5 INSERT_OR_UPDATE (ts=500) and ignored stale v2 DELETE, without leaking
    // _change_type or _commit_version into Spanner columns!
    Mutation m2 = mutations.get(1);
    assertThat(m2.getOperation()).isEqualTo(Mutation.Op.INSERT_OR_UPDATE);
    assertThat(m2.asMap()).hasSize(3);
    assertThat(m2.asMap().get("accountId")).isEqualTo(Value.string("a2"));
    assertThat(m2.asMap().get("targetAccountId")).isEqualTo(Value.string("b2"));
    assertThat(m2.asMap().get("eventTimestamp")).isEqualTo(Value.int64(500L));

    // 3. (a3, b3) INSERT_OR_UPDATE (ts=300)
    Mutation m3 = mutations.get(2);
    assertThat(m3.getOperation()).isEqualTo(Mutation.Op.INSERT_OR_UPDATE);
    assertThat(m3.asMap().get("eventTimestamp")).isEqualTo(Value.int64(300L));
  }

  @Test
  public void testCommitTimestampColumnsInjected() throws IOException {
    StructType dfSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("displayName", DataTypes.StringType, false),
            });
    Map<String, String> spannerTypes = new HashMap<>();
    spannerTypes.put("accountId", "STRING(19)");
    spannerTypes.put("displayName", "STRING(32)");
    spannerTypes.put("updatedAt", "TIMESTAMP");

    Map<String, String> props = new HashMap<>();
    props.put("table", "Account");
    props.put("commitTimestampColumns", "updatedAt");

    try (SpannerDataWriter writer =
        new SpannerDataWriter(
            0,
            0L,
            props,
            dfSchema,
            spannerTypes,
            Collections.singletonList("accountId"),
            batchClientWithCloser,
            executor,
            scheduledExecutor)) {
      when(mockDatabaseClient.write(any())).thenReturn(null);
      writer.write(new GenericInternalRow(new Object[] {utf8("acc_1"), utf8("name_1")}));
      writer.commit();
    }

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> captor = ArgumentCaptor.forClass(List.class);
    verify(mockDatabaseClient).write(captor.capture());

    Mutation m = captor.getValue().get(0);
    assertThat(m.asMap().get("updatedAt").isCommitTimestamp()).isTrue();
    assertThat(m.asMap().get("updatedAt")).isEqualTo(Value.timestamp(Value.COMMIT_TIMESTAMP));
  }

  @Test
  public void testValidateIncrementalOptionsAllowsPkOnlyDeleteWithoutPartialFlag() {
    StructType spannerSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("targetAccountId", DataTypes.StringType, false),
              DataTypes.createStructField("eventTimestamp", DataTypes.LongType, false),
            });
    StructType pkOnlyDfSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("targetAccountId", DataTypes.StringType, false),
            });
    List<String> pkCols = Arrays.asList("accountId", "targetAccountId");

    Map<String, String> rawOpts = new HashMap<>();
    rawOpts.put("mutationType", "delete");
    CaseInsensitiveStringMap opts = new CaseInsensitiveStringMap(rawOpts);

    SpannerUtils.validateSchema(pkOnlyDfSchema, spannerSchema, "Follows");
    SpannerUtils.validateIncrementalWriteOptions(
        pkOnlyDfSchema, spannerSchema, pkCols, "Follows", opts);
  }

  @Test
  public void testValidateIncrementalOptionsRejectsMissingPkColumnOnDelete() {
    StructType spannerSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("targetAccountId", DataTypes.StringType, false),
              DataTypes.createStructField("eventTimestamp", DataTypes.LongType, false),
            });
    StructType incompletePkSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
            });
    List<String> pkCols = Arrays.asList("accountId", "targetAccountId");

    CaseInsensitiveStringMap opts =
        new CaseInsensitiveStringMap(Collections.singletonMap("mutationType", "delete"));

    SpannerConnectorException ex =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    incompletePkSchema, spannerSchema, pkCols, "Follows", opts));
    assertThat(ex.getMessage()).contains("Missing primary key column 'targetAccountId'");
  }

  @Test
  public void testBuildDeleteStatementForSupportsDelete() {
    Map<String, StructField> fields = new HashMap<>();
    fields.put("accountId", DataTypes.createStructField("accountId", DataTypes.StringType, false));
    fields.put(
        "eventTimestamp", DataTypes.createStructField("eventTimestamp", DataTypes.LongType, false));

    Filter[] filters =
        new Filter[] {
          new EqualTo("accountId", "0000999900000000001"), new LessThan("eventTimestamp", 5000L)
        };

    Statement gsqlStmt = SpannerTable.buildDeleteStatement("Follows", filters, false, fields);
    assertThat(gsqlStmt.getSql())
        .isEqualTo("DELETE FROM `Follows` WHERE `accountId` = @p1 AND `eventTimestamp` < @p2");
    assertThat(gsqlStmt.getParameters().get("p1")).isEqualTo(Value.string("0000999900000000001"));
    assertThat(gsqlStmt.getParameters().get("p2")).isEqualTo(Value.int64(5000L));

    Statement pgStmt = SpannerTable.buildDeleteStatement("Follows", filters, true, fields);
    assertThat(pgStmt.getSql())
        .isEqualTo("DELETE FROM \"Follows\" WHERE \"accountId\" = $1 AND \"eventTimestamp\" < $2");
    assertThat(pgStmt.getParameters().get("p1")).isEqualTo(Value.string("0000999900000000001"));
    assertThat(pgStmt.getParameters().get("p2")).isEqualTo(Value.int64(5000L));

    // Spark 3.3 and later pass AlwaysTrue for DELETE without WHERE, and AlwaysFalse for a condition
    // that is always false.
    assertThat(
            SpannerTable.buildDeleteStatement(
                    "Follows", new Filter[] {new AlwaysTrue()}, false, fields)
                .getSql())
        .isEqualTo("DELETE FROM `Follows` WHERE true");
    assertThat(
            SpannerTable.buildDeleteStatement(
                    "Follows",
                    new Filter[] {new AlwaysTrue(), new EqualTo("accountId", "a")},
                    false,
                    fields)
                .getSql())
        .isEqualTo("DELETE FROM `Follows` WHERE `accountId` = @p1");
    assertThat(
            SpannerTable.buildDeleteStatement(
                    "Follows",
                    new Filter[] {new AlwaysFalse(), new EqualTo("accountId", "a")},
                    false,
                    fields)
                .getSql())
        .isEqualTo("DELETE FROM `Follows` WHERE false");
    // Nested AlwaysTrue and AlwaysFalse inside And, Or, and Not compile to SQL boolean literals.
    Statement nestedStmt =
        SpannerTable.buildDeleteStatement(
            "Follows",
            new Filter[] {
              new org.apache.spark.sql.sources.And(
                  new EqualTo("accountId", "a"),
                  new org.apache.spark.sql.sources.Or(
                      new AlwaysTrue(), new org.apache.spark.sql.sources.Not(new AlwaysFalse())))
            },
            false,
            fields);
    assertThat(nestedStmt.getSql())
        .isEqualTo(
            "DELETE FROM `Follows` WHERE ((`accountId` = @p1) AND (((TRUE) OR ((NOT"
                + " (FALSE))))))");

    // Null filters, null elements, null/empty fields, and unknown columns are rejected.
    assertThrows(
        SpannerConnectorException.class,
        () -> SpannerTable.buildDeleteStatement("Follows", null, false, fields));
    assertThrows(
        SpannerConnectorException.class,
        () -> SpannerTable.buildDeleteStatement("Follows", new Filter[] {null}, false, fields));
    assertThrows(
        SpannerConnectorException.class,
        () ->
            SpannerTable.buildDeleteStatement(
                "Follows", new Filter[] {new AlwaysFalse(), null}, false, fields));
    assertThrows(
        SpannerConnectorException.class,
        () ->
            SpannerTable.buildDeleteStatement(
                "Follows", new Filter[] {new EqualTo("id\\` OR TRUE -- ", "x")}, false, null));
    assertThrows(
        SpannerConnectorException.class,
        () ->
            SpannerTable.buildDeleteStatement(
                "Follows", new Filter[] {new EqualTo("missing", "a")}, false, fields));
    assertThat(
            SpannerTable.buildDeleteStatement(
                    "RealTable`\\` WHERE true -- ", new Filter[] {new AlwaysFalse()}, false, fields)
                .getSql())
        .isEqualTo("DELETE FROM `RealTable\\`\\\\\\` WHERE true -- ` WHERE false");
  }

  @Test
  public void testDeleteFiltersMustNameTableColumns() {
    Map<String, StructField> fields = new HashMap<>();
    fields.put("user-id", DataTypes.createStructField("user-id", DataTypes.StringType, false));

    assertThat(SpannerTable.canTranslateDeleteFilters(null, fields, true)).isFalse();
    assertThat(SpannerTable.canTranslateDeleteFilters(new Filter[] {null}, fields, true)).isFalse();
    assertThat(
            SpannerTable.canTranslateDeleteFilters(
                new Filter[] {new EqualTo("user-id", "a")}, null, false))
        .isFalse();
    assertThat(
            SpannerTable.canTranslateDeleteFilters(
                new Filter[] {new EqualTo("user-id", "a")}, Collections.emptyMap(), false))
        .isFalse();
    assertThat(
            SpannerTable.canTranslateDeleteFilters(
                new Filter[] {new EqualTo("user-id", "a")}, fields, true))
        .isTrue();
    assertThat(
            SpannerTable.canTranslateDeleteFilters(
                new Filter[] {new AlwaysTrue(), new AlwaysFalse()}, fields, true))
        .isTrue();
    assertThat(
            SpannerTable.canTranslateDeleteFilters(
                new Filter[] {
                  new org.apache.spark.sql.sources.And(
                      new EqualTo("user-id", "a"),
                      new org.apache.spark.sql.sources.Not(new AlwaysFalse()))
                },
                fields,
                true))
        .isTrue();
    // Spark 3.4 and later quote names such as user-id in filters; the connector does not unquote
    // them, so it rejects the filter instead of quoting the name twice.
    assertThat(
            SpannerTable.canTranslateDeleteFilters(
                new Filter[] {new EqualTo("`user-id`", "a")}, fields, true))
        .isFalse();
    assertThat(
            SpannerTable.canTranslateDeleteFilters(
                new Filter[] {new EqualTo("missing", "a")}, fields, true))
        .isFalse();
  }

  @Test
  public void testOnlyTransactionLimitErrorsFallBackToPartitionedDml() {
    assertThat(
            SpannerTable.isTransactionLimitExceeded(
                SpannerExceptionFactory.newSpannerException(
                    ErrorCode.INVALID_ARGUMENT, "The transaction contains too many mutations.")))
        .isTrue();
    assertThat(
            SpannerTable.isTransactionLimitExceeded(
                SpannerExceptionFactory.newSpannerException(
                    ErrorCode.INVALID_ARGUMENT, "Transaction resource limits exceeded")))
        .isTrue();
    assertThat(
            SpannerTable.isTransactionLimitExceeded(
                SpannerExceptionFactory.newSpannerException(
                    ErrorCode.INVALID_ARGUMENT, "Column not found in table Follows: missing")))
        .isFalse();
    assertThat(
            SpannerTable.isTransactionLimitExceeded(
                SpannerExceptionFactory.newSpannerException(
                    ErrorCode.INVALID_ARGUMENT, "Invalid value in mutation 3 for column score")))
        .isFalse();
    assertThat(
            SpannerTable.isTransactionLimitExceeded(
                SpannerExceptionFactory.newSpannerException(
                    ErrorCode.FAILED_PRECONDITION, "Transaction resource limits exceeded")))
        .isFalse();
  }

  @Test
  public void testGeneratedColumnsExcludedOnWriteAndRejectedWhenExplicitlyProvided() {
    StructField genField =
        new StructField(
            "fullName",
            DataTypes.StringType,
            true,
            new MetadataBuilder().putBoolean(SpannerUtils.GENERATED_COLUMN_TAG, true).build());
    StructType spannerSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("firstName", DataTypes.StringType, false),
              DataTypes.createStructField("lastName", DataTypes.StringType, false),
              genField,
            });
    List<String> pkCols = Collections.singletonList("accountId");
    Set<String> generatedCols = Collections.singleton("fullName");
    CaseInsensitiveStringMap emptyOpts = new CaseInsensitiveStringMap(Collections.emptyMap());

    // 1. Providing all writable (non-generated) columns succeeds without enablePartialRowUpdates
    StructType writableDfSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("firstName", DataTypes.StringType, false),
              DataTypes.createStructField("lastName", DataTypes.StringType, false),
            });
    SpannerUtils.validateSchema(
        writableDfSchema, spannerSchema, "Accounts", Collections.emptySet(), generatedCols);
    SpannerUtils.validateIncrementalWriteOptions(
        writableDfSchema, spannerSchema, pkCols, "Accounts", emptyOpts, generatedCols);

    // 2. Explicitly attempting to write to generated column 'fullName' fails validation
    SpannerConnectorException genWriteEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateSchema(
                    spannerSchema,
                    spannerSchema,
                    "Accounts",
                    Collections.emptySet(),
                    generatedCols));
    assertThat(genWriteEx.getMessage()).contains("Cannot write to generated column 'fullName'");

    // 3. Omitting a writable column ('lastName') without enablePartialRowUpdates still fails
    StructType missingWritableSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("firstName", DataTypes.StringType, false),
            });
    SpannerConnectorException partialEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    missingWritableSchema,
                    spannerSchema,
                    pkCols,
                    "Accounts",
                    emptyOpts,
                    generatedCols));
    assertThat(partialEx.getMessage())
        .contains("Partial row updates require enablePartialRowUpdates=true.");
  }

  @Test
  public void testCrossBatchSamePrimaryKeySerializesInFlightBatch() throws Exception {
    StructType cdcSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("eventTimestamp", DataTypes.LongType, true),
              DataTypes.createStructField("_change_type", DataTypes.StringType, false),
            });
    Map<String, String> spannerTypes = new HashMap<>();
    spannerTypes.put("accountId", "STRING(19)");
    spannerTypes.put("eventTimestamp", "INT64");

    Map<String, String> props = new HashMap<>();
    props.put("table", "Account");
    props.put("operationColumn", "_change_type");
    props.put("mutationsPerTransaction", "1");

    ExecutorService asyncPool = Executors.newFixedThreadPool(2);

    // Holds the first k1 upsert until it is released, and records the order of the commits.
    class CommitRecorder {
      final CountDownLatch firstBatchStarted = new CountDownLatch(1);
      final CountDownLatch releaseFirstBatch = new CountDownLatch(1);
      final AtomicBoolean firstBatchFinished = new AtomicBoolean(false);
      final List<String> commitOrder = Collections.synchronizedList(new ArrayList<>());

      Void commit(List<Mutation> batch) throws InterruptedException {
        Mutation m = batch.get(0);
        if (m.getOperation() == Mutation.Op.INSERT_OR_UPDATE
            && "k1".equals(m.asMap().get("accountId").getString())) {
          firstBatchStarted.countDown();
          assertThat(releaseFirstBatch.await(5, TimeUnit.SECONDS)).isTrue();
          firstBatchFinished.set(true);
          commitOrder.add("k1:upsert");
        } else if (m.getOperation() == Mutation.Op.DELETE) {
          // Must only execute AFTER k1:upsert completed!
          assertThat(firstBatchFinished.get()).isTrue();
          commitOrder.add("k1:delete");
        } else {
          commitOrder.add("k2:upsert");
        }
        return null;
      }

      void releaseFirstBatchSoon() {
        try {
          Thread.sleep(50);
        } catch (InterruptedException ignored) {
          Thread.currentThread().interrupt();
        }
        releaseFirstBatch.countDown();
      }
    }
    CommitRecorder recorder = new CommitRecorder();
    when(mockDatabaseClient.write(any())).thenAnswer(inv -> recorder.commit(inv.getArgument(0)));

    try (SpannerDataWriter writer =
        new SpannerDataWriter(
            0,
            0L,
            props,
            cdcSchema,
            spannerTypes,
            Collections.singletonList("accountId"),
            batchClientWithCloser,
            asyncPool,
            scheduledExecutor)) {
      // Row 1: k1 upsert
      writer.write(new GenericInternalRow(new Object[] {utf8("k1"), 100L, utf8("insert")}));
      // Row 2: k2 upsert -> moves k1 into coalescedBuffer (size 1 == mutationsPerTransaction)
      writer.write(new GenericInternalRow(new Object[] {utf8("k2"), 200L, utf8("insert")}));
      // Row 3: k1 delete -> flushes Batch 1 (k1:upsert) when k2 enters coalescedBuffer!
      writer.write(new GenericInternalRow(new Object[] {utf8("k1"), null, utf8("delete")}));

      assertThat(recorder.firstBatchStarted.await(5, TimeUnit.SECONDS)).isTrue();

      // commit() flushes k1:delete, which MUST wait for in-flight Batch 1 (k1:upsert) before
      // dispatching k1:delete!
      Thread releaseThread = new Thread(recorder::releaseFirstBatchSoon);
      releaseThread.start();
      writer.commit();
      releaseThread.join();
    } finally {
      asyncPool.shutdownNow();
    }

    assertThat(recorder.commitOrder).containsAtLeast("k1:upsert", "k1:delete").inOrder();
  }

  @Test
  public void testJsonAndJsonbValueConversion() {
    StructType dfSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.StringType, false),
              DataTypes.createStructField("payloadJson", DataTypes.StringType, true),
              DataTypes.createStructField("payloadJsonb", DataTypes.StringType, true),
            });
    Map<String, String> spannerTypes = new HashMap<>();
    spannerTypes.put("id", "STRING(19)");
    spannerTypes.put("payloadJson", "JSON");
    spannerTypes.put("payloadJsonb", "jsonb");

    InternalRow row =
        new GenericInternalRow(new Object[] {utf8("1"), utf8("{\"a\":1}"), utf8("{\"b\":2}")});
    Mutation m =
        SpannerWriterUtils.internalRowToMutation(
            "Events", row, dfSchema, spannerTypes, Mutation.Op.INSERT_OR_UPDATE);

    assertThat(m.asMap().get("payloadJson")).isEqualTo(Value.json("{\"a\":1}"));
    assertThat(m.asMap().get("payloadJsonb")).isEqualTo(Value.pgJsonb("{\"b\":2}"));
  }

  @Test
  public void testShortAndByteArraysAreWriteCompatibleWithInt64Arrays() {
    boolean shortCompatible =
        SpannerUtils.isWriteTypeCompatible(
            DataTypes.createArrayType(DataTypes.ShortType),
            DataTypes.createArrayType(DataTypes.LongType));
    boolean byteCompatible =
        SpannerUtils.isWriteTypeCompatible(
            DataTypes.createArrayType(DataTypes.ByteType),
            DataTypes.createArrayType(DataTypes.LongType));

    assertThat(shortCompatible).isTrue();
    assertThat(byteCompatible).isTrue();
  }

  @Test
  public void testShortAndByteArraysWidenToInt64Arrays() {
    StructType dfSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.StringType, false),
              DataTypes.createStructField(
                  "shortValues", DataTypes.createArrayType(DataTypes.ShortType), true),
              DataTypes.createStructField(
                  "byteValues", DataTypes.createArrayType(DataTypes.ByteType), true),
            });
    Map<String, String> spannerTypes =
        ImmutableMap.of(
            "id", "STRING(19)",
            "shortValues", "ARRAY<INT64>",
            "byteValues", "ARRAY<INT64>");
    InternalRow row =
        new GenericInternalRow(
            new Object[] {
              utf8("1"),
              new GenericArrayData(new Object[] {(short) 7, null, (short) -3}),
              new GenericArrayData(new Object[] {(byte) 1, (byte) 127}),
            });

    Mutation m =
        SpannerWriterUtils.internalRowToMutation(
            "Events", row, dfSchema, spannerTypes, Mutation.Op.INSERT_OR_UPDATE);

    assertThat(m.asMap().get("shortValues"))
        .isEqualTo(Value.int64Array(Arrays.asList(7L, null, -3L)));
    assertThat(m.asMap().get("byteValues")).isEqualTo(Value.int64Array(ImmutableList.of(1L, 127L)));
  }

  @Test
  public void testWriteBuilderStreamingWriteProducesStreamingFactory() {
    StructType dfSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
            });
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema()).thenReturn(dfSchema);

    SpannerWriteBuilder builder =
        new SpannerWriteBuilder(
            info,
            new CaseInsensitiveStringMap(Collections.singletonMap("table", "Account")),
            Collections.singletonMap("accountId", "STRING(19)"),
            Collections.singletonList("accountId"));

    StreamingWrite streamingWrite = builder.buildForStreaming();
    assertThat(streamingWrite).isInstanceOf(SpannerStreamingWrite.class);
    assertThat(streamingWrite.createStreamingWriterFactory(mock(PhysicalWriteInfo.class)))
        .isInstanceOf(SpannerStreamingDataWriterFactory.class);
    streamingWrite.commit(0L, new org.apache.spark.sql.connector.write.WriterCommitMessage[0]);
  }

  @Test
  public void testStreamingRejectsCompleteModeAndUnclusteredVersions() {
    // Spark calls truncate() for complete mode, which would empty the table for each micro-batch.
    SpannerWriteBuilder complete = accountWriteBuilder(ImmutableMap.of());
    complete.truncate();
    SpannerConnectorException completeEx =
        assertThrows(SpannerConnectorException.class, complete::buildForStreaming);
    assertThat(completeEx).hasMessageThat().contains("only the append output mode");

    // Spark 3.1 does not cluster streaming writes, as it does not cluster batch writes.
    SpannerWriteBuilder versioned =
        accountWriteBuilder(ImmutableMap.of("versionColumn", "_commit_version"));
    SpannerConnectorException versionEx =
        assertThrows(SpannerConnectorException.class, versioned::buildForStreaming);
    assertThat(versionEx).hasMessageThat().contains("inputClusteredByPrimaryKey=true");
  }

  @Test
  public void testSelectTableSchemaKeepsGeneratedColumnsUnlessDataFrameOmitsThem() {
    // Reads pass the inferred table schema (or none), so generated columns stay readable.
    assertThat(SpannerTable.selectTableSchema(SHARDED_EDGES_SCHEMA, SHARDED_EDGES_GENERATED, null))
        .isSameInstanceAs(SHARDED_EDGES_SCHEMA);
    assertThat(
            SpannerTable.selectTableSchema(
                SHARDED_EDGES_SCHEMA, SHARDED_EDGES_GENERATED, SHARDED_EDGES_SCHEMA))
        .isSameInstanceAs(SHARDED_EDGES_SCHEMA);

    // A write DataFrame without generated columns resolves against the writable columns.
    StructType writable =
        SpannerTable.selectTableSchema(
            SHARDED_EDGES_SCHEMA, SHARDED_EDGES_GENERATED, edgeColumns("SrcId", "DstId", "Weight"));
    assertThat(writable.fieldNames())
        .asList()
        .containsExactly("SrcId", "DstId", "Weight")
        .inOrder();

    // Generated columns that the DataFrame includes (in any case) are kept for write validation
    // when the DataFrame covers all non-generated columns.
    StructType withShard =
        SpannerTable.selectTableSchema(
            SHARDED_EDGES_SCHEMA,
            SHARDED_EDGES_GENERATED,
            new StructType()
                .add("shardid", DataTypes.LongType)
                .add("SrcId", DataTypes.StringType)
                .add("DstId", DataTypes.StringType)
                .add("Weight", DataTypes.DoubleType));
    assertThat(withShard.fieldNames())
        .asList()
        .containsExactly("ShardId", "SrcId", "DstId", "Weight")
        .inOrder();

    // A subset schema omitting non-generated columns (for example, a custom read schema) keeps the
    // full table schema, preserving 1.6.0 read behavior.
    StructType subsetRead =
        new StructType().add("shardid", DataTypes.LongType).add("SrcId", DataTypes.StringType);
    assertThat(
            SpannerTable.selectTableSchema(
                SHARDED_EDGES_SCHEMA, SHARDED_EDGES_GENERATED, subsetRead))
        .isSameInstanceAs(SHARDED_EDGES_SCHEMA);
  }

  @Test
  public void testDeleteAcceptsGeneratedColumnsAndRequiresGeneratedPrimaryKey() {
    Map<String, String> delete = Collections.singletonMap("mutationType", "delete");
    // Key-only DataFrames and full rows read back from the table are both accepted.
    validateEdgeWrite(edgeColumns("ShardId", "SrcId", "DstId"), delete);
    validateEdgeWrite(SHARDED_EDGES_SCHEMA, delete);

    SpannerConnectorException missingShard =
        assertThrows(
            SpannerConnectorException.class,
            () -> validateEdgeWrite(edgeColumns("SrcId", "DstId"), delete));
    assertThat(missingShard).hasMessageThat().contains("Missing primary key column 'ShardId'");
  }

  @Test
  public void testDeleteKeyIncludesGeneratedPrimaryKeyColumn() throws IOException {
    Map<String, String> props = new HashMap<>();
    props.put("table", "Edges");
    props.put("mutationType", "delete");
    Map<String, String> spannerTypes =
        ImmutableMap.of(
            "ShardId", "INT64",
            "SrcId", "STRING(MAX)",
            "DstId", "STRING(MAX)",
            "Weight", "FLOAT64",
            "Label", "STRING(MAX)");

    try (SpannerDataWriter writer =
        new SpannerDataWriter(
            0,
            0L,
            props,
            SHARDED_EDGES_SCHEMA,
            spannerTypes,
            SHARDED_EDGES_PK,
            batchClientWithCloser,
            executor,
            scheduledExecutor)) {
      when(mockDatabaseClient.write(any())).thenReturn(null);
      writer.write(
          new GenericInternalRow(new Object[] {3L, utf8("a"), utf8("b"), 1.5, utf8("a->b")}));
      writer.commit();
    }

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> captor = ArgumentCaptor.forClass(List.class);
    verify(mockDatabaseClient).write(captor.capture());
    assertThat(captor.getValue()).containsExactly(Mutation.delete("Edges", Key.of(3L, "a", "b")));
  }

  @Test
  public void testUpdateAcceptsGeneratedPrimaryKeyColumns() {
    Map<String, String> update = Collections.singletonMap("mutationType", "update");
    validateEdgeWrite(edgeColumns("ShardId", "SrcId", "DstId", "Weight"), update);
    validateEdgeWrite(edgeColumns("SrcId", "DstId", "Weight"), update);

    SpannerConnectorException label =
        assertThrows(
            SpannerConnectorException.class,
            () -> validateEdgeWrite(edgeColumns("SrcId", "DstId", "Weight", "Label"), update));
    assertThat(label).hasMessageThat().contains("Cannot write to generated column 'Label'");
  }

  @Test
  public void testInsertOrUpdateLetsSpannerComputeGeneratedPrimaryKey() {
    validateEdgeWrite(edgeColumns("SrcId", "DstId", "Weight"), Collections.emptyMap());
    validateEdgeWrite(
        edgeColumns("SrcId", "DstId"), Collections.singletonMap("enablePartialRowUpdates", "true"));

    SpannerConnectorException shard =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                validateEdgeWrite(
                    edgeColumns("ShardId", "SrcId", "DstId", "Weight"), Collections.emptyMap()));
    assertThat(shard).hasMessageThat().contains("Cannot write to generated column 'ShardId'");
  }

  @Test
  public void testCoalescingNeedsWritableGeneratedPrimaryKeyColumns() {
    StructType cdcDf = edgeColumns("SrcId", "DstId", "Weight").add("_op", DataTypes.StringType);
    SpannerConnectorException cdc =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    cdcDf,
                    SHARDED_EDGES_SCHEMA,
                    SHARDED_EDGES_PK,
                    "Edges",
                    new CaseInsensitiveStringMap(
                        Collections.singletonMap("operationColumn", "_op")),
                    SHARDED_EDGES_GENERATED));
    assertThat(cdc).hasMessageThat().contains("operationColumn is not supported");

    Map<String, String> dedup = Collections.singletonMap("deduplicateByPrimaryKey", "true");
    SpannerConnectorException upsert =
        assertThrows(
            SpannerConnectorException.class,
            () -> validateEdgeWrite(edgeColumns("SrcId", "DstId", "Weight"), dedup));
    assertThat(upsert)
        .hasMessageThat()
        .contains("can be written only with mutationType=update or mutationType=delete");

    Map<String, String> dedupUpdate = new HashMap<>(dedup);
    dedupUpdate.put("mutationType", "update");
    validateEdgeWrite(edgeColumns("ShardId", "SrcId", "DstId", "Weight"), dedupUpdate);
    SpannerConnectorException missingShard =
        assertThrows(
            SpannerConnectorException.class,
            () -> validateEdgeWrite(edgeColumns("SrcId", "DstId", "Weight"), dedupUpdate));
    assertThat(missingShard).hasMessageThat().contains("Missing primary key column 'ShardId'");
  }

  @Test
  public void testValidationFailsClosedWithoutPrimaryKeyColumns() {
    StructType spannerSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("name", DataTypes.StringType, true),
            });
    StructType dfSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
            });
    List<Map<String, String>> writesNeedingKeys =
        Arrays.asList(
            Collections.singletonMap("mutationType", "delete"),
            ImmutableMap.of("mutationType", "update", "enablePartialRowUpdates", "true"));
    List<List<String>> unknownPrimaryKeys = Arrays.asList(null, Collections.<String>emptyList());
    for (Map<String, String> write : writesNeedingKeys) {
      for (List<String> primaryKeys : unknownPrimaryKeys) {
        SpannerConnectorException ex =
            assertThrows(
                SpannerConnectorException.class,
                () ->
                    SpannerUtils.validateIncrementalWriteOptions(
                        dfSchema,
                        spannerSchema,
                        primaryKeys,
                        "Account",
                        new CaseInsensitiveStringMap(write)));
        assertThat(ex).hasMessageThat().contains("Could not determine the primary key columns");
      }
    }

    // Partial-row inserts/upserts still fail closed when primaryKeyColumns is null, but allow an
    // empty primary key list for GoogleSQL singleton PRIMARY KEY () tables.
    CaseInsensitiveStringMap partialOpts =
        new CaseInsensitiveStringMap(Collections.singletonMap("enablePartialRowUpdates", "true"));
    SpannerConnectorException nullPkEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    dfSchema, spannerSchema, null, "Account", partialOpts));
    assertThat(nullPkEx).hasMessageThat().contains("Could not determine the primary key columns");
    SpannerUtils.validateIncrementalWriteOptions(
        dfSchema, spannerSchema, Collections.emptyList(), "SingletonTable", partialOpts);

    // The executor never guesses a key from the DataFrame columns either.
    assertThrows(
        IllegalArgumentException.class,
        () -> SpannerWriterUtils.resolvePrimaryKeyIndices(dfSchema, Collections.emptyList()));
    assertThrows(
        IllegalArgumentException.class,
        () -> SpannerWriterUtils.resolvePrimaryKeyIndices(dfSchema, null));
  }

  @Test
  public void testPartialRowInsertAllowsOmittingDefaultOrIdentityPrimaryKey() {
    StructType spannerSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.LongType, false),
              DataTypes.createStructField("val", DataTypes.StringType, true),
              DataTypes.createStructField("note", DataTypes.StringType, true),
            });
    StructType dfWithoutPk =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("val", DataTypes.StringType, true),
            });
    List<String> pkCols = Collections.singletonList("id");
    Set<String> defaultCols = ImmutableSet.of("ID");

    // INSERT and INSERT_OR_UPDATE with enablePartialRowUpdates=true allow omitting a DEFAULT or
    // IDENTITY primary key column.
    for (Map<String, String> opts :
        Arrays.asList(
            ImmutableMap.of("enablePartialRowUpdates", "true"),
            ImmutableMap.of("enablePartialRowUpdates", "true", "mutationType", "insert"),
            ImmutableMap.of("enablePartialRowUpdates", "true", "mutationType", "upsert"))) {
      SpannerUtils.validateIncrementalWriteOptions(
          dfWithoutPk,
          spannerSchema,
          pkCols,
          "AutoPk",
          new CaseInsensitiveStringMap(opts),
          Collections.emptySet(),
          defaultCols);
    }

    // UPDATE, DELETE, and REPLACE still require the primary key column.
    for (String mutationType : Arrays.asList("update", "delete", "replace")) {
      SpannerConnectorException ex =
          assertThrows(
              SpannerConnectorException.class,
              () ->
                  SpannerUtils.validateIncrementalWriteOptions(
                      dfWithoutPk,
                      spannerSchema,
                      pkCols,
                      "AutoPk",
                      new CaseInsensitiveStringMap(
                          ImmutableMap.of(
                              "enablePartialRowUpdates", "true", "mutationType", mutationType)),
                      Collections.emptySet(),
                      defaultCols));
      assertThat(ex).hasMessageThat().contains("Missing primary key column 'id'");
    }

    // Without enablePartialRowUpdates=true, omitting a default PK column is still rejected.
    SpannerConnectorException fullRowEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    dfWithoutPk,
                    spannerSchema,
                    pkCols,
                    "AutoPk",
                    new CaseInsensitiveStringMap(Collections.emptyMap()),
                    Collections.emptySet(),
                    defaultCols));
    assertThat(fullRowEx)
        .hasMessageThat()
        .contains("Partial row updates require enablePartialRowUpdates=true.");

    // Composite primary key: a non-default key column is still required when omitting a default
    // key.
    StructType compositeSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("tenantId", DataTypes.StringType, false),
              DataTypes.createStructField("id", DataTypes.LongType, false),
              DataTypes.createStructField("val", DataTypes.StringType, true),
            });
    List<String> compositePk = Arrays.asList("tenantId", "id");
    CaseInsensitiveStringMap partialInsert =
        new CaseInsensitiveStringMap(
            ImmutableMap.of("enablePartialRowUpdates", "true", "mutationType", "insert"));
    SpannerUtils.validateIncrementalWriteOptions(
        new StructType()
            .add("tenantId", DataTypes.StringType, false)
            .add("val", DataTypes.StringType, true),
        compositeSchema,
        compositePk,
        "CompositeAutoPk",
        partialInsert,
        Collections.emptySet(),
        defaultCols);
    SpannerConnectorException missingTenant =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    dfWithoutPk,
                    compositeSchema,
                    compositePk,
                    "CompositeAutoPk",
                    partialInsert,
                    Collections.emptySet(),
                    defaultCols));
    assertThat(missingTenant).hasMessageThat().contains("Missing primary key column 'tenantId'");
  }

  @Test
  public void testCdcAndCoalescingRequireDefaultAndNonEmptyPrimaryKeys() {
    StructType singletonSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("val", DataTypes.StringType, true),
              DataTypes.createStructField("updatedAt", DataTypes.TimestampType, true),
            });
    StructType valOnly =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("val", DataTypes.StringType, true),
            });
    // commitTimestampColumns (full-row and partial-row) works on GoogleSQL PRIMARY KEY () tables.
    SpannerUtils.validateIncrementalWriteOptions(
        valOnly,
        singletonSchema,
        Collections.emptyList(),
        "Singleton",
        new CaseInsensitiveStringMap(ImmutableMap.of("commitTimestampColumns", "updatedAt")));
    SpannerUtils.validateIncrementalWriteOptions(
        valOnly,
        singletonSchema,
        Collections.emptyList(),
        "Singleton",
        new CaseInsensitiveStringMap(
            ImmutableMap.of(
                "commitTimestampColumns", "updatedAt", "enablePartialRowUpdates", "true")));

    // Non-coalesced insert/upsert with commitTimestampColumns + enablePartialRowUpdates allows
    // omitting a DEFAULT or IDENTITY primary key column.
    StructType autoPkSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.LongType, false),
              DataTypes.createStructField("val", DataTypes.StringType, true),
              DataTypes.createStructField("updatedAt", DataTypes.TimestampType, true),
            });
    List<String> pkCols = Collections.singletonList("id");
    Set<String> defaultCols = ImmutableSet.of("id");
    SpannerUtils.validateIncrementalWriteOptions(
        valOnly,
        autoPkSchema,
        pkCols,
        "AutoPk",
        new CaseInsensitiveStringMap(
            ImmutableMap.of(
                "commitTimestampColumns", "updatedAt", "enablePartialRowUpdates", "true")),
        Collections.emptySet(),
        defaultCols);

    // operationColumn, versionColumn, and deduplicateByPrimaryKey still reject empty primary keys
    // and still require DEFAULT/IDENTITY primary key columns even with enablePartialRowUpdates.
    StructType cdcDf =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("val", DataTypes.StringType, true),
              DataTypes.createStructField("_op", DataTypes.StringType, false),
              DataTypes.createStructField("_ver", DataTypes.LongType, false),
            });
    List<Map<String, String>> coalescingWrites =
        Arrays.asList(
            ImmutableMap.of(
                "operationColumn", "_op",
                "enablePartialRowUpdates", "true",
                "mutationType", "insert"),
            ImmutableMap.of(
                "versionColumn", "_ver",
                "enablePartialRowUpdates", "true",
                "mutationType", "insert"),
            ImmutableMap.of(
                "deduplicateByPrimaryKey", "true",
                "enablePartialRowUpdates", "true",
                "mutationType", "insert"));
    for (Map<String, String> write : coalescingWrites) {
      CaseInsensitiveStringMap opts = new CaseInsensitiveStringMap(write);
      StructType df =
          write.containsKey("operationColumn") || write.containsKey("versionColumn")
              ? cdcDf
              : valOnly;
      SpannerConnectorException emptyPkEx =
          assertThrows(
              SpannerConnectorException.class,
              () ->
                  SpannerUtils.validateIncrementalWriteOptions(
                      df,
                      singletonSchema,
                      Collections.emptyList(),
                      "Singleton",
                      opts,
                      Collections.emptySet(),
                      Collections.emptySet()));
      assertThat(emptyPkEx)
          .hasMessageThat()
          .contains("Could not determine the primary key columns");

      SpannerConnectorException missingDefaultPkEx =
          assertThrows(
              SpannerConnectorException.class,
              () ->
                  SpannerUtils.validateIncrementalWriteOptions(
                      df,
                      autoPkSchema,
                      pkCols,
                      "AutoPk",
                      opts,
                      Collections.emptySet(),
                      defaultCols));
      assertThat(missingDefaultPkEx).hasMessageThat().contains("Missing primary key column 'id'");
    }

    // commitTimestampColumns with mutationType=update still requires non-empty and present keys.
    CaseInsensitiveStringMap updateWithTs =
        new CaseInsensitiveStringMap(
            ImmutableMap.of(
                "commitTimestampColumns", "updatedAt",
                "mutationType", "update",
                "enablePartialRowUpdates", "true"));
    SpannerConnectorException updateSingletonEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    valOnly,
                    singletonSchema,
                    Collections.emptyList(),
                    "Singleton",
                    updateWithTs,
                    Collections.emptySet(),
                    Collections.emptySet()));
    assertThat(updateSingletonEx)
        .hasMessageThat()
        .contains("Could not determine the primary key columns");
    SpannerConnectorException updateDefaultPkEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    valOnly,
                    autoPkSchema,
                    pkCols,
                    "AutoPk",
                    updateWithTs,
                    Collections.emptySet(),
                    defaultCols));
    assertThat(updateDefaultPkEx).hasMessageThat().contains("Missing primary key column 'id'");
  }

  @Test
  public void testRejectsColumnsThatDifferOnlyByCase() {
    StructType spannerSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.StringType, false),
              DataTypes.createStructField("firstName", DataTypes.StringType, true),
              DataTypes.createStructField("lastName", DataTypes.StringType, true),
            });
    StructType dfSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.StringType, false),
              DataTypes.createStructField("firstName", DataTypes.StringType, true),
              DataTypes.createStructField("FIRSTNAME", DataTypes.StringType, true),
            });

    SpannerConnectorException schemaEx =
        assertThrows(
            SpannerConnectorException.class,
            () -> SpannerUtils.validateSchema(dfSchema, spannerSchema, "Accounts"));
    assertThat(schemaEx).hasMessageThat().contains("Duplicate column 'FIRSTNAME'");

    SpannerConnectorException optionsEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    dfSchema,
                    spannerSchema,
                    Collections.singletonList("id"),
                    "Accounts",
                    new CaseInsensitiveStringMap(Collections.emptyMap())));
    assertThat(optionsEx).hasMessageThat().contains("Duplicate column 'FIRSTNAME'");
  }

  @Test
  public void testOverwriteRejectsDeleteMutationType() {
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema())
        .thenReturn(
            new StructType(
                new StructField[] {
                  DataTypes.createStructField("accountId", DataTypes.StringType, false),
                }));
    when(info.options()).thenReturn(new CaseInsensitiveStringMap(Collections.emptyMap()));
    Map<String, String> props = new HashMap<>();
    props.put("table", "Account");
    props.put("mutationType", "delete");

    SpannerWriteBuilder builder =
        new SpannerWriteBuilder(
            info,
            new CaseInsensitiveStringMap(props),
            Collections.singletonMap("accountId", "STRING(19)"),
            Collections.singletonList("accountId"));

    SpannerConnectorException ex = assertThrows(SpannerConnectorException.class, builder::truncate);
    assertThat(ex.getErrorCode()).isEqualTo(SpannerErrorCode.INVALID_ARGUMENT);
    assertThat(ex)
        .hasMessageThat()
        .contains("SaveMode.Overwrite is not supported with mutationType=delete");
  }

  @Test
  public void testOverwriteRejectsWritesThatNeedExistingRows() {
    ImmutableMap<Map<String, String>, String> expectedErrors =
        ImmutableMap.of(
            ImmutableMap.of("mutationType", "update"),
            "SaveMode.Overwrite is not supported with mutationType=update",
            ImmutableMap.of("mutationType", "delet"),
            "Invalid value for mutationType: delet");
    for (Map.Entry<Map<String, String>, String> expected : expectedErrors.entrySet()) {
      SpannerWriteBuilder builder = accountWriteBuilder(expected.getKey());

      // The builder throws before it connects to Spanner to empty or recreate the table.
      SpannerConnectorException ex =
          assertThrows(SpannerConnectorException.class, builder::truncate);
      assertThat(ex.getErrorCode()).isEqualTo(SpannerErrorCode.INVALID_ARGUMENT);
      assertThat(ex).hasMessageThat().contains(expected.getValue());
    }
  }

  @Test
  public void testOverwriteAllowsPartialRowWrites() {
    for (String overwriteMode : Arrays.asList("truncate", "recreate")) {
      SpannerWriteBuilder builder =
          accountWriteBuilder(
              ImmutableMap.of("enablePartialRowUpdates", "true", "overwriteMode", overwriteMode));

      assertThat(builder.truncate()).isSameInstanceAs(builder);

      assertThat(builder.requestedOverwrite()).isNotNull();
    }
  }

  @Test
  public void testOverwriteRunsWhenTheBatchWriteStarts() {
    // The options have no projectId, so emptying the table in truncate() would fail.
    SpannerWriteBuilder builder = accountWriteBuilder(ImmutableMap.of());
    assertThat(builder.requestedOverwrite()).isNull();

    assertThat(builder.truncate()).isSameInstanceAs(builder);

    assertThat(builder.requestedOverwrite()).isNotNull();
  }

  @Test
  public void testRecreateKeepsTheTablePrimaryKeyAndColumnTypes() {
    StructType dfSchema =
        new StructType()
            .add("b", DataTypes.StringType, false)
            .add("doc", DataTypes.StringType, true)
            .add("a", DataTypes.IntegerType, false);
    Map<String, String> spannerTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    spannerTypes.put("A", "INT64");
    spannerTypes.put("B", "STRING(64)");
    spannerTypes.put("DOC", "JSON");

    List<String> primaryKey =
        SpannerWriteBuilder.recreatedPrimaryKey(dfSchema, Arrays.asList("a", "b"));

    // The columns keep their DataFrame order and their Spanner types, and the primary key keeps
    // the table's key order.
    assertThat(primaryKey).containsExactly("a", "b").inOrder();
    assertThat(
            SpannerInformationSchema.create(Dialect.GOOGLE_STANDARD_SQL)
                .createTableDdl(
                    Identifier.of(new String[0], "T"), dfSchema, primaryKey, spannerTypes))
        .isEqualTo(
            "CREATE TABLE `T` (`b` STRING(64) NOT NULL, `doc` JSON, `a` INT64 NOT NULL,"
                + " PRIMARY KEY (`a`, `b`))");
    assertThat(
            SpannerInformationSchema.create(Dialect.POSTGRESQL)
                .createTableDdl(
                    Identifier.of(new String[0], "T"),
                    dfSchema,
                    primaryKey,
                    ImmutableMap.of("doc", "jsonb")))
        .isEqualTo(
            "CREATE TABLE \"T\" (\"b\" varchar NOT NULL, \"doc\" jsonb, \"a\" bigint NOT NULL,"
                + " PRIMARY KEY (\"a\", \"b\"))");

    SpannerConnectorException ex =
        assertThrows(
            SpannerConnectorException.class,
            () -> SpannerWriteBuilder.recreatedPrimaryKey(dfSchema, Arrays.asList("a", "c")));
    assertThat(ex).hasMessageThat().contains("needs the primary key column 'c'");
  }

  @Test
  public void testRecreateTakesThePrimaryKeyFromColumnMetadata() {
    Metadata keyTag = new MetadataBuilder().putBoolean(SpannerUtils.PRIMARY_KEY_TAG, true).build();
    StructType newKey =
        new StructType()
            .add("name", DataTypes.StringType, false, keyTag)
            .add("a", DataTypes.LongType, false)
            .add("b", DataTypes.StringType, false, keyTag);
    StructType tableKey =
        new StructType()
            .add("b", DataTypes.StringType, false, keyTag)
            .add("A", DataTypes.LongType, false, keyTag);

    // Tagged columns define a new key in DataFrame order. Tags on the table's key columns, as in
    // rows read from Spanner, keep the table's key order.
    assertThat(SpannerWriteBuilder.recreatedPrimaryKey(newKey, Arrays.asList("a", "b")))
        .containsExactly("name", "b")
        .inOrder();
    assertThat(SpannerWriteBuilder.recreatedPrimaryKey(tableKey, Arrays.asList("a", "b")))
        .containsExactly("A", "b")
        .inOrder();
  }

  @Test
  public void testRecreateNeedsThePrimaryKeyBeforeTheWriteStarts() {
    SpannerWriteBuilder builder =
        writeBuilder(
            new StructType().add("name", DataTypes.StringType, true),
            ImmutableMap.of("overwriteMode", "recreate"));

    SpannerConnectorException ex = assertThrows(SpannerConnectorException.class, builder::truncate);

    assertThat(ex).hasMessageThat().contains("needs the primary key column 'accountId'");
    assertThat(builder.requestedOverwrite()).isNull();
  }

  @Test
  public void testRecreatedTableKeyComesFromTheDataFrameAndIsTheWriteKey() {
    Metadata keyTag = new MetadataBuilder().putBoolean(SpannerUtils.PRIMARY_KEY_TAG, true).build();
    // Spark gave the write schema the table's column metadata, including its primary key tag.
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema())
        .thenReturn(
            new StructType()
                .add("accountId", DataTypes.StringType, false, keyTag)
                .add("region", DataTypes.StringType, false));
    when(info.options()).thenReturn(new CaseInsensitiveStringMap(Collections.emptyMap()));
    SpannerWriteBuilder builder =
        new SpannerWriteBuilder(
            info,
            new CaseInsensitiveStringMap(ImmutableMap.of("overwriteMode", "recreate")),
            ImmutableMap.of("accountId", "STRING(19)", "region", "STRING(8)"),
            Collections.singletonList("accountId"),
            new StructType()
                .add("accountId", DataTypes.StringType, false)
                .add("region", DataTypes.StringType, false, keyTag));
    assertThat(builder.writeKeyColumns()).containsExactly("accountId");

    builder.truncate();

    assertThat(builder.writeKeyColumns()).containsExactly("region");
  }

  @Test
  public void testRecreateOverwriteModeUsesCustomWriteSchemaAndValidatesDataFrameTypes() {
    assertThat(
            SpannerUtils.usesCustomWriteSchema(
                new CaseInsensitiveStringMap(ImmutableMap.of("overwriteMode", "recreate"))))
        .isTrue();
    assertThat(
            SpannerUtils.usesCustomWriteSchema(
                new CaseInsensitiveStringMap(ImmutableMap.of("overwriteMode", "RECREATE"))))
        .isTrue();
    assertThat(
            SpannerUtils.usesCustomWriteSchema(
                new CaseInsensitiveStringMap(ImmutableMap.of("overwriteMode", "truncate"))))
        .isFalse();

    StructType valid =
        new StructType()
            .add("id", DataTypes.LongType, false)
            .add("tags", DataTypes.createArrayType(DataTypes.StringType), true);
    CaseInsensitiveStringMap recreateOpts =
        new CaseInsensitiveStringMap(ImmutableMap.of("overwriteMode", "recreate"));
    SpannerUtils.validateRecreateSchema(
        valid, "T", recreateOpts, Collections.emptySet(), Dialect.GOOGLE_STANDARD_SQL);
    SpannerUtils.validateRecreateSchema(
        valid, "T", recreateOpts, Collections.emptySet(), Dialect.POSTGRESQL);

    StructType duplicateCase =
        new StructType().add("id", DataTypes.LongType, false).add("ID", DataTypes.LongType, false);
    SpannerConnectorException dupEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateRecreateSchema(
                    duplicateCase,
                    "T",
                    recreateOpts,
                    Collections.emptySet(),
                    Dialect.GOOGLE_STANDARD_SQL));
    assertThat(dupEx).hasMessageThat().contains("Duplicate column 'ID'");

    CaseInsensitiveStringMap invalidMutation =
        new CaseInsensitiveStringMap(
            ImmutableMap.of("overwriteMode", "recreate", "mutationType", "delet"));
    SpannerConnectorException mutEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateRecreateSchema(
                    valid,
                    "T",
                    invalidMutation,
                    Collections.emptySet(),
                    Dialect.GOOGLE_STANDARD_SQL));
    assertThat(mutEx).hasMessageThat().contains("Invalid value for mutationType: delet");

    StructType nestedArray =
        new StructType()
            .add("id", DataTypes.LongType, false)
            .add(
                "matrix",
                DataTypes.createArrayType(DataTypes.createArrayType(DataTypes.LongType)),
                true);
    SpannerConnectorException nestedEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateRecreateSchema(
                    nestedArray,
                    "T",
                    recreateOpts,
                    Collections.emptySet(),
                    Dialect.GOOGLE_STANDARD_SQL));
    assertThat(nestedEx.getErrorCode()).isEqualTo(SpannerErrorCode.UNSUPPORTED_DATATYPE);

    StructType structCol =
        new StructType()
            .add("id", DataTypes.LongType, false)
            .add("nested", new StructType().add("x", DataTypes.LongType, true), true);
    SpannerConnectorException structEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateRecreateSchema(
                    structCol, "T", recreateOpts, Collections.emptySet(), Dialect.POSTGRESQL));
    assertThat(structEx.getErrorCode()).isEqualTo(SpannerErrorCode.UNSUPPORTED_DATATYPE);
  }

  @Test
  public void testRecreateCarriesForwardSpannerTypesOnlyWhenSparkTypeMatches() {
    StructType oldTableSchema =
        new StructType()
            .add("ID", DataTypes.LongType, false)
            .add("DOC", DataTypes.StringType, true)
            .add("UID", DataTypes.StringType, true)
            .add("DROPPED", DataTypes.StringType, true);
    Map<String, String> oldSpannerTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    oldSpannerTypes.put("ID", "INT64");
    oldSpannerTypes.put("DOC", "JSON");
    oldSpannerTypes.put("UID", "UUID");
    oldSpannerTypes.put("DROPPED", "STRING(32)");

    // id widens IntegerType -> INT64, doc stays JSON, uid changes from UUID (StringType) to
    // LongType, dropped is omitted, and extra is added.
    StructType evolvedDfSchema =
        new StructType()
            .add("id", DataTypes.IntegerType, false)
            .add("doc", DataTypes.StringType, true)
            .add("uid", DataTypes.LongType, true)
            .add("extra", DataTypes.BooleanType, false);

    Map<String, String> kept =
        SpannerWriteBuilder.recreatedSpannerTypes(evolvedDfSchema, oldTableSchema, oldSpannerTypes);
    assertThat(kept).containsExactly("ID", "INT64", "DOC", "JSON");
    assertThat(SpannerWriteBuilder.recreatedSpannerTypes(evolvedDfSchema, null, oldSpannerTypes))
        .containsExactly("ID", "INT64", "DOC", "JSON");

    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema()).thenReturn(evolvedDfSchema);
    when(info.options()).thenReturn(new CaseInsensitiveStringMap(Collections.emptyMap()));
    SpannerWriteBuilder builder =
        new SpannerWriteBuilder(
                info,
                new CaseInsensitiveStringMap(
                    ImmutableMap.of("table", "T", "overwriteMode", "recreate")),
                oldSpannerTypes,
                Collections.singletonList("ID"),
                evolvedDfSchema)
            .withExistingTableContext(oldTableSchema, null);
    builder.truncate();

    assertThat(builder.spannerTypes).containsExactly("ID", "INT64", "DOC", "JSON");
    assertThat(builder.writeKeyColumns()).containsExactly("ID");
    StructType ddlSchema =
        new StructType()
            .add("ID", DataTypes.IntegerType, false)
            .add("DOC", DataTypes.StringType, true)
            .add("uid", DataTypes.LongType, true)
            .add("extra", DataTypes.BooleanType, false);
    assertThat(
            SpannerInformationSchema.create(Dialect.GOOGLE_STANDARD_SQL)
                .createTableDdl(
                    Identifier.of(new String[0], "T"),
                    ddlSchema,
                    builder.writeKeyColumns(),
                    builder.spannerTypes))
        .isEqualTo(
            "CREATE TABLE `T` (`ID` INT64 NOT NULL, `DOC` JSON, `uid` INT64,"
                + " `extra` BOOL NOT NULL, PRIMARY KEY (`ID`))");
  }

  @Test
  public void testAppendWithRecreateOptionStillValidatesAgainstExistingTable() {
    StructType existingSchema =
        new StructType()
            .add("accountId", DataTypes.StringType, false)
            .add("name", DataTypes.StringType, false);
    StructType appendDfWithUnknownCol =
        new StructType()
            .add("accountId", DataTypes.StringType, false)
            .add("unknownCol", DataTypes.StringType, true);
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema()).thenReturn(appendDfWithUnknownCol);
    when(info.queryId()).thenReturn("append-q1");
    when(info.options()).thenReturn(new CaseInsensitiveStringMap(Collections.emptyMap()));

    Runnable validateExisting =
        () -> SpannerUtils.validateSchema(appendDfWithUnknownCol, existingSchema, "Account");
    SpannerWriteBuilder appendBuilder =
        new SpannerWriteBuilder(
                info,
                new CaseInsensitiveStringMap(
                    ImmutableMap.of("table", "Account", "overwriteMode", "recreate")),
                ImmutableMap.of("accountId", "STRING(19)", "name", "STRING(64)"),
                Collections.singletonList("accountId"),
                appendDfWithUnknownCol)
            .withExistingTableContext(existingSchema, validateExisting);

    // Without truncate() (SaveMode.Append), buildForBatch() enforces existing-table validation.
    SpannerConnectorException ex =
        assertThrows(SpannerConnectorException.class, appendBuilder::buildForBatch);
    assertThat(ex).hasMessageThat().contains("DataFrame column 'unknownCol' not found");

    // With truncate() (SaveMode.Overwrite), existing-table validation is skipped.
    SpannerWriteBuilder overwriteBuilder =
        new SpannerWriteBuilder(
                info,
                new CaseInsensitiveStringMap(
                    ImmutableMap.of("table", "Account", "overwriteMode", "recreate")),
                ImmutableMap.of("accountId", "STRING(19)", "name", "STRING(64)"),
                Collections.singletonList("accountId"),
                appendDfWithUnknownCol)
            .withExistingTableContext(existingSchema, validateExisting);
    assertThat(overwriteBuilder.truncate()).isSameInstanceAs(overwriteBuilder);
    assertThat(overwriteBuilder.requestedOverwrite()).isNotNull();
  }

  @Test
  public void testCreateTableWidensNarrowTypes() {
    StructType schema =
        new StructType()
            .add("i", DataTypes.IntegerType, false)
            .add("s", DataTypes.ShortType, true)
            .add("b", DataTypes.ByteType, true)
            .add("f", DataTypes.FloatType, true)
            .add("fs", DataTypes.createArrayType(DataTypes.FloatType), true);
    List<String> key = Collections.singletonList("i");
    Identifier ident = Identifier.of(new String[0], "T");

    assertThat(
            SpannerInformationSchema.create(Dialect.GOOGLE_STANDARD_SQL)
                .createTableDdl(ident, schema, key, Collections.emptyMap()))
        .isEqualTo(
            "CREATE TABLE `T` (`i` INT64 NOT NULL, `s` INT64, `b` INT64, `f` FLOAT64,"
                + " `fs` ARRAY<FLOAT64>, PRIMARY KEY (`i`))");
    assertThat(
            SpannerInformationSchema.create(Dialect.POSTGRESQL)
                .createTableDdl(ident, schema, key, Collections.emptyMap()))
        .isEqualTo(
            "CREATE TABLE \"T\" (\"i\" bigint NOT NULL, \"s\" bigint, \"b\" bigint,"
                + " \"f\" float8, \"fs\" float8[], PRIMARY KEY (\"i\"))");
  }

  @Test
  public void testOverwriteModeComesFromMergedOptions() {
    // The write info has no options, so the merged options are the only place with overwriteMode.
    SpannerWriteBuilder builder = accountWriteBuilder(ImmutableMap.of("overwriteMode", "bogus"));

    SpannerConnectorException ex = assertThrows(SpannerConnectorException.class, builder::truncate);
    assertThat(ex).hasMessageThat().contains("Unsupported overwriteMode 'bogus'");
  }

  @Test
  public void testOverwriteRejectsCdcWrites() {
    SpannerWriteBuilder builder =
        accountWriteBuilder(ImmutableMap.of("operationColumn", "_change_type"));

    SpannerConnectorException ex = assertThrows(SpannerConnectorException.class, builder::truncate);
    assertThat(ex)
        .hasMessageThat()
        .contains("SaveMode.Overwrite is not supported with operationColumn");

    // The recreated table would not allow commit timestamps.
    SpannerWriteBuilder recreate =
        accountWriteBuilder(
            ImmutableMap.of("commitTimestampColumns", "updatedAt", "overwriteMode", "recreate"));
    SpannerConnectorException recreateEx =
        assertThrows(SpannerConnectorException.class, recreate::truncate);
    assertThat(recreateEx).hasMessageThat().contains("not supported with commitTimestampColumns");
  }

  @Test
  public void testDebeziumSnapshotReadsUseInsertMode() {
    for (String read : Arrays.asList("r", "read", "snapshot")) {
      assertThat(
              SpannerWriterUtils.resolveCdcOperation(
                  read, Mutation.Op.INSERT_OR_UPDATE, Mutation.Op.UPDATE))
          .isEqualTo(Mutation.Op.INSERT_OR_UPDATE);
    }
    assertThat(
            SpannerWriterUtils.resolveCdcOperation(
                "replace", Mutation.Op.INSERT_OR_UPDATE, Mutation.Op.UPDATE))
        .isEqualTo(Mutation.Op.REPLACE);
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SpannerWriterUtils.resolveCdcOperation(
                    "merge", Mutation.Op.INSERT_OR_UPDATE, Mutation.Op.UPDATE));
    assertThat(ex).hasMessageThat().contains("strict_update");
  }

  @Test
  public void testCommitTimestampColumnRules() {
    StructType spannerSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("loggedAt", DataTypes.TimestampType, false),
              DataTypes.createStructField(
                  "loggedDay",
                  DataTypes.TimestampType,
                  true,
                  new MetadataBuilder()
                      .putBoolean(SpannerUtils.GENERATED_COLUMN_TAG, true)
                      .build()),
            });
    StructType dfSchema = new StructType().add("accountId", DataTypes.StringType, false);
    List<String> primaryKeys = Arrays.asList("accountId", "loggedAt");

    // A commit timestamp primary key column may be left to the connector on inserts.
    SpannerUtils.validateIncrementalWriteOptions(
        dfSchema,
        spannerSchema,
        primaryKeys,
        "AccessLog",
        new CaseInsensitiveStringMap(
            ImmutableMap.of("commitTimestampColumns", "loggedAt", "mutationType", "insert")));

    // A delete needs the stored key, which a commit timestamp cannot match.
    SpannerConnectorException deleteEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    spannerSchema,
                    spannerSchema,
                    primaryKeys,
                    "AccessLog",
                    new CaseInsensitiveStringMap(
                        ImmutableMap.of(
                            "commitTimestampColumns", "loggedAt", "mutationType", "delete"))));
    assertThat(deleteEx).hasMessageThat().contains("cannot be a commitTimestampColumns entry");

    // An update needs the stored key, too.
    SpannerConnectorException updateEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    spannerSchema,
                    spannerSchema,
                    primaryKeys,
                    "AccessLog",
                    new CaseInsensitiveStringMap(
                        ImmutableMap.of(
                            "commitTimestampColumns", "loggedAt", "mutationType", "update"))));
    assertThat(updateEx).hasMessageThat().contains("except for inserts and upserts");

    // Spanner computes generated columns.
    SpannerConnectorException generatedEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    dfSchema,
                    spannerSchema,
                    primaryKeys,
                    "AccessLog",
                    new CaseInsensitiveStringMap(
                        ImmutableMap.of("commitTimestampColumns", "loggedAt,loggedDay"))));
    assertThat(generatedEx).hasMessageThat().contains("is a generated column");
  }

  @Test
  public void testPostgreSqlCommitTimestampColumnsAreTimestamps() {
    assertThat(SpannerTable.ofSpannerStrTypePg("spanner.commit_timestamp", true))
        .isEqualTo(DataTypes.TimestampType);
  }

  @Test
  public void testBlankCdcOptionsAreUnset() {
    CaseInsensitiveStringMap blank =
        new CaseInsensitiveStringMap(
            ImmutableMap.of(
                "operationColumn", " ", "versionColumn", "", "commitTimestampColumns", ""));
    assertThat(SpannerUtils.usesCustomWriteSchema(blank)).isFalse();

    StructType schema = new StructType().add("accountId", DataTypes.StringType, false);
    SpannerUtils.validateIncrementalWriteOptions(
        schema, schema, Collections.singletonList("accountId"), "Account", blank);
  }

  @Test
  public void testFoldMutationsKeepsTheEffectOfBothWrites() {
    Mutation insert =
        Mutation.newInsertBuilder("Account").set("id").to("k1").set("name").to("a").build();
    Mutation update =
        Mutation.newUpdateBuilder("Account").set("id").to("k1").set("note").to("n").build();
    Mutation delete = Mutation.delete("Account", Key.of("k1"));

    Mutation insertThenUpdate = SpannerWriterUtils.foldMutations(insert, update);
    assertThat(insertThenUpdate.getOperation()).isEqualTo(Mutation.Op.INSERT);
    assertThat(insertThenUpdate.asMap())
        .containsExactly(
            "id", Value.string("k1"), "name", Value.string("a"), "note", Value.string("n"));

    Mutation deleteThenInsert = SpannerWriterUtils.foldMutations(delete, insert);
    assertThat(deleteThenInsert.getOperation()).isEqualTo(Mutation.Op.REPLACE);
    assertThat(deleteThenInsert.asMap()).isEqualTo(insert.asMap());

    assertThat(SpannerWriterUtils.foldMutations(insert, delete)).isSameInstanceAs(delete);

    // Spanner rejects an update of a deleted row, with or without folding.
    SpannerConnectorException ex =
        assertThrows(
            SpannerConnectorException.class,
            () -> SpannerWriterUtils.foldMutations(delete, update));
    assertThat(ex)
        .hasMessageThat()
        .contains("Cannot update a row of table 'Account' after deleting");

    // Column names that differ only by case name the same column.
    Mutation upperCaseUpdate =
        Mutation.newUpdateBuilder("Account").set("ID").to("k1").set("NAME").to("b").build();
    assertThat(SpannerWriterUtils.foldMutations(insert, upperCaseUpdate).asMap())
        .containsExactly("id", Value.string("k1"), "name", Value.string("b"))
        .inOrder();
  }

  @Test
  public void testCoalescingFoldsAnInsertAndALaterUpdate() throws IOException {
    StructType cdcSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("name", DataTypes.StringType, true),
              DataTypes.createStructField("_change_type", DataTypes.StringType, false),
            });
    Map<String, String> spannerTypes = new HashMap<>();
    spannerTypes.put("accountId", "STRING(19)");
    spannerTypes.put("name", "STRING(MAX)");
    Map<String, String> props = new HashMap<>();
    props.put("table", "Account");
    props.put("operationColumn", "_change_type");

    try (SpannerDataWriter writer =
        new SpannerDataWriter(
            0,
            0L,
            props,
            cdcSchema,
            spannerTypes,
            Collections.singletonList("accountId"),
            batchClientWithCloser,
            executor,
            scheduledExecutor)) {
      when(mockDatabaseClient.write(any())).thenReturn(null);
      writer.write(
          new GenericInternalRow(new Object[] {utf8("k1"), utf8("first"), utf8("strict_insert")}));
      writer.write(
          new GenericInternalRow(new Object[] {utf8("k1"), utf8("second"), utf8("strict_update")}));
      writer.commit();
    }

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> captor = ArgumentCaptor.forClass(List.class);
    verify(mockDatabaseClient).write(captor.capture());
    // An UPDATE alone would fail on the new row, so the folded mutation inserts it.
    Mutation folded = Iterables.getOnlyElement(captor.getValue());
    assertThat(folded.getOperation()).isEqualTo(Mutation.Op.INSERT);
    assertThat(folded.asMap().get("name")).isEqualTo(Value.string("second"));
  }

  @Test
  public void testClusteredInputCollapsesEachKeyBeforeBatching() throws IOException {
    StructType versionedSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("name", DataTypes.StringType, true),
              DataTypes.createStructField("_ver", DataTypes.LongType, false),
            });
    Map<String, String> spannerTypes = new HashMap<>();
    spannerTypes.put("accountId", "STRING(19)");
    spannerTypes.put("name", "STRING(MAX)");
    Map<String, String> props = new HashMap<>();
    props.put("table", "Account");
    props.put("versionColumn", "_ver");
    props.put("inputClusteredByPrimaryKey", "true");
    props.put("mutationsPerTransaction", "2");

    try (SpannerDataWriter writer =
        new SpannerDataWriter(
            0,
            0L,
            props,
            versionedSchema,
            spannerTypes,
            Collections.singletonList("accountId"),
            batchClientWithCloser,
            executor,
            scheduledExecutor)) {
      when(mockDatabaseClient.write(any())).thenReturn(null);
      writer.write(new GenericInternalRow(new Object[] {utf8("k1"), utf8("old"), 1L}));
      writer.write(new GenericInternalRow(new Object[] {utf8("k1"), utf8("new"), 2L}));
      writer.write(new GenericInternalRow(new Object[] {utf8("k2"), utf8("b"), 1L}));
      writer.write(new GenericInternalRow(new Object[] {utf8("k3"), utf8("c"), 1L}));
      writer.commit();
    }

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> captor = ArgumentCaptor.forClass(List.class);
    verify(mockDatabaseClient, times(2)).write(captor.capture());
    List<List<String>> batches = new ArrayList<>();
    for (List<Mutation> batch : captor.getAllValues()) {
      List<String> names = new ArrayList<>();
      for (Mutation mutation : batch) {
        names.add(mutation.asMap().get("name").getString());
      }
      batches.add(names);
    }
    // The rows for k1 arrive together and collapse to the newest version before batching.
    assertThat(batches).containsExactly(ImmutableList.of("new", "b"), ImmutableList.of("c"));
  }

  @Test
  public void testFailedBatchStopsLaterWritesToTheSameKey() throws IOException {
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("name", DataTypes.StringType, true),
            });
    Map<String, String> props = new HashMap<>();
    props.put("table", "Account");
    props.put("deduplicateByPrimaryKey", "true");
    props.put("mutationsPerTransaction", "1");

    SpannerDataWriter writer =
        new SpannerDataWriter(
            0,
            0L,
            props,
            schema,
            ImmutableMap.of("accountId", "STRING(19)", "name", "STRING(MAX)"),
            Collections.singletonList("accountId"),
            batchClientWithCloser,
            executor,
            scheduledExecutor);
    when(mockDatabaseClient.write(any())).thenThrow(new RuntimeException("write failed"));
    writer.write(new GenericInternalRow(new Object[] {utf8("k1"), utf8("a")}));
    writer.write(new GenericInternalRow(new Object[] {utf8("k2"), utf8("b")}));
    // The batch for k1 is sent here and fails.
    writer.write(new GenericInternalRow(new Object[] {utf8("k1"), utf8("c")}));
    writer.write(new GenericInternalRow(new Object[] {utf8("k3"), utf8("d")}));

    // Sending the next batch that writes k1 waits for the failed batch and stops.
    assertThrows(
        Exception.class,
        () -> {
          writer.write(new GenericInternalRow(new Object[] {utf8("k4"), utf8("e")}));
          writer.commit();
        });
    verify(mockDatabaseClient, times(2)).write(any());
  }

  @Test
  public void testVersionColumnNeedsClusteredInputWithoutSparkClustering() {
    SpannerWriteBuilder unclustered =
        accountWriteBuilder(ImmutableMap.of("versionColumn", "_commit_version"));
    SpannerConnectorException ex =
        assertThrows(SpannerConnectorException.class, unclustered::buildForBatch);
    assertThat(ex).hasMessageThat().contains("inputClusteredByPrimaryKey=true");

    accountWriteBuilder(
            ImmutableMap.of(
                "versionColumn", "_commit_version", "inputClusteredByPrimaryKey", "true"))
        .buildForBatch();

    // The version column is not a table column, so overwriteMode=recreate cannot use it.
    SpannerWriteBuilder recreate =
        accountWriteBuilder(
            ImmutableMap.of("versionColumn", "_commit_version", "overwriteMode", "recreate"));
    SpannerConnectorException recreateEx =
        assertThrows(SpannerConnectorException.class, recreate::truncate);
    assertThat(recreateEx).hasMessageThat().contains("not supported with versionColumn");
  }

  @Test
  public void testMutationTypeIsValidatedOnTheDriver() {
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("name", DataTypes.StringType, true),
            });

    SpannerConnectorException ex =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    schema,
                    schema,
                    Collections.singletonList("accountId"),
                    "Account",
                    new CaseInsensitiveStringMap(ImmutableMap.of("mutationType", "delet"))));
    assertThat(ex.getErrorCode()).isEqualTo(SpannerErrorCode.INVALID_ARGUMENT);
    assertThat(ex).hasMessageThat().contains("Invalid value for mutationType: delet");
  }

  @Test
  public void testPartialRowReplaceNeedsEveryWritableColumn() {
    StructType spannerSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("name", DataTypes.StringType, true),
              DataTypes.createStructField("email", DataTypes.StringType, true),
            });
    StructType dfSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("name", DataTypes.StringType, true),
            });

    SpannerConnectorException ex =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    dfSchema,
                    spannerSchema,
                    Collections.singletonList("accountId"),
                    "Account",
                    new CaseInsensitiveStringMap(
                        ImmutableMap.of(
                            "mutationType", "replace", "enablePartialRowUpdates", "true"))));
    assertThat(ex.getErrorCode()).isEqualTo(SpannerErrorCode.INVALID_ARGUMENT);
    assertThat(ex).hasMessageThat().contains("mutationType=replace needs every writable column");

    // UPDATE leaves the omitted columns unchanged, so it can write some of the columns.
    SpannerUtils.validateIncrementalWriteOptions(
        dfSchema,
        spannerSchema,
        Collections.singletonList("accountId"),
        "Account",
        new CaseInsensitiveStringMap(
            ImmutableMap.of("mutationType", "update", "enablePartialRowUpdates", "true")));
    // REPLACE with every column is fine, even with enablePartialRowUpdates set.
    SpannerUtils.validateIncrementalWriteOptions(
        spannerSchema,
        spannerSchema,
        Collections.singletonList("accountId"),
        "Account",
        new CaseInsensitiveStringMap(
            ImmutableMap.of("mutationType", "replace", "enablePartialRowUpdates", "true")));
  }

  @Test
  public void testOperationColumnOverridesMutationType() {
    StructType spannerSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("name", DataTypes.StringType, true),
              generatedField("label", DataTypes.StringType),
            });
    StructType partialCdcSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("op", DataTypes.StringType, false),
            });
    List<String> primaryKey = Collections.singletonList("accountId");
    CaseInsensitiveStringMap deleteType =
        new CaseInsensitiveStringMap(
            ImmutableMap.of("operationColumn", "op", "mutationType", "delete"));

    // operationColumn chooses each row's mutation, so mutationType=delete neither admits generated
    // columns nor lets a write omit columns.
    assertThat(SpannerUtils.isDeleteMutationType(deleteType)).isFalse();
    assertThat(
            SpannerUtils.allowedGeneratedColumns(deleteType, ImmutableSet.of("label"), primaryKey))
        .isEmpty();
    SpannerConnectorException partialEx =
        assertThrows(
            SpannerConnectorException.class,
            () ->
                SpannerUtils.validateIncrementalWriteOptions(
                    partialCdcSchema, spannerSchema, primaryKey, "Account", deleteType));
    assertThat(partialEx)
        .hasMessageThat()
        .contains("Partial row updates require enablePartialRowUpdates=true.");

    // With partial rows, cdcInsertMode and cdcUpdateMode cannot make CDC rows REPLACE.
    for (String mode : Arrays.asList("cdcInsertMode", "cdcUpdateMode")) {
      CaseInsensitiveStringMap replaceMode =
          new CaseInsensitiveStringMap(
              ImmutableMap.of(
                  "operationColumn", "op", "enablePartialRowUpdates", "true", mode, "replace"));
      SpannerConnectorException replaceEx =
          assertThrows(
              SpannerConnectorException.class,
              () ->
                  SpannerUtils.validateIncrementalWriteOptions(
                      partialCdcSchema, spannerSchema, primaryKey, "Account", replaceMode));
      assertThat(replaceEx)
          .hasMessageThat()
          .contains(mode + "=replace needs every writable column");
    }
  }

  @Test
  public void testCdcModesAreValidatedOnTheDriver() {
    StructType spannerSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("name", DataTypes.StringType, true),
            });
    StructType dfSchema = spannerSchema.add("_change_type", DataTypes.StringType, false);

    ImmutableMap<String, String> expectedErrors =
        ImmutableMap.of(
            "upsrt", "Invalid value for cdcInsertMode: upsrt",
            "delete", "Invalid value 'delete' for cdcInsertMode");
    for (Map.Entry<String, String> expected : expectedErrors.entrySet()) {
      SpannerConnectorException ex =
          assertThrows(
              SpannerConnectorException.class,
              () ->
                  SpannerUtils.validateIncrementalWriteOptions(
                      dfSchema,
                      spannerSchema,
                      Collections.singletonList("accountId"),
                      "Account",
                      new CaseInsensitiveStringMap(
                          ImmutableMap.of(
                              "operationColumn",
                              "_change_type",
                              "cdcInsertMode",
                              expected.getKey()))));
      assertThat(ex.getErrorCode()).isEqualTo(SpannerErrorCode.INVALID_ARGUMENT);
      assertThat(ex).hasMessageThat().contains(expected.getValue());
    }
  }

  @Test
  public void testReadStringReturnsNullForNullValues() {
    InternalRow row = new GenericInternalRow(new Object[] {null, UTF8String.fromString("a")});

    assertThat(SpannerWriterUtils.readString(row, 0)).isNull();
    assertThat(SpannerWriterUtils.readString(row, 1)).isEqualTo("a");
  }

  /** Returns a write builder for a one-column Account table. It does not connect to Spanner. */
  private static SpannerWriteBuilder accountWriteBuilder(Map<String, String> options) {
    return writeBuilder(
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
            }),
        options);
  }

  /**
   * Returns a write builder for a DataFrame with {@code schema} and the Account table, whose
   * primary key is accountId. It does not connect to Spanner.
   */
  private static SpannerWriteBuilder writeBuilder(StructType schema, Map<String, String> options) {
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema()).thenReturn(schema);
    when(info.options()).thenReturn(new CaseInsensitiveStringMap(Collections.emptyMap()));
    Map<String, String> props = new HashMap<>(options);
    props.put("table", "Account");
    return new SpannerWriteBuilder(
        info,
        new CaseInsensitiveStringMap(props),
        Collections.singletonMap("accountId", "STRING(19)"),
        Collections.singletonList("accountId"));
  }

  @Test
  public void testMergeOptionsLetsWriteOptionsOverrideIgnoringCase() {
    CaseInsensitiveStringMap tableOptions =
        new CaseInsensitiveStringMap(
            ImmutableMap.of("mutationType", "insert_or_update", "projectId", "p"));
    CaseInsensitiveStringMap writeOptions =
        new CaseInsensitiveStringMap(ImmutableMap.of("MUTATIONTYPE", "delete"));

    CaseInsensitiveStringMap merged =
        SpannerTable.mergeOptions(tableOptions, writeOptions, "Follows");

    assertThat(merged.get("mutationType")).isEqualTo("delete");
    assertThat(merged.get("projectId")).isEqualTo("p");
    assertThat(merged.get("table")).isEqualTo("Follows");
    assertThat(merged.asCaseSensitiveMap()).hasSize(3);
    assertThat(
            SpannerTable.mergeOptions(
                tableOptions, new CaseInsensitiveStringMap(Collections.emptyMap()), "Follows"))
        .isSameInstanceAs(tableOptions);
  }

  @Test
  public void testResolveCanonicalColumnNameUsesSpannerCasing() {
    Map<String, String> spannerTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    spannerTypes.put("AccountId", "STRING(19)");

    assertThat(SpannerWriterUtils.resolveCanonicalColumnName(null, "accountid"))
        .isEqualTo("accountid");
    assertThat(SpannerWriterUtils.resolveCanonicalColumnName(spannerTypes, "accountid"))
        .isEqualTo("AccountId");
    assertThat(SpannerWriterUtils.resolveCanonicalColumnName(spannerTypes, "AccountId"))
        .isEqualTo("AccountId");
    assertThat(SpannerWriterUtils.resolveCanonicalColumnName(spannerTypes, "other"))
        .isEqualTo("other");
  }

  @Test
  public void testToSerializableCauseReturnsNullAndSerializableCausesUnchanged() {
    assertThat(SpannerDataWriter.toSerializableCause(null)).isNull();

    IllegalArgumentException serializable =
        new IllegalArgumentException("outer", new IllegalStateException("inner"));
    assertThat(SpannerDataWriter.toSerializableCause(serializable)).isSameInstanceAs(serializable);
  }

  @Test
  public void testToSerializableCausePreservesNestedCauseAndSuppressedChains() throws Exception {
    IllegalStateException root = new IllegalStateException("root cause");
    NonSerializableException middle = new NonSerializableException("middle failure", root);
    NonSerializableException suppressed =
        new NonSerializableException("suppressed failure", /* cause= */ null);
    NonSerializableException outer = new NonSerializableException("outer failure", middle);
    outer.addSuppressed(suppressed);

    Throwable sanitized = SpannerDataWriter.toSerializableCause(outer);
    Throwable roundTripped = roundTripSerialize(sanitized);

    assertThat(roundTripped).isInstanceOf(IOException.class);
    assertThat(roundTripped.getMessage()).contains("NonSerializableException: outer failure");
    assertThat(roundTripped.getStackTrace()).isEqualTo(outer.getStackTrace());

    Throwable middleCause = roundTripped.getCause();
    assertThat(middleCause).isInstanceOf(IOException.class);
    assertThat(middleCause.getMessage()).contains("NonSerializableException: middle failure");
    assertThat(middleCause.getStackTrace()).isEqualTo(middle.getStackTrace());

    Throwable rootCause = middleCause.getCause();
    assertThat(rootCause).isInstanceOf(IllegalStateException.class);
    assertThat(rootCause.getMessage()).isEqualTo("root cause");

    assertThat(roundTripped.getSuppressed()).hasLength(1);
    assertThat(roundTripped.getSuppressed()[0]).isInstanceOf(IOException.class);
    assertThat(roundTripped.getSuppressed()[0].getMessage())
        .contains("NonSerializableException: suppressed failure");
    assertThat(roundTripped.getSuppressed()[0].getStackTrace())
        .isEqualTo(suppressed.getStackTrace());
  }

  @Test
  public void testToSerializableCauseHandlesCyclicCauseChain() throws Exception {
    CyclicNonSerializableException first = new CyclicNonSerializableException("first");
    CyclicNonSerializableException second = new CyclicNonSerializableException("second");
    first.setCyclicCause(second);
    second.setCyclicCause(first);

    Throwable sanitized = SpannerDataWriter.toSerializableCause(first);
    Throwable roundTripped = roundTripSerialize(sanitized);

    assertThat(roundTripped).isInstanceOf(IOException.class);
    assertThat(roundTripped.getMessage()).contains("CyclicNonSerializableException: first");
    assertThat(roundTripped.getCause()).isInstanceOf(IOException.class);
    assertThat(roundTripped.getCause().getMessage())
        .contains("CyclicNonSerializableException: second");
    assertThat(roundTripped.getCause().getCause()).isNull();
  }

  private static Throwable roundTripSerialize(Throwable throwable) throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(bytes)) {
      oos.writeObject(throwable);
    }
    try (ObjectInputStream ois =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      return (Throwable) ois.readObject();
    }
  }

  private static final class NonSerializableException extends Exception {
    @SuppressWarnings("unused")
    private final Object nonSerializableField = new Object();

    NonSerializableException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  private static final class CyclicNonSerializableException extends Exception {
    @SuppressWarnings("unused")
    private final Object nonSerializableField = new Object();

    private Throwable cyclicCause;

    CyclicNonSerializableException(String message) {
      super(message);
    }

    void setCyclicCause(Throwable cyclicCause) {
      this.cyclicCause = cyclicCause;
    }

    @Override
    public synchronized Throwable getCause() {
      return cyclicCause;
    }
  }
}
