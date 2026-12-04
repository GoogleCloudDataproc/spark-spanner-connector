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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.apache.spark.sql.connector.distributions.ClusteredDistribution;
import org.apache.spark.sql.connector.distributions.UnspecifiedDistribution;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.SortDirection;
import org.apache.spark.sql.connector.expressions.SortOrder;
import org.apache.spark.sql.connector.write.BatchWrite;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class Spark32SpannerWriteTest {

  @Test
  public void testStandardWriteUsesUnspecifiedDistribution() {
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
              DataTypes.createStructField("targetAccountId", DataTypes.StringType, false),
              DataTypes.createStructField("eventTimestamp", DataTypes.LongType, false),
            });
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema()).thenReturn(schema);
    when(info.queryId()).thenReturn("q1");

    Map<String, String> props = new HashMap<>();
    props.put("table", "Follows");

    Spark32SpannerWrite write =
        new Spark32SpannerWrite(
            info,
            new CaseInsensitiveStringMap(props),
            Collections.emptyMap(),
            Arrays.asList("accountId", "targetAccountId"));

    assertThat(write.requiredDistribution()).isInstanceOf(UnspecifiedDistribution.class);
    assertThat(write.requiredOrdering()).isEmpty();
  }

  @Test
  public void testCdcWriteRequestsClusteredDistributionAndVersionOrdering() {
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountid", DataTypes.StringType, false),
              DataTypes.createStructField("targetaccountid", DataTypes.StringType, false),
              DataTypes.createStructField("eventtimestamp", DataTypes.LongType, true),
              DataTypes.createStructField("_change_type", DataTypes.StringType, false),
              DataTypes.createStructField("_commit_version", DataTypes.LongType, false),
            });
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema()).thenReturn(schema);
    when(info.queryId()).thenReturn("q2");

    Map<String, String> props = new HashMap<>();
    props.put("table", "Follows");
    props.put("operationColumn", "_change_type");
    props.put("versionColumn", "_commit_version");

    Spark32SpannerWrite write =
        new Spark32SpannerWrite(
            info,
            new CaseInsensitiveStringMap(props),
            Collections.emptyMap(),
            Arrays.asList("accountId", "targetAccountId"));

    assertThat(write.requiredDistribution()).isInstanceOf(ClusteredDistribution.class);
    ClusteredDistribution dist = (ClusteredDistribution) write.requiredDistribution();
    assertThat(dist.clustering()).hasLength(2);

    SortOrder[] ordering = write.requiredOrdering();
    assertThat(ordering).hasLength(3);
    assertThat(ordering[0].direction()).isEqualTo(SortDirection.ASCENDING);
    assertThat(ordering[1].direction()).isEqualTo(SortDirection.ASCENDING);
    assertThat(ordering[2].direction()).isEqualTo(SortDirection.ASCENDING);
  }

  @Test
  public void testColumnNamesWithAnyCharactersAreQuoted() {
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("user-id", DataTypes.StringType, false),
              DataTypes.createStructField("commit.version", DataTypes.LongType, false),
            });

    Spark32SpannerWrite write =
        newWrite(
            schema,
            ImmutableMap.of("table", "Users", "versionColumn", "commit.version"),
            "user-id");

    ClusteredDistribution dist = (ClusteredDistribution) write.requiredDistribution();
    assertThat(fieldNames(dist.clustering()[0])).containsExactly("user-id");
    SortOrder[] ordering = write.requiredOrdering();
    assertThat(ordering).hasLength(2);
    assertThat(fieldNames(ordering[0].expression())).containsExactly("user-id");
    assertThat(fieldNames(ordering[1].expression())).containsExactly("commit.version");
  }

  @Test
  public void testBlankOptionsDoNotRequestClustering() {
    Spark32SpannerWrite write =
        newWrite(
            accountSchema(),
            ImmutableMap.of("table", "Account", "operationColumn", "", "versionColumn", "  "),
            "accountId");

    assertThat(write.requiredDistribution()).isInstanceOf(UnspecifiedDistribution.class);
    assertThat(write.requiredOrdering()).isEmpty();
  }

  @Test
  public void testClusterByPrimaryKeyFalseSkipsClustering() {
    Spark32SpannerWrite write =
        newWrite(
            accountSchema(),
            ImmutableMap.of(
                "table",
                "Account",
                "operationColumn",
                "_change_type",
                Spark32SpannerWrite.CLUSTER_BY_PRIMARY_KEY_OPTION,
                "false"),
            "accountId");

    assertThat(write.requiredDistribution()).isInstanceOf(UnspecifiedDistribution.class);
    assertThat(write.requiredOrdering()).isEmpty();
    assertThat(write.writerProperties().containsKey(SpannerUtils.INPUT_CLUSTERED_BY_PK_OPTION))
        .isFalse();
  }

  @Test
  public void testDeduplicationOrdersByPrimaryKeyOnly() {
    Spark32SpannerWrite write =
        newWrite(
            accountSchema(),
            ImmutableMap.of("table", "Account", "deduplicateByPrimaryKey", "true"),
            "accountId");

    ClusteredDistribution dist = (ClusteredDistribution) write.requiredDistribution();
    assertThat(fieldNames(dist.clustering()[0])).containsExactly("accountId");
    SortOrder[] ordering = write.requiredOrdering();
    assertThat(ordering).hasLength(1);
    assertThat(fieldNames(ordering[0].expression())).containsExactly("accountId");
  }

  @Test
  public void testWritersAreToldWhenSparkClustersTheInput() {
    Spark32SpannerWrite clustered =
        newWrite(
            accountSchema(),
            ImmutableMap.of(
                "table", "Account", "operationColumn", "_change_type", "versionColumn", "_ver"),
            "accountId");
    assertThat(clustered.writerProperties().get(SpannerUtils.INPUT_CLUSTERED_BY_PK_OPTION))
        .isEqualTo("true");

    Spark32SpannerWrite standard =
        newWrite(accountSchema(), ImmutableMap.of("table", "Account"), "accountId");
    assertThat(standard.writerProperties().containsKey(SpannerUtils.INPUT_CLUSTERED_BY_PK_OPTION))
        .isFalse();
  }

  @Test
  public void testVersionColumnWithoutSparkClusteringNeedsClusteredInput() {
    Spark32SpannerWrite unclustered =
        newWrite(
            accountSchema(),
            ImmutableMap.of(
                "table",
                "Account",
                "versionColumn",
                "_ver",
                Spark32SpannerWrite.CLUSTER_BY_PRIMARY_KEY_OPTION,
                "false"),
            "accountId");
    SpannerConnectorException ex =
        assertThrows(SpannerConnectorException.class, unclustered::toBatch);
    assertThat(ex).hasMessageThat().contains("inputClusteredByPrimaryKey=true");

    Spark32SpannerWrite optedIn =
        newWrite(
            accountSchema(),
            ImmutableMap.of(
                "table",
                "Account",
                "versionColumn",
                "_ver",
                Spark32SpannerWrite.CLUSTER_BY_PRIMARY_KEY_OPTION,
                "false",
                "inputClusteredByPrimaryKey",
                "true"),
            "accountId");
    BatchWrite batchWrite = optedIn.toBatch();
    assertThat(batchWrite).isInstanceOf(SpannerBatchWrite.class);
  }

  @Test
  public void testUuidPrimaryKeysAreNotTreatedAsClustered() {
    // Spark clusters UUID strings case-sensitively, so the writers keep tracking keys.
    Spark32SpannerWrite deduplicated =
        newWrite(
            accountSchema(),
            ImmutableMap.of("table", "Account", "deduplicateByPrimaryKey", "true"),
            ImmutableMap.of("accountId", "UUID"),
            "accountId");
    assertThat(deduplicated.requiredDistribution()).isInstanceOf(ClusteredDistribution.class);
    assertThat(
            deduplicated.writerProperties().containsKey(SpannerUtils.INPUT_CLUSTERED_BY_PK_OPTION))
        .isFalse();

    // versionColumn needs UUID values in one case, which the caller confirms.
    Spark32SpannerWrite versioned =
        newWrite(
            accountSchema(),
            ImmutableMap.of("table", "Account", "versionColumn", "_ver"),
            ImmutableMap.of("accountid", "uuid"),
            "accountId");
    SpannerConnectorException ex =
        assertThrows(SpannerConnectorException.class, versioned::toBatch);
    assertThat(ex).hasMessageThat().contains("lower(<column>)");
    Spark32SpannerWrite confirmed =
        newWrite(
            accountSchema(),
            ImmutableMap.of(
                "table", "Account", "versionColumn", "_ver", "inputClusteredByPrimaryKey", "true"),
            ImmutableMap.of("accountId", "UUID"),
            "accountId");
    assertThat(confirmed.writerProperties().get(SpannerUtils.INPUT_CLUSTERED_BY_PK_OPTION))
        .isEqualTo("true");
  }

  @Test
  public void testRecreatedTableKeyClustersTheWrite() {
    Metadata keyTag = new MetadataBuilder().putBoolean(SpannerUtils.PRIMARY_KEY_TAG, true).build();
    StructType dataFrameSchema =
        new StructType()
            .add("accountId", DataTypes.StringType, false)
            .add("region", DataTypes.StringType, false, keyTag);
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema()).thenReturn(dataFrameSchema);
    when(info.queryId()).thenReturn("q");
    when(info.options()).thenReturn(new CaseInsensitiveStringMap(Collections.emptyMap()));
    Spark32SpannerWriteBuilder builder =
        new Spark32SpannerWriteBuilder(
            info,
            new CaseInsensitiveStringMap(
                ImmutableMap.of(
                    "table",
                    "Account",
                    "overwriteMode",
                    "recreate",
                    "deduplicateByPrimaryKey",
                    "true")),
            ImmutableMap.of("accountId", "STRING(19)", "region", "UUID"),
            Collections.singletonList("accountId"),
            dataFrameSchema);

    Spark32SpannerWrite write = (Spark32SpannerWrite) builder.truncate().build();

    // The recreated table keeps the table's column types, and the write uses its primary key.
    Expression[] clustering = ((ClusteredDistribution) write.requiredDistribution()).clustering();
    assertThat(clustering).hasLength(1);
    assertThat(fieldNames(clustering[0])).containsExactly("region");
    assertThat(write.writerProperties().containsKey(SpannerUtils.INPUT_CLUSTERED_BY_PK_OPTION))
        .isFalse();
  }

  @Test
  public void testBatchWriteRunsTheOverwriteAfterItsChecks() {
    AtomicInteger overwrites = new AtomicInteger();
    Spark32SpannerWrite write =
        newWrite(
            accountSchema(),
            ImmutableMap.of("table", "Account"),
            overwrites::incrementAndGet,
            "accountId");
    assertThat(overwrites.get()).isEqualTo(0);
    write.toBatch();
    assertThat(overwrites.get()).isEqualTo(1);

    // A write that fails its checks leaves the table alone.
    Spark32SpannerWrite unclustered =
        newWrite(
            accountSchema(),
            ImmutableMap.of(
                "table",
                "Account",
                "versionColumn",
                "_ver",
                Spark32SpannerWrite.CLUSTER_BY_PRIMARY_KEY_OPTION,
                "false"),
            overwrites::incrementAndGet,
            "accountId");
    assertThrows(SpannerConnectorException.class, unclustered::toBatch);
    assertThat(overwrites.get()).isEqualTo(1);
  }

  @Test
  public void testStreamingWriteRejectsCompleteMode() {
    Spark32SpannerWrite complete =
        newWrite(accountSchema(), ImmutableMap.of("table", "Account"), () -> {}, "accountId");
    SpannerConnectorException ex =
        assertThrows(SpannerConnectorException.class, complete::toStreaming);
    assertThat(ex).hasMessageThat().contains("only the append output mode");
  }

  @Test
  public void testToStreamingReturnsSpannerStreamingWrite() {
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("accountId", DataTypes.StringType, false),
            });
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema()).thenReturn(schema);
    when(info.queryId()).thenReturn("stream-q1");

    Spark32SpannerWrite write =
        new Spark32SpannerWrite(
            info,
            new CaseInsensitiveStringMap(Collections.singletonMap("table", "Account")),
            Collections.emptyMap(),
            Collections.singletonList("accountId"));

    assertThat(write.toStreaming()).isInstanceOf(SpannerStreamingWrite.class);
  }

  @Test
  public void testStreamingWriteWithVersionColumnRequiresPreClusteredInput() {
    Spark32SpannerWrite unclustered =
        newWrite(
            accountSchema(),
            ImmutableMap.of("table", "Account", "versionColumn", "_ver"),
            "accountId");
    SpannerConnectorException ex =
        assertThrows(SpannerConnectorException.class, unclustered::toStreaming);
    assertThat(ex).hasMessageThat().contains("inputClusteredByPrimaryKey=true");

    Spark32SpannerWrite preClustered =
        newWrite(
            accountSchema(),
            ImmutableMap.of(
                "table", "Account", "versionColumn", "_ver", "inputClusteredByPrimaryKey", "true"),
            "accountId");
    assertThat(preClustered.toStreaming()).isInstanceOf(SpannerStreamingWrite.class);
  }

  private static StructType accountSchema() {
    return new StructType(
        new StructField[] {
          DataTypes.createStructField("accountId", DataTypes.StringType, false),
          DataTypes.createStructField("_change_type", DataTypes.StringType, false),
          DataTypes.createStructField("_ver", DataTypes.LongType, false),
        });
  }

  private static Spark32SpannerWrite newWrite(
      StructType schema, Map<String, String> props, String... primaryKeyColumns) {
    return newWrite(
        schema, props, Collections.emptyMap(), /* overwrite= */ null, primaryKeyColumns);
  }

  private static Spark32SpannerWrite newWrite(
      StructType schema,
      Map<String, String> props,
      Map<String, String> spannerTypes,
      String... primaryKeyColumns) {
    return newWrite(schema, props, spannerTypes, /* overwrite= */ null, primaryKeyColumns);
  }

  private static Spark32SpannerWrite newWrite(
      StructType schema,
      Map<String, String> props,
      @Nullable Runnable overwrite,
      String... primaryKeyColumns) {
    return newWrite(schema, props, Collections.emptyMap(), overwrite, primaryKeyColumns);
  }

  private static Spark32SpannerWrite newWrite(
      StructType schema,
      Map<String, String> props,
      Map<String, String> spannerTypes,
      @Nullable Runnable overwrite,
      String... primaryKeyColumns) {
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema()).thenReturn(schema);
    when(info.queryId()).thenReturn("q");
    return new Spark32SpannerWrite(
        info,
        new CaseInsensitiveStringMap(props),
        spannerTypes,
        Arrays.asList(primaryKeyColumns),
        overwrite);
  }

  private static List<String> fieldNames(Expression expression) {
    return Arrays.asList(((NamedReference) expression).fieldNames());
  }
}
