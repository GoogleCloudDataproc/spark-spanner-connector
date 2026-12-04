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
import java.util.Collections;
import java.util.Map;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class Spark33SpannerWriteTest {

  @Test
  public void testWriteBuilderBuildsSpark33SpannerWrite() {
    StructType schema = accountSchema();
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema()).thenReturn(schema);
    when(info.queryId()).thenReturn("q1");
    when(info.options()).thenReturn(new CaseInsensitiveStringMap(Collections.emptyMap()));

    Spark33SpannerWriteBuilder builder =
        new Spark33SpannerWriteBuilder(
            info,
            new CaseInsensitiveStringMap(ImmutableMap.of("table", "Account")),
            Collections.singletonMap("accountId", "STRING(19)"),
            Collections.singletonList("accountId"),
            schema);

    assertThat(builder.build()).isInstanceOf(Spark33SpannerWrite.class);
  }

  @Test
  public void testStreamingWriteClustersVersionedInput() {
    Spark33SpannerWrite write =
        newWrite(
            ImmutableMap.of(
                "table", "Account", "operationColumn", "_change_type", "versionColumn", "_ver"),
            Collections.singletonMap("accountId", "STRING(19)"));

    assertThat(write.streamingWriterProperties().get(SpannerUtils.INPUT_CLUSTERED_BY_PK_OPTION))
        .isEqualTo("true");
    assertThat(write.toStreaming()).isInstanceOf(SpannerStreamingWrite.class);
  }

  @Test
  public void testStreamingWriteRejectsVersionColumnWhenClusteringDisabled() {
    Spark33SpannerWrite unclustered =
        newWrite(
            ImmutableMap.of(
                "table",
                "Account",
                "versionColumn",
                "_ver",
                Spark32SpannerWrite.CLUSTER_BY_PRIMARY_KEY_OPTION,
                "false"),
            Collections.singletonMap("accountId", "STRING(19)"));

    SpannerConnectorException ex =
        assertThrows(SpannerConnectorException.class, unclustered::toStreaming);
    assertThat(ex).hasMessageThat().contains("inputClusteredByPrimaryKey=true");
  }

  @Test
  public void testStreamingWriteWithUuidPrimaryKeyRequiresNormalizedInput() {
    Spark33SpannerWrite uuidWrite =
        newWrite(
            ImmutableMap.of("table", "Account", "versionColumn", "_ver"),
            Collections.singletonMap("accountId", "UUID"));

    SpannerConnectorException ex =
        assertThrows(SpannerConnectorException.class, uuidWrite::toStreaming);
    assertThat(ex).hasMessageThat().contains("lower(<column>)");
  }

  private static StructType accountSchema() {
    return new StructType(
        new StructField[] {
          DataTypes.createStructField("accountId", DataTypes.StringType, false),
          DataTypes.createStructField("_change_type", DataTypes.StringType, false),
          DataTypes.createStructField("_ver", DataTypes.LongType, false),
        });
  }

  private static Spark33SpannerWrite newWrite(
      Map<String, String> props, Map<String, String> spannerTypes) {
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema()).thenReturn(accountSchema());
    when(info.queryId()).thenReturn("stream-q1");
    return new Spark33SpannerWrite(
        info,
        new CaseInsensitiveStringMap(props),
        spannerTypes,
        Collections.singletonList("accountId"));
  }
}
