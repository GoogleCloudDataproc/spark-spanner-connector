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

import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.PhysicalWriteInfo;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.apache.spark.sql.connector.write.streaming.StreamingDataWriterFactory;
import org.apache.spark.sql.connector.write.streaming.StreamingWrite;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DataSource V2 {@link StreamingWrite} sink for Structured Streaming micro-batches into Spanner.
 *
 * <p>Provides at-least-once delivery across micro-batch epoch retries; idempotent mutation modes
 * ({@code insert_or_update}, {@code replace}, {@code delete}, and {@code operationColumn} CDC
 * streams) converge deterministically on retry.
 */
public class SpannerStreamingWrite implements StreamingWrite {

  private static final Logger log = LoggerFactory.getLogger(SpannerStreamingWrite.class);

  private final StructType schema;
  private final CaseInsensitiveStringMap properties;
  private final Map<String, String> spannerTypes;
  private final List<String> primaryKeyColumns;

  public SpannerStreamingWrite(
      LogicalWriteInfo info,
      CaseInsensitiveStringMap properties,
      Map<String, String> spannerTypes,
      List<String> primaryKeyColumns) {
    this.schema = info.schema();
    this.properties = properties;
    this.spannerTypes = spannerTypes;
    this.primaryKeyColumns =
        primaryKeyColumns != null ? primaryKeyColumns : Collections.emptyList();
  }

  /**
   * Returns the error for a streaming write in complete mode. Spark asks the sink to empty the
   * table for each micro-batch, which would leave the table empty until the micro-batch is written.
   */
  public static SpannerConnectorException completeModeNotSupported() {
    return new SpannerConnectorException(
        SpannerErrorCode.UNSUPPORTED,
        "Structured Streaming writes to Spanner support only the append output mode.");
  }

  @Override
  public StreamingDataWriterFactory createStreamingWriterFactory(PhysicalWriteInfo info) {
    return new SpannerStreamingDataWriterFactory(
        this.properties, this.schema, this.spannerTypes, this.primaryKeyColumns);
  }

  @Override
  public void commit(long epochId, WriterCommitMessage[] messages) {
    log.info(
        "Spanner streaming epoch {} committed across {} partitions.",
        epochId,
        messages != null ? messages.length : 0);
  }

  @Override
  public void abort(long epochId, WriterCommitMessage[] messages) {
    log.warn(
        "Spanner streaming epoch {} aborted ({} partition commit messages).",
        epochId,
        messages != null ? messages.length : 0);
  }
}
