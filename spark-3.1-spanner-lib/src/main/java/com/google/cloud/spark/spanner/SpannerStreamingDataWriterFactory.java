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

import java.util.List;
import java.util.Map;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.write.DataWriter;
import org.apache.spark.sql.connector.write.streaming.StreamingDataWriterFactory;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * {@link StreamingDataWriterFactory} that creates a {@link SpannerDataWriter} per micro-batch
 * partition and epoch, supporting incremental upserts, row-level deletes, and mixed CDC streams.
 */
public class SpannerStreamingDataWriterFactory implements StreamingDataWriterFactory {

  private final SpannerDataWriterFactory delegate;

  public SpannerStreamingDataWriterFactory(
      CaseInsensitiveStringMap properties,
      StructType schema,
      Map<String, String> spannerTypes,
      List<String> primaryKeyColumns) {
    this.delegate =
        new SpannerDataWriterFactory(properties, schema, spannerTypes, primaryKeyColumns);
  }

  @Override
  public DataWriter<InternalRow> createWriter(int partitionId, long taskId, long epochId) {
    return delegate.createWriter(partitionId, taskId);
  }
}
