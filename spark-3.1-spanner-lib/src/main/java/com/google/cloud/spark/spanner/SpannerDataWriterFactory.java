// Copyright 2025 Google LLC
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

import com.google.cloud.spanner.SessionPoolOptions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.write.DataWriter;
import org.apache.spark.sql.connector.write.DataWriterFactory;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

public class SpannerDataWriterFactory implements DataWriterFactory {
  // Instances of this class are marshaled to worker nodes so all fields need to be serializable.
  // CaseInsensitiveMap is not.
  private final Map<String, String> properties;
  private final StructType schema;
  private final Map<String, String> spannerTypes;
  private final List<String> primaryKeyColumns;

  public SpannerDataWriterFactory(
      CaseInsensitiveStringMap properties, StructType schema, Map<String, String> spannerTypes) {
    this(properties, schema, spannerTypes, Collections.emptyList());
  }

  public SpannerDataWriterFactory(
      CaseInsensitiveStringMap properties,
      StructType schema,
      Map<String, String> spannerTypes,
      List<String> primaryKeyColumns) {
    this.properties = properties.asCaseSensitiveMap();
    this.schema = schema;
    this.spannerTypes = spannerTypes;
    this.primaryKeyColumns =
        primaryKeyColumns != null ? new ArrayList<>(primaryKeyColumns) : new ArrayList<>();
  }

  @Override
  public DataWriter<InternalRow> createWriter(int partitionId, long taskId) {
    int numThreads = Integer.parseInt(properties.getOrDefault("numWriteThreads", "8"));
    SessionPoolOptions sessionPoolOptions =
        SessionPoolOptions.newBuilder().setMinSessions(1).setMaxSessions(numThreads).build();
    BatchClientWithCloser batchClient =
        SpannerUtils.batchClientFromProperties(
            new CaseInsensitiveStringMap(properties), sessionPoolOptions);
    ExecutorService executor = Executors.newFixedThreadPool(numThreads);
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    return new SpannerDataWriter(
        partitionId,
        taskId,
        properties,
        schema,
        spannerTypes,
        primaryKeyColumns,
        batchClient,
        executor,
        scheduler);
  }
}
