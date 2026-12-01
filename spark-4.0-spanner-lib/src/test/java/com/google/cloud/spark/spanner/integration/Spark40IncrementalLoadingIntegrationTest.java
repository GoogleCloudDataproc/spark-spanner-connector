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

import com.google.cloud.spark.spanner.Spark40SpannerTableProvider;
import com.google.cloud.spark.spanner.scan.SpannerTable;
import java.util.Map;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

public class Spark40IncrementalLoadingIntegrationTest
    extends IncrementalLoadingIntegrationTestBase {
  public Spark40IncrementalLoadingIntegrationTest(boolean usePostgreSql) {
    super(usePostgreSql);
  }

  @Override
  protected SpannerTable createSpannerTable(Map<String, String> options) {
    return new Spark40SpannerTableProvider()
        .createSpannerTable(new CaseInsensitiveStringMap(options), /* schema= */ null);
  }

  @Override
  protected void copyWithStreaming(
      StructType schema, String inputDir, Map<String, String> options, String checkpointDir)
      throws Exception {
    // The same as in the base class, compiled against Spark 4.
    StreamingQuery query =
        spark
            .readStream()
            .schema(schema)
            .json(inputDir)
            .writeStream()
            .format("cloud-spanner")
            .options(options)
            .option("checkpointLocation", checkpointDir)
            .trigger(Trigger.AvailableNow())
            .start();
    awaitStreamingQuery(query);
  }
}
