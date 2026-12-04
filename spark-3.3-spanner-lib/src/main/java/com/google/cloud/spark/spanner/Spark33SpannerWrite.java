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
import javax.annotation.Nullable;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * Spark 3.3+ {@link Spark32SpannerWrite} implementation. Starting in Spark 3.3, Spark applies
 * {@link org.apache.spark.sql.connector.write.RequiresDistributionAndOrdering} to streaming writes
 * as well as batch writes.
 */
public class Spark33SpannerWrite extends Spark32SpannerWrite {

  public Spark33SpannerWrite(
      LogicalWriteInfo info,
      CaseInsensitiveStringMap properties,
      Map<String, String> spannerTypes,
      List<String> primaryKeyColumns) {
    super(info, properties, spannerTypes, primaryKeyColumns);
  }

  public Spark33SpannerWrite(
      LogicalWriteInfo info,
      CaseInsensitiveStringMap properties,
      Map<String, String> spannerTypes,
      List<String> primaryKeyColumns,
      @Nullable Runnable overwrite) {
    super(info, properties, spannerTypes, primaryKeyColumns, overwrite);
  }

  @Override
  protected CaseInsensitiveStringMap streamingWriterProperties() {
    // Spark 3.3 and later cluster streaming writes as they cluster batch writes.
    return writerProperties();
  }
}
