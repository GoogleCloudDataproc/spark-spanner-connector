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
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.Write;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

public class Spark33SpannerWriteBuilder extends Spark32SpannerWriteBuilder {

  public Spark33SpannerWriteBuilder(
      LogicalWriteInfo info,
      CaseInsensitiveStringMap properties,
      Map<String, String> spannerTypes,
      List<String> primaryKeyColumns) {
    super(info, properties, spannerTypes, primaryKeyColumns);
  }

  public Spark33SpannerWriteBuilder(
      LogicalWriteInfo info,
      CaseInsensitiveStringMap properties,
      Map<String, String> spannerTypes,
      List<String> primaryKeyColumns,
      StructType dataFrameSchema) {
    super(info, properties, spannerTypes, primaryKeyColumns, dataFrameSchema);
  }

  @Override
  public Write build() {
    return new Spark33SpannerWrite(
        this.info, this.properties, this.spannerTypes, writeKeyColumns(), requestedOverwrite());
  }
}
