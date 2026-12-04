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

package com.google.cloud.spark.spanner.scan;

import com.google.cloud.spark.spanner.Spark33SpannerWriteBuilder;
import java.util.Map;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.WriteBuilder;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

public class Spark33SpannerTable extends Spark32SpannerTable {

  public Spark33SpannerTable(Map<String, String> properties) {
    super(properties);
  }

  public Spark33SpannerTable(CaseInsensitiveStringMap properties, StructType dfSchema) {
    super(properties, dfSchema);
  }

  public Spark33SpannerTable(
      String projectId,
      String instanceId,
      String databaseId,
      String tableNameOption,
      CaseInsensitiveStringMap properties,
      StructType dfSchema) {
    super(projectId, instanceId, databaseId, tableNameOption, properties, dfSchema);
  }

  @Override
  protected WriteBuilder createWriteBuilder(
      LogicalWriteInfo info,
      CaseInsensitiveStringMap effectiveProperties,
      StructType dataFrameSchema) {
    return new Spark33SpannerWriteBuilder(
        info,
        effectiveProperties,
        this.getSpannerTypes(),
        this.getPrimaryKeyColumns(),
        dataFrameSchema);
  }
}
