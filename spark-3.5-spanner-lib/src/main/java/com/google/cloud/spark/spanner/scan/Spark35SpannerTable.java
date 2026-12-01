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

import com.google.cloud.spark.spanner.SpannerConnectorException;
import com.google.cloud.spark.spanner.SpannerErrorCode;
import com.google.common.annotations.VisibleForTesting;
import java.util.Arrays;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.spark.sql.connector.expressions.filter.AlwaysFalse;
import org.apache.spark.sql.connector.expressions.filter.AlwaysTrue;
import org.apache.spark.sql.connector.expressions.filter.And;
import org.apache.spark.sql.connector.expressions.filter.Not;
import org.apache.spark.sql.connector.expressions.filter.Or;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.internal.connector.PredicateUtils;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * Spark 3.5+ {@link SpannerTable} implementation that validates DataSource V2 {@link Predicate}
 * trees before delegating {@code DELETE FROM} pushdown to V1 {@link Filter} handling.
 *
 * <p>Spark's default {@code SupportsDelete.canDeleteWhere(Predicate[])} calls {@code
 * PredicateUtils.toV1}, whose {@code OR} branch drops an untranslatable disjunct when the other
 * disjunct converts, which would miscompile {@code OR} and {@code NOT (... OR ...)} deletes.
 */
public class Spark35SpannerTable extends Spark32SpannerTable {

  public Spark35SpannerTable(Map<String, String> properties) {
    super(properties);
  }

  public Spark35SpannerTable(CaseInsensitiveStringMap properties, StructType dfSchema) {
    super(properties, dfSchema);
  }

  public Spark35SpannerTable(
      String projectId,
      String instanceId,
      String databaseId,
      String tableNameOption,
      CaseInsensitiveStringMap properties,
      StructType dfSchema) {
    super(projectId, instanceId, databaseId, tableNameOption, properties, dfSchema);
  }

  @Override
  protected boolean validatesV2DeletePredicates() {
    return true;
  }

  @Override
  public boolean canDeleteWhere(Predicate[] predicates) {
    if (!canConvertAllPredicatesToV1(predicates)) {
      return false;
    }
    return canDeleteWhere(PredicateUtils.toV1(predicates));
  }

  @Override
  public void deleteWhere(Predicate[] predicates) {
    if (!canConvertAllPredicatesToV1(predicates)) {
      throw new SpannerConnectorException(
          SpannerErrorCode.UNSUPPORTED,
          "Cannot translate one or more DELETE predicates to Spanner SQL: "
              + Arrays.toString(predicates));
    }
    deleteWhere(PredicateUtils.toV1(predicates));
  }

  /**
   * Returns whether every node in {@code predicates} converts losslessly to a V1 {@link Filter}.
   */
  @VisibleForTesting
  static boolean canConvertAllPredicatesToV1(@Nullable Predicate[] predicates) {
    if (predicates == null) {
      return false;
    }
    for (Predicate predicate : predicates) {
      if (!canConvertPredicateToV1(predicate)) {
        return false;
      }
    }
    return true;
  }

  private static boolean canConvertPredicateToV1(@Nullable Predicate predicate) {
    if (predicate == null) {
      return false;
    }
    if (predicate instanceof AlwaysTrue || predicate instanceof AlwaysFalse) {
      return true;
    }
    if (predicate instanceof And) {
      And and = (And) predicate;
      return canConvertPredicateToV1(and.left()) && canConvertPredicateToV1(and.right());
    }
    if (predicate instanceof Or) {
      Or or = (Or) predicate;
      return canConvertPredicateToV1(or.left()) && canConvertPredicateToV1(or.right());
    }
    if (predicate instanceof Not) {
      return canConvertPredicateToV1(((Not) predicate).child());
    }
    return PredicateUtils.toV1(new Predicate[] {predicate}).length == 1;
  }
}
