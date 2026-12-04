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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import com.google.cloud.spark.spanner.SpannerCatalog;
import com.google.cloud.spark.spanner.SpannerConnectorException;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.LiteralValue;
import org.apache.spark.sql.connector.expressions.filter.AlwaysFalse;
import org.apache.spark.sql.connector.expressions.filter.AlwaysTrue;
import org.apache.spark.sql.connector.expressions.filter.And;
import org.apache.spark.sql.connector.expressions.filter.Not;
import org.apache.spark.sql.connector.expressions.filter.Or;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class Spark35SpannerTableTest {

  @Test
  public void testUntranslatableOrBranchIsRejectedInsteadOfDropped() {
    Predicate columnEqualsLiteral =
        new Predicate("=", new Expression[] {Expressions.column("src_id"), stringLiteral("a")});
    Predicate columnEqualsColumn =
        new Predicate(
            "=", new Expression[] {Expressions.column("src_id"), Expressions.column("dst_id")});
    Predicate partialOr = new Or(columnEqualsLiteral, columnEqualsColumn);
    Predicate negatedPartialOr = new Not(partialOr);

    assertThat(Spark35SpannerTable.canConvertAllPredicatesToV1(new Predicate[] {partialOr}))
        .isFalse();
    assertThat(Spark35SpannerTable.canConvertAllPredicatesToV1(new Predicate[] {negatedPartialOr}))
        .isFalse();

    Spark35SpannerTable table = mock(Spark35SpannerTable.class, CALLS_REAL_METHODS);
    doReturn(true).when(table).canDeleteWhere(any(Filter[].class));
    assertThat(table.canDeleteWhere(new Predicate[] {partialOr})).isFalse();
    assertThat(table.canDeleteWhere(new Predicate[] {negatedPartialOr})).isFalse();
    assertThat(Spark35SpannerTable.canConvertAllPredicatesToV1(null)).isFalse();
    assertThat(Spark35SpannerTable.canConvertAllPredicatesToV1(new Predicate[] {null})).isFalse();
    assertThat(table.canDeleteWhere((Predicate[]) null)).isFalse();
    assertThrows(SpannerConnectorException.class, () -> table.deleteWhere((Predicate[]) null));
    assertThrows(
        SpannerConnectorException.class,
        () -> table.deleteWhere(new Predicate[] {negatedPartialOr}));
  }

  @Test
  public void testTranslatableCompoundAndConstantPredicatesConvertToV1() {
    Predicate eqA =
        new Predicate("=", new Expression[] {Expressions.column("src_id"), stringLiteral("a")});
    Predicate eqB =
        new Predicate("=", new Expression[] {Expressions.column("dst_id"), stringLiteral("b")});
    Predicate compound = new And(new Or(eqA, eqB), new Not(new AlwaysFalse()));

    assertThat(
            Spark35SpannerTable.canConvertAllPredicatesToV1(
                new Predicate[] {new AlwaysTrue(), compound}))
        .isTrue();

    Spark35SpannerTable table = mock(Spark35SpannerTable.class, CALLS_REAL_METHODS);
    assertThat(table.validatesV2DeletePredicates()).isTrue();
    doReturn(true).when(table).canDeleteWhere(any(Filter[].class));
    assertThat(table.canDeleteWhere(new Predicate[] {compound})).isTrue();

    // Base SpannerTable (e.g. from spark-3.1/3.2/3.3 jars on Spark 3.4+) fails closed on V1
    // DELETE pushdown because it lacks Spark35SpannerTable's V2 predicate validation.
    SpannerTable baseTable = mock(SpannerTable.class, CALLS_REAL_METHODS);
    assertThat(baseTable.validatesV2DeletePredicates()).isFalse();
    assertThat(
            baseTable.canDeleteWhere(new Filter[] {new org.apache.spark.sql.sources.AlwaysTrue()}))
        .isFalse();
    assertThrows(
        SpannerConnectorException.class,
        () -> baseTable.deleteWhere(new Filter[] {new org.apache.spark.sql.sources.AlwaysTrue()}));

    // Confirms SpannerCatalog's loadTable(Identifier, Set) erasure is subclass-compatible on 3.5+.
    SpannerCatalog subclass = new SpannerCatalog() {};
    assertThat(subclass).isNotNull();
  }

  private static Expression stringLiteral(String value) {
    return LiteralValue.apply(UTF8String.fromString(value), DataTypes.StringType);
  }
}
