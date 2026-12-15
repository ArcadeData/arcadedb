/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSQLParsingException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13196: a SQL MATCH refused at planning time for a mistake of the statement answered a plain
 * {@link CommandExecutionException}, which the servers answer as a failure of the server itself (HTTP 500). The refusals
 * are typed {@link CommandSQLParsingException}, the class {@code MATCH ... ORDER BY @rid} uses since #12425, which the
 * servers answer as a client error (HTTP 400, Postgres 42601, Bolt VALIDATION). The messages are the ones the refusals
 * always had. Nothing is written by any of them.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13196MatchPlannerRefusalsAreCallerErrorsTest extends TestHelper {

  private static final String CANNOT_BE_EVALUATED = "This query contains MATCH conditions that cannot be evaluated, "
      + "like an undefined alias or a circular dependency on a $matched condition.";

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("V13196");
    database.getSchema().createEdgeType("Link13196");
    database.getSchema().createDocumentType("Doc13196");
    database.transaction(() -> database.command("sql", "INSERT INTO V13196 SET k = 'x'"));
  }

  @Test
  void aNotWhoseFirstAliasIsNotInThePositivePatternIsRefused() {
    assertRefused("MATCH {type: V13196, as: a}, NOT {as: z}.out(){as: b} RETURN a", //
        "This kind of NOT expression is not supported (yet). The first alias in a NOT expression has to be present in the positive pattern");
  }

  @Test
  void aNotWithAWhereOnItsInitialAliasIsRefused() {
    assertRefused("MATCH {type: V13196, as: a}, NOT {as: a, where: (k = 'x')}.out(){as: b} RETURN a", //
        "This kind of NOT expression is not supported (yet): WHERE condition on the initial alias");
  }

  @Test
  void aNotWithAMultiHopStepIsRefused() {
    assertRefused("MATCH {type: V13196, as: a}, NOT {as: a}.(outE('Link13196').inV()){as: b} RETURN a", //
        "This kind of NOT expression is not supported (yet): ");
  }

  @ParameterizedTest
  @ValueSource(strings = { "$elements", "$pathElements", "$patterns", "$paths" })
  void aGroupByOnTheRowsOfAReturnThatIsNotAProjectionIsRefused(final String returned) {
    assertRefused("MATCH {type: V13196, as: a}.out(){as: b} RETURN " + returned + " GROUP BY a.k", //
        "Cannot execute GROUP BY in MATCH query with RETURN $elements, $pathElements, $patterns or $paths");
  }

  @Test
  void anAliasReadThroughMatchedThatNoNodeBindsIsRefused() {
    // b reads $matched.zz, an alias no node of the pattern binds: nothing can start the schedule, the statement said something it cannot
    // mean. (A read of an alias bound later, $matched.c, stopped being a refusal when #13415 let a second root bind it)
    assertRefused("MATCH {type: V13196, as: a, where: (k = 'x')}.out('Link13196'){as: b, "
        + "where: ($matched.a.k = 'x' AND $matched.zz.k = 'y')}.out(){as: c} RETURN a", CANNOT_BE_EVALUATED);
  }

  @Test
  void aCircularDependencyAcrossSubPatternsIsRefused() {
    assertRefused("MATCH {type: V13196, as: s, where: (k = $matched.f.k)}, {type: V13196, as: f, where: (k = $matched.s.k)} RETURN s",
        CANNOT_BE_EVALUATED);
  }

  @Test
  void anAliasTypedWithTwoUnrelatedTypesIsRefused() {
    assertRefused("MATCH {type: V13196, as: a}, {type: Doc13196, as: a} RETURN a",
        "classes defined for alias a (Doc13196, V13196) are not in the same hierarchy");
  }

  @Test
  void anAliasGivenTwoBucketsIsRefused() {
    final String vertexBucket = database.getSchema().getType("V13196").getBuckets(false).getFirst().getName();
    final String documentBucket = database.getSchema().getType("Doc13196").getBuckets(false).getFirst().getName();
    assertRefused("MATCH {bucket: " + vertexBucket + ", as: a}, {bucket: " + documentBucket + ", as: a} RETURN a",
        "Invalid expression for alias a cannot be of both buckets " + vertexBucket + " and " + documentBucket);
  }

  @Test
  void anAliasGivenTwoRidsIsRefused() {
    assertRefused("MATCH {rid: #1:0, as: a}, {rid: #1:1, as: a} RETURN a", "Invalid expression for alias a cannot be of both RIDs #1:0 and #1:1");
  }

  @Test
  void theRefusalsAreNotCommandExecutionExceptions() {
    // the HTTP handler answers a CommandExecutionException with 500: a refusal of the statement must be a parsing exception
    assertThatThrownBy(() -> drain("MATCH {type: V13196, as: a}, NOT {as: z}.out(){as: b} RETURN a"))//
        .isInstanceOf(CommandParsingException.class)//
        .isNotInstanceOf(CommandExecutionException.class);
  }

  @Test
  void theStatementsTheRefusalsGuardAreStillAnswered() {
    // a NOT on an alias of the positive pattern, a GROUP BY on projections and a $matched read of an alias bound before
    assertThat(drain("MATCH {type: V13196, as: a}, NOT {as: a}.out(){as: b} RETURN a")).isEqualTo(1);
    assertThat(drain("MATCH {type: V13196, as: a}.out(){as: b} RETURN a.k AS k GROUP BY a.k")).isZero();
    assertThat(drain("MATCH {type: V13196, as: a}, {type: V13196, as: b, where: ($matched.a.k = k)} RETURN a, b")).isEqualTo(1);
  }

  private void assertRefused(final String sql, final String message) {
    assertThatThrownBy(() -> drain(sql))//
        .as(sql)//
        .isExactlyInstanceOf(CommandSQLParsingException.class)//
        .hasMessageContaining(message);
  }

  /** Runs the statement to its end and answers the number of rows: the statements are lazy, and one that is not pulled does nothing. */
  private int drain(final String sql) {
    int rows = 0;
    try (final ResultSet resultSet = database.query("sql", sql)) {
      while (resultSet.hasNext()) {
        resultSet.next();
        ++rows;
      }
    }
    return rows;
  }
}
