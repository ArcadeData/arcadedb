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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13830: {@code range()} refused every FLOAT argument, so a whole float passed as a parameter - which a JavaScript driver
 * sends for any plain number - was an error where Neo4j 5.26 answers it. Neo4j refuses a FLOAT <em>literal</em> before the query
 * runs, from the type of the expression, and accepts a whole one that arrives at run time; the literal is now refused at parse
 * time (issue #5477) and the run-time value follows the whole-number rule of issue #10850: a whole float is read as the integer
 * it is, a fraction stays refused.
 */
class Issue13830RangeWholeFloatParameterTest extends TestHelper {

  @Test
  void aWholeFloatParameterIsAcceptedAsTheEnd() {
    assertThat(single("RETURN range(1, $f) AS r", Map.of("f", 3.0))).isEqualTo(List.of(1L, 2L, 3L));
  }

  @Test
  void aWholeFloatParameterIsAcceptedAsTheStart() {
    assertThat(single("RETURN range($f, 3) AS r", Map.of("f", 1.0))).isEqualTo(List.of(1L, 2L, 3L));
  }

  @Test
  void aWholeFloatParameterIsAcceptedAsTheStep() {
    assertThat(single("RETURN range(1, 10, $f) AS r", Map.of("f", 3.0))).isEqualTo(List.of(1L, 4L, 7L, 10L));
  }

  @Test
  void aFractionalParameterIsStillRefused() {
    // Neo4j truncates 3.5; ArcadeDB keeps the decision of issue #10850 and refuses what is not a whole number.
    assertThatThrownBy(() -> consume("RETURN range(1, $f) AS r", Map.of("f", 3.5)))
        .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void aNotANumberParameterIsRefusedNotAnswered() {
    assertThatThrownBy(() -> consume("RETURN range(1, $f) AS r", Map.of("f", Double.NaN)))
        .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void aFloatLiteralIsStillRefusedBeforeTheQueryRuns() {
    for (final String call : new String[] { "range(1.5, 3)", "range(1, 3.0)", "range(1, 10, 2.0)" })
      assertThatThrownBy(() -> consume("RETURN " + call + " AS r", Map.of()))
          .as(call)
          .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void aSignedFloatLiteralIsRefusedToo() {
    // the builder reads -3.0 as 0 - 3.0: still a FLOAT written in the query text (review of this change)
    for (final String call : new String[] { "range(-3.0, -1)", "range(1, -3.0)", "range(1, 10, -2.0)", "range(1, -(-3.0))" })
      assertThatThrownBy(() -> consume("RETURN " + call + " AS r", Map.of()))
          .as(call)
          .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void aFloatLiteralIsRefusedEvenWhenNoRowMatches() {
    // The refusal is a property of the statement, not of a row: nothing matches, and the projection never runs.
    assertThatThrownBy(() -> consume("MATCH (n:Issue13830Nothing) RETURN range(1, 3.0) AS r", Map.of()))
        .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void integersAndNullKeepTheirBehaviour() {
    assertThat(single("RETURN range(1, 3) AS r", Map.of())).isEqualTo(List.of(1L, 2L, 3L));
    assertThat(single("RETURN range(1, $n) AS r", Map.of("n", 3))).isEqualTo(List.of(1L, 2L, 3L));
    assertThatThrownBy(() -> consume("RETURN range(1, null) AS r", Map.of()))
        .isInstanceOf(CommandSemanticException.class);
  }

  private Object single(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next().getProperty("r");
    }
  }

  private void consume(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      while (rs.hasNext())
        rs.next();
    }
  }
}
