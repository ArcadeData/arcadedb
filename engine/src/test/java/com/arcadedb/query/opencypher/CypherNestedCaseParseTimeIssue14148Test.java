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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14148: a searched {@code CASE} nested in the {@code THEN} of another was parsed in time that grows with the square of the
 * depth (full-context LL prediction at every level): depth 190 took about four seconds, and a depth that was refused still paid for
 * the levels before the guard. The parser runs SLL first now, as the SQL parser does, and refuses a nesting far beyond the guard
 * with a linear pre-check before either stage.
 * <p>
 * The time bounds are tripwires between a linear parse (milliseconds) and the quadratic one (seconds to tens of seconds), measured
 * without the JVM-wide stalls a full-suite run can add.
 */
class CypherNestedCaseParseTimeIssue14148Test extends TestHelper {
  /** More one-level siblings than the guard's depth plus the pre-check's slack, so a level that is not closed adds up to a refusal. */
  private static final int    SIBLINGS              = 300;
  private static final String LINEAR_FROM_QUADRATIC = "a linear parse of the nesting from the quadratic full-LL prediction";

  @Test
  void aNestedSearchedCaseIsEvaluatedAtTheDepthsTheGuardAccepts() {
    for (final int depth : new int[] { 1, 2, 3, 50, 190 }) {
      final String query = "RETURN " + nestedCase(depth, "7") + " AS v";

      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
      final Object value;
      try (final ResultSet rs = database.command("opencypher", query)) {
        value = rs.next().getProperty("v");
      }
      stopwatch.assertGaveUpWithin(2_000, LINEAR_FROM_QUADRATIC + " at depth " + depth);

      assertThat(value).as("depth " + depth).isEqualTo(7L);
    }
  }

  @Test
  void theBranchTakenIsTheOneTheConditionsChoose() {
    final String query = "UNWIND [1, 2, 3, 4] AS x RETURN x, CASE WHEN x = 1 THEN 'a' ELSE CASE WHEN x = 2 THEN 'b' ELSE CASE WHEN x = 3 THEN 'c'"
        + " ELSE 'd' END END END AS v ORDER BY x";

    try (final ResultSet rs = database.command("opencypher", query)) {
      final StringBuilder seen = new StringBuilder();
      while (rs.hasNext())
        seen.append(rs.next().<String>getProperty("v"));
      assertThat(seen).hasToString("abcd");
    }
  }

  @Test
  void aNestingBeyondTheGuardIsRefusedWithoutParsingTheWholeTail() {
    final String query = "RETURN " + nestedCase(600, "7") + " AS v";

    // it took 24 s at 500 levels before
    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    assertThatThrownBy(() -> database.command("opencypher", query).close()).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("200");
    stopwatch.assertGaveUpWithin(3_000, LINEAR_FROM_QUADRATIC);
  }

  @Test
  void aSyntaxErrorKeepsItsPositionAndWording() {
    // the wording of the single full-LL pass: the SLL stage reports nothing, it only hands the statement to the LL stage
    assertThatThrownBy(() -> database.command("opencypher", "MATCH (n RETURN n").close()).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("Syntax error at line 1:9 - no viable alternative");
    assertThatThrownBy(() -> database.command("opencypher", "RETURN CASE 1 WHEN 1 THEN END AS v").close())
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("Syntax error at line 1:30 - extraneous input 'AS'");
    assertThatThrownBy(() -> database.command("opencypher", "RETURN CASE WHEN true THEN 1 ELSE END AS v").close())
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("Unexpected input 'WHEN' at line 1, column 12");
  }

  @Test
  void aDeepNestedCaseThatIsInvalidIsRefusedWithoutTheFullLlParse() {
    // invalid inside, so SLL fails and the LL stage would run: quadratic in the depth (30 s at 400 levels)
    final String query = "RETURN " + nestedCase(400, "1 +") + " AS v";

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    assertThatThrownBy(() -> database.command("opencypher", query).close()).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("too deeply nested");
    stopwatch.assertGaveUpWithin(3_000, LINEAR_FROM_QUADRATIC);
  }

  /**
   * A nesting beyond the guard's limit plus the slack is refused by the linear pre-check, before either parse stage: its message names
   * the CASE expressions it counts, the guard's does not. The statement holds no '{': the pre-check used to read only what the
   * deprecated-syntax check had lexed, which is nothing for such a statement, so it was skipped.
   */
  @Test
  void aNestingWithoutABraceIsRefusedByThePreCheck() {
    assertThatThrownBy(() -> database.command("opencypher", "RETURN " + nestedCase(400, "1") + " AS v").close())
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("subqueries and CASE expressions");
    assertThatThrownBy(() -> database.command("opencypher", "RETURN " + "(".repeat(400) + "1" + ")".repeat(400) + " AS v").close())
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("subqueries and CASE expressions");
  }

  /**
   * {@code case} is a name as well as a keyword: a property key, a map key or a parameter. The pre-check counts only
   * the keyword, so a statement that names it more times than the depth limit is not refused as nested.
   */
  @Test
  void caseUsedAsANameIsNotNesting() {
    final int count = 300;

    final StringBuilder properties = new StringBuilder("WITH {case: 1, end: 2} AS m RETURN reduce(t = 0, x IN [");
    for (int i = 0; i < count; i++)
      properties.append(i == 0 ? "" : ", ").append("m.case");
    try (final ResultSet rs = database.command("opencypher", properties + "] | t + x) AS v")) {
      assertThat(rs.next().<Long>getProperty("v")).isEqualTo((long) count);
    }

    final StringBuilder maps = new StringBuilder("UNWIND [");
    for (int i = 0; i < count; i++)
      maps.append(i == 0 ? "" : ", ").append("{case: ").append(i).append('}');
    try (final ResultSet rs = database.command("opencypher", maps + "] AS row RETURN count(row.case) AS c, sum(row.case) AS s")) {
      final var row = rs.next();
      assertThat(row.<Long>getProperty("c")).isEqualTo((long) count);
      assertThat(row.<Long>getProperty("s")).isEqualTo((long) count * (count - 1) / 2);
    }

    final StringBuilder params = new StringBuilder("RETURN reduce(t = 0, x IN [");
    for (int i = 0; i < count; i++)
      params.append(i == 0 ? "" : ", ").append("$case");
    try (final ResultSet rs = database.command("opencypher", params + "] | t + x) AS v", "case", 1)) {
      assertThat(rs.next().<Long>getProperty("v")).isEqualTo((long) count);
    }
  }

  /**
   * An {@code END} after a property named {@code as} closes its {@code CASE}: that {@code AS} is a name, not the alias keyword. Were the
   * {@code END} skipped, sibling expressions that are each one level deep would add up to a refused nesting.
   */
  @Test
  void aCaseEndAfterAPropertyNamedAsClosesItsLevel() {
    final StringBuilder query = new StringBuilder("WITH {as: 1} AS m RETURN reduce(t = 0, x IN [");
    for (int i = 0; i < SIBLINGS; i++)
      query.append(i == 0 ? "" : ", ").append("CASE WHEN true THEN m.as END");
    try (final ResultSet rs = database.command("opencypher", query + "] | t + x) AS v")) {
      assertThat(rs.next().<Long>getProperty("v")).isEqualTo((long) SIBLINGS);
    }
  }

  /**
   * An {@code END} before a label predicate ({@code CASE ... END:Label}) closes its {@code CASE}: the colon does not make it a map key.
   * The statement holds no '{', so this also shows the pre-check reads the whole token stream, which it did not before.
   */
  @Test
  void aCaseEndBeforeALabelPredicateClosesItsLevel() {
    database.command("opencypher", "CREATE (:Label)").close();
    final StringBuilder query = new StringBuilder("MATCH (n:Label) RETURN size([x IN [");
    for (int i = 0; i < SIBLINGS; i++)
      query.append(i == 0 ? "" : ", ").append("CASE WHEN true THEN n END:Label");
    try (final ResultSet rs = database.command("opencypher", query + "] WHERE x]) AS v")) {
      assertThat(rs.next().<Long>getProperty("v")).isEqualTo((long) SIBLINGS);
    }
  }

  /** A name {@code end} inside a deep nesting is not a closing keyword: the nesting is still refused, in linear time. */
  @Test
  void anEndUsedAsANameDoesNotHideNestingFromThePreCheck() {
    final String query = "WITH {end: 1} AS m RETURN " + "CASE WHEN m.end = 1 THEN ".repeat(400) + "1 +" + " END".repeat(400) + " AS v";

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    assertThatThrownBy(() -> database.command("opencypher", query).close()).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("too deeply nested");
    stopwatch.assertGaveUpWithin(3_000, LINEAR_FROM_QUADRATIC);
  }

  /** The pre-check's slack over the guard's limit never refuses a statement the guard accepts. */
  @Test
  void aNestingJustUnderTheGuardIsAccepted() {
    for (final int depth : new int[] { 150, 190 }) {
      try (final ResultSet rs = database.command("opencypher", "RETURN " + "(".repeat(depth) + "1" + ")".repeat(depth) + " AS v")) {
        assertThat(rs.next().<Long>getProperty("v")).as("parentheses, depth " + depth).isEqualTo(1L);
      }
      try (final ResultSet rs = database.command("opencypher", "RETURN " + "[".repeat(depth) + "1" + "]".repeat(depth) + " AS v")) {
        assertThat(rs.next().<Object>getProperty("v")).as("lists, depth " + depth).isNotNull();
      }
    }
  }

  /** The YIELD tail of a SHOW command goes through the same two-stage parse. */
  @Test
  void aShowCommandTailIsParsedInTwoStages() {
    final String where = nestedCase(150, "true");
    try (final ResultSet rs = database.command("opencypher", "SHOW FUNCTIONS YIELD name WHERE " + where + " RETURN name LIMIT 1")) {
      assertThat(rs.hasNext()).isTrue();
    }

    assertThatThrownBy(() -> database.command("opencypher", "SHOW FUNCTIONS YIELD name RETURN name name").close())
        .isInstanceOf(CommandParsingException.class);

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    assertThatThrownBy(
        () -> database.command("opencypher", "SHOW FUNCTIONS YIELD name WHERE " + nestedCase(400, "1 +") + " RETURN name").close())
        .isInstanceOf(CommandParsingException.class);
    stopwatch.assertGaveUpWithin(3_000, LINEAR_FROM_QUADRATIC);
  }

  private static String nestedCase(final int depth, final String innermost) {
    return "CASE WHEN true THEN ".repeat(depth) + innermost + " END".repeat(depth);
  }
}
