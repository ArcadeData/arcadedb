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
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * Issue #14148: a searched {@code CASE} nested in the {@code THEN} of another was parsed in time that grows with the square of the
 * depth (full-context LL prediction at every level): depth 200 took four seconds, and a depth that was refused still paid for the
 * levels before the guard. The parser runs SLL first now, as the SQL parser does.
 */
class CypherNestedCaseParseTimeIssue14148Test extends TestHelper {

  @Test
  void aNestedSearchedCaseIsEvaluatedAtTheDepthsTheGuardAccepts() {
    for (final int depth : new int[] { 1, 2, 3, 50, 190 }) {
      final String query = "RETURN " + "CASE WHEN true THEN ".repeat(depth) + "7" + " END".repeat(depth) + " AS v";

      final Object value = assertTimeoutPreemptively(Duration.ofSeconds(3), () -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          return rs.next().getProperty("v");
        }
      }, "depth " + depth);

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
    final String query = "RETURN " + "CASE WHEN true THEN ".repeat(600) + "7" + " END".repeat(600) + " AS v";

    // it took 24 s at 500 levels before; the refusal is the guard's, which names the limit
    assertTimeoutPreemptively(Duration.ofSeconds(5),
        () -> assertThatThrownBy(() -> database.command("opencypher", query).close()).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("200"));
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
    final String query = "RETURN " + "CASE WHEN true THEN ".repeat(400) + "1 +" + " END".repeat(400) + " AS v";

    assertTimeoutPreemptively(Duration.ofSeconds(5),
        () -> assertThatThrownBy(() -> database.command("opencypher", query).close()).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("too deeply nested"));
  }
}
