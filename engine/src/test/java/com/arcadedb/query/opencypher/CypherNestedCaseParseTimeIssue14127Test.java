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

import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #14127: the grammar makes every {@code CASE} a decision that ANTLR's default prediction settles with a full-context
 * simulation looking ahead over the rest of the query, so a {@code CASE} nested in the {@code THEN} branch of another cost the
 * cube of its depth (100 levels: 2.4 s, 150 levels: 9.4 s, 190 levels: 19 s and "stack exhausted"). The parser now tries SLL first
 * and falls back to full LL only when SLL bails out.
 */
class CypherNestedCaseParseTimeIssue14127Test {

  private static String nestedCaseInThen(final int depth) {
    return "RETURN " + "CASE WHEN 1 = 1 THEN ".repeat(depth) + "1" + " END".repeat(depth) + " AS x";
  }

  /** 150 levels took 9.4 s before; the bound only separates a linear parse from the cubic one, so it is generous. */
  @Test
  void nestedCaseParsesInTimeLinearInItsDepth() {
    final String query = nestedCaseInThen(150);
    final Cypher25AntlrParser parser = new Cypher25AntlrParser();

    final StallAwareStopwatch watch = StallAwareStopwatch.start();
    assertThat(parser.parse(query)).isNotNull();
    watch.assertGaveUpWithin(3_000, "a CASE nested 150 levels in a THEN branch parses in milliseconds, not in the cube of its depth");
  }

  /** The guard of #5851 still refuses a nesting past its limit, with its own message. */
  @Test
  void nestingPastTheGuardIsStillRefusedByTheGuard() {
    final Throwable refused = catchThrowable(() -> new Cypher25AntlrParser().parse(nestedCaseInThen(1_000)));

    assertThat(refused).isInstanceOf(CommandParsingException.class);
    assertThat(refused.getMessage()).contains("too deeply");
  }

  /** A statement SLL cannot parse is parsed again in full LL, which reports the error with its position. */
  @Test
  void syntaxErrorIsStillReportedWithItsPosition() {
    final Throwable refused = catchThrowable(() -> new Cypher25AntlrParser().parse("MATCH (n) RETURN n,\nCASE WHEN n.a THEN 1 ELSE END"));

    assertThat(refused).isInstanceOf(CommandParsingException.class);
    assertThat(refused.getMessage()).contains("line 2");
  }

  /** A trailing token after a complete statement is still reported, as it was with the single LL pass. */
  @Test
  void trailingInputIsStillReported() {
    final Throwable refused = catchThrowable(() -> new Cypher25AntlrParser().parse("RETURN 1 AS x RETURN 2 AS y )"));

    assertThat(refused).isInstanceOf(CommandParsingException.class);
  }

  /** The word-like literals the grammar also reads as names keep parsing to a literal under SLL. */
  @Test
  void wordLikeLiteralsStillEvaluateAsLiterals() {
    final Cypher25AntlrParser parser = new Cypher25AntlrParser();

    assertThat(parser.parse("RETURN true AS t, false AS f, null AS n, CASE WHEN true THEN null ELSE false END AS c")).isNotNull();
  }
}
