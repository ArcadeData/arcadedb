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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The {@code =~} operator must not coerce a non-string operand to text: a number or a boolean matches no pattern, so
 * the match is unknown (null), the way Neo4j answers it and the way {@code STARTS WITH}, {@code ENDS WITH} and
 * {@code CONTAINS} answer it.
 */
class CypherRegexNonStringOperandTest extends TestHelper {

  @BeforeEach
  void seed() {
    database.command("opencypher", "CREATE (:IssueRegexNonString {id: 1, num: 42, flt: 4.5, flag: true, txt: 'abc'})");
  }

  @Test
  void aStringOperandStillMatches() {
    assertThat(value("MATCH (n:IssueRegexNonString) RETURN n.txt =~ 'a.*' AS v")).isEqualTo(true);
    assertThat(value("MATCH (n:IssueRegexNonString) RETURN n.txt =~ 'z.*' AS v")).isEqualTo(false);
  }

  @Test
  void aNumberOperandIsUnknown() {
    assertThat(value("MATCH (n:IssueRegexNonString) RETURN n.num =~ '4.*' AS v")).isNull();
    assertThat(value("MATCH (n:IssueRegexNonString) RETURN n.flt =~ '4.*' AS v")).isNull();
  }

  @Test
  void aBooleanOperandIsUnknown() {
    assertThat(value("MATCH (n:IssueRegexNonString) RETURN n.flag =~ 't.*' AS v")).isNull();
  }

  @Test
  void aNullOperandIsUnknown() {
    assertThat(value("MATCH (n:IssueRegexNonString) WHERE n.missing IS NULL RETURN n.missing =~ 'a.*' AS v")).isNull();
  }

  /**
   * A regular expression must not match a row that Neo4j does not match: the row with the number is not selected.
   */
  @Test
  void aNonStringRowIsNotMatchedByAPattern() {
    try (final ResultSet rs = database.command("opencypher",
        "MATCH (n:IssueRegexNonString) WHERE n.num =~ '4.*' RETURN count(n) AS c")) {
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
    }
  }

  /**
   * The pattern must be a string too: a non-string pattern matches nothing.
   */
  @Test
  void aNonStringPatternIsUnknown() {
    assertThat(value("MATCH (n:IssueRegexNonString) RETURN n.txt =~ n.num AS v")).isNull();
  }

  private Object value(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      if (!rs.hasNext())
        return null;
      return rs.next().getProperty("v");
    }
  }
}
