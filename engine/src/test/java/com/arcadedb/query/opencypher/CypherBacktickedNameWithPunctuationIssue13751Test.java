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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13751: a backtick-quoted name is ONE identifier whatever it holds, as in Neo4j. The expression builder's text
 * fallback split it at a dot ({@code `a.b`.p} read as variable {@code `a} and property {@code b`.p}) and looked inside
 * it for comparison operators, a function-call shape and argument commas, so a bound variable whose quoted name holds
 * one of those characters could be written but not read.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherBacktickedNameWithPunctuationIssue13751Test extends TestHelper {

  @BeforeEach
  void create() {
    database.transaction(() -> database.command("opencypher", "CREATE (:BacktickPunct {id: 1, p: 10, `p.q`: 7, `r=s`: 8})").close());
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).as(query).isTrue();
      final Result row = rs.next();
      assertThat(rs.hasNext()).as(query).isFalse();
      final Object value = row.getProperty("v");
      return value instanceof Number number ? number.longValue() : value;
    }
  }

  @ParameterizedTest
  @ValueSource(strings = { "`a.b`", "`a.b.c`", "`a=b`", "`a<b`", "`a<>b`", "`a(b)`", "`f(x)`", "`a,b`", "`a``.b`", "`.a`", "`a.`" })
  void propertyOfTheVariableIsRead(final String variable) {
    assertThat(single("MATCH (" + variable + ":BacktickPunct) RETURN " + variable + ".p AS v")).isEqualTo(10L);
  }

  @ParameterizedTest
  @ValueSource(strings = { "`a.b`", "`a=b`", "`a(b)`", "`f(x)`", "`a,b`", "`a``.b`" })
  void theBareVariableIsRead(final String variable) {
    assertThat(single("MATCH (" + variable + ":BacktickPunct) WITH " + variable + " AS m RETURN m.id AS v")).isEqualTo(1L);
    assertThat(single("MATCH (" + variable + ":BacktickPunct) RETURN id(" + variable + ") IS NOT NULL AS v")).isEqualTo(true);
  }

  @ParameterizedTest
  @ValueSource(strings = { "`a.b`", "`a=b`", "`a<b`", "`a(b)`", "`a,b`" })
  void theVariableIsReadInAFilterAndAFunction(final String variable) {
    assertThat(single("MATCH (" + variable + ":BacktickPunct) WHERE " + variable + ".p = 10 RETURN " + variable + ".id AS v")).isEqualTo(1L);
    assertThat(single("MATCH (" + variable + ":BacktickPunct) RETURN coalesce(" + variable + ".p, 0) AS v")).isEqualTo(10L);
    assertThat(single("MATCH (" + variable + ":BacktickPunct) RETURN toString(" + variable + ".p) AS v")).isEqualTo("10");
  }

  @ParameterizedTest
  @ValueSource(strings = { "`a.b`", "`a=b`", "`a(b)`", "`a,b`" })
  void parenthesizedTargetIsSet(final String variable) {
    database.transaction(() -> database.command("opencypher", "MATCH (" + variable + ":BacktickPunct) SET (" + variable + ").p = 2").close());

    assertThat(single("MATCH (n:BacktickPunct) RETURN n.p AS v")).isEqualTo(2L);
  }

  @Test
  void aQuotedPropertyNameWithPunctuationIsRead() {
    assertThat(single("MATCH (n:BacktickPunct) RETURN n.`p.q` AS v")).isEqualTo(7L);
    assertThat(single("MATCH (n:BacktickPunct) RETURN n.`r=s` AS v")).isEqualTo(8L);
    assertThat(single("MATCH (`a.b`:BacktickPunct) RETURN `a.b`.`p.q` AS v")).isEqualTo(7L);
  }
}
