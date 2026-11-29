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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13180: the property, dynamic property and map forms of {@code SET} kept the backticks on their target
 * variable, so {@code SET `n`.p = 1} was refused with {@code UndefinedVariable: Variable '`n`' not defined} and a
 * name that needs the backticks ({@code `v w`}) was silently not written. A backtick-quoted name is the same name as
 * the bare one: every form of SET and REMOVE must write the binding the unquoted spelling writes.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherSetBacktickedVariableIssue13180Test extends TestHelper {

  /** The spellings of the target variable: the bare control, a quoted plain name, and names only backticks can write. */
  private static final String PLAIN          = "n";
  private static final String QUOTED         = "`n`";
  private static final String WITH_SPACE     = "`v w`";
  private static final String WITH_DOT       = "`a.b`";
  private static final String WITH_BACKTICK  = "`a``b`";

  /**
   * The value {@code expression} answers for the one {@code SetBacktickRepro} node the test created. An integer is
   * answered as a long whatever width it was stored with: the test is about which binding is written, not about the type.
   */
  private Object valueOf(final String expression) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:SetBacktickRepro) RETURN " + expression + " AS v")) {
      final Object value = rs.next().getProperty("v");
      assertThat(rs.hasNext()).isFalse();
      return value instanceof Number number ? number.longValue() : value;
    }
  }

  private void create() {
    database.transaction(() -> database.command("opencypher", "CREATE (n:SetBacktickRepro {id: 1, p: 10, q: 20})").close());
  }

  /** Runs {@code MATCH (<variable>:SetBacktickRepro) <clause>}. */
  private void update(final String variable, final String clause) {
    database.transaction(
        () -> database.command("opencypher", "MATCH (" + variable + ":SetBacktickRepro {id: 1}) " + clause).close());
  }

  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
  void propertyIsSet(final String variable) {
    create();

    update(variable, "SET " + variable + ".a = 1");

    assertThat(valueOf("n.a")).isEqualTo(1L);
    assertThat(valueOf("n.p")).as("the other properties stay").isEqualTo(10L);
  }

  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
  void quotedPropertyOfQuotedVariableIsSet(final String variable) {
    create();

    update(variable, "SET " + variable + ".`x y` = 4");

    assertThat(valueOf("n.`x y`")).isEqualTo(4L);
  }

  /**
   * A parenthesized target is an expression, read by the expression builder. {@code WITH_DOT} is left out: the builder's
   * text fallback splits a quoted name at its dot in every read position, which is not specific to SET (issue #13751).
   */
  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_BACKTICK })
  void parenthesizedVariableIsSet(final String variable) {
    create();

    update(variable, "SET (" + variable + ").a = 2");

    assertThat(valueOf("n.a")).isEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
  void dynamicPropertyIsSet(final String variable) {
    create();

    update(variable, "SET " + variable + "['dyn'] = 3");

    assertThat(valueOf("n.dyn")).isEqualTo(3L);
    assertThat(valueOf("n.p")).isEqualTo(10L);
  }

  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
  void mapReplacesTheProperties(final String variable) {
    create();

    update(variable, "SET " + variable + " = {id: 1, z: 5}");

    assertThat(valueOf("n.z")).isEqualTo(5L);
    assertThat(valueOf("n.id")).isEqualTo(1L);
    assertThat(valueOf("n.p")).as("a replace drops what the map does not name").isNull();
    assertThat(valueOf("n.q")).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
  void mapIsMergedIntoTheProperties(final String variable) {
    create();

    update(variable, "SET " + variable + " += {w: 8, q: 21}");

    assertThat(valueOf("n.w")).isEqualTo(8L);
    assertThat(valueOf("n.q")).isEqualTo(21L);
    assertThat(valueOf("n.p")).as("a merge keeps what the map does not name").isEqualTo(10L);
  }

  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
  void labelIsSet(final String variable) {
    create();

    update(variable, "SET " + variable + ":SetBacktickLabel");

    assertThat((Collection<?>) valueOf("labels(n)")).asList().contains("SetBacktickLabel");
  }

  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
  void severalItemsOfOneClauseAreSet(final String variable) {
    create();

    update(variable, "SET " + variable + ".a = 1, " + variable + " += {w: 8}, " + variable + "['dyn'] = 3");

    assertThat(valueOf("n.a")).isEqualTo(1L);
    assertThat(valueOf("n.w")).isEqualTo(8L);
    assertThat(valueOf("n.dyn")).isEqualTo(3L);
  }

  /** {@code WITH_DOT} is left out for the reason given on {@link #parenthesizedVariableIsSet}: the RETURN reads the name. */
  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_BACKTICK })
  void theWrittenValueIsVisibleToTheSameQuery(final String variable) {
    create();

    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (" + variable + ":SetBacktickRepro {id: 1}) SET " + variable + ".a = 6 RETURN " + variable + ".a AS v")) {
        assertThat(rs.next().<Number>getProperty("v").longValue()).isEqualTo(6L);
      }
    });
    assertThat(valueOf("n.a")).isEqualTo(6L);
  }

  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
  void propertyIsRemoved(final String variable) {
    create();

    update(variable, "REMOVE " + variable + ".p");

    assertThat(valueOf("n.p")).isNull();
    assertThat(valueOf("n.q")).isEqualTo(20L);
  }

  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
  void dynamicPropertyIsRemoved(final String variable) {
    create();

    update(variable, "REMOVE " + variable + "['p']");

    assertThat(valueOf("n.p")).isNull();
    assertThat(valueOf("n.q")).isEqualTo(20L);
  }

  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
  void labelIsRemoved(final String variable) {
    create();
    update(variable, "SET " + variable + ":SetBacktickLabel");

    update(variable, "REMOVE " + variable + ":SetBacktickLabel");

    assertThat((Collection<?>) valueOf("labels(n)")).asList().doesNotContain("SetBacktickLabel");
  }

  @ParameterizedTest
  @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
  void relationshipPropertyIsSet(final String variable) {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:SetBacktickRepro {id: 1})-[:SetBacktickRel {w: 1}]->(:SetBacktickRepro {id: 2})").close());

    database.transaction(() -> database.command("opencypher",
        "MATCH ()-[" + variable + ":SetBacktickRel]->() SET " + variable + ".w = 2, " + variable + " += {x: 3}, " + variable
            + "['y'] = 4").close());

    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:SetBacktickRel]->() RETURN r.w AS w, r.x AS x, r.y AS y")) {
      final var row = rs.next();
      assertThat(row.<Number>getProperty("w").longValue()).isEqualTo(2L);
      assertThat(row.<Number>getProperty("x").longValue()).isEqualTo(3L);
      assertThat(row.<Number>getProperty("y").longValue()).isEqualTo(4L);
    }
  }

  /** A quoted name is only another spelling: one that is not bound is still refused, as the bare name is. */
  @ParameterizedTest
  @ValueSource(strings = { "SET m.a = 1", "SET `m`.a = 1", "SET `m`['a'] = 1", "SET `m` = {a: 1}", "SET `m` += {a: 1}" })
  void aQuotedNameThatIsNotInScopeIsStillRefused(final String clause) {
    create();

    assertThatThrownBy(() -> update(PLAIN, clause)).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("UndefinedVariable").hasMessageContaining("'m'");

    assertThat(valueOf("n.a")).isNull();
    assertThat(valueOf("n.p")).isEqualTo(10L);
  }
}
