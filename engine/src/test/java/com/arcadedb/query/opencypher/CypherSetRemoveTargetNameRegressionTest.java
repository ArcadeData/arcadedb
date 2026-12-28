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
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for how openCypher SET and REMOVE read the name of their target: backtick-quoted variables and
 * property keys (the same name as the bare spelling, and the only way to write a name that holds a dot) and chains of
 * property accessors, whose last accessor is the property written while the ones before it name the record.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherSetRemoveTargetNameRegressionTest {
  /**
   * Issue #13180: the property, dynamic property and map forms of {@code SET} kept the backticks on their target
   * variable, so {@code SET `n`.p = 1} was refused with {@code UndefinedVariable: Variable '`n`' not defined} and a
   * name that needs the backticks ({@code `v w`}) was silently not written. A backtick-quoted name is the same name as
   * the bare one: every form of SET and REMOVE must write the binding the unquoted spelling writes.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class SetBacktickedVariable extends TestHelper {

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

    // Regression: #13180
    @ParameterizedTest
    @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
    void propertyIsSet(final String variable) {
      create();

      update(variable, "SET " + variable + ".a = 1");

      assertThat(valueOf("n.a")).isEqualTo(1L);
      assertThat(valueOf("n.p")).as("the other properties stay").isEqualTo(10L);
    }

    // Regression: #13180
    @ParameterizedTest
    @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
    void quotedPropertyOfQuotedVariableIsSet(final String variable) {
      create();

      update(variable, "SET " + variable + ".`x y` = 4");

      assertThat(valueOf("n.`x y`")).isEqualTo(4L);
    }

    // Regression: #13180
    /** A parenthesized target is an expression, read by the expression builder. */
    @ParameterizedTest
    @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
    void parenthesizedVariableIsSet(final String variable) {
      create();

      update(variable, "SET (" + variable + ").a = 2");

      assertThat(valueOf("n.a")).isEqualTo(2L);
    }

    // Regression: #13180
    @ParameterizedTest
    @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
    void dynamicPropertyIsSet(final String variable) {
      create();

      update(variable, "SET " + variable + "['dyn'] = 3");

      assertThat(valueOf("n.dyn")).isEqualTo(3L);
      assertThat(valueOf("n.p")).isEqualTo(10L);
    }

    // Regression: #13180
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

    // Regression: #13180
    @ParameterizedTest
    @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
    void mapIsMergedIntoTheProperties(final String variable) {
      create();

      update(variable, "SET " + variable + " += {w: 8, q: 21}");

      assertThat(valueOf("n.w")).isEqualTo(8L);
      assertThat(valueOf("n.q")).isEqualTo(21L);
      assertThat(valueOf("n.p")).as("a merge keeps what the map does not name").isEqualTo(10L);
    }

    // Regression: #13180
    @ParameterizedTest
    @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
    void labelIsSet(final String variable) {
      create();

      update(variable, "SET " + variable + ":SetBacktickLabel");

      assertThat((Collection<?>) valueOf("labels(n)")).asList().contains("SetBacktickLabel");
    }

    // Regression: #13180
    @ParameterizedTest
    @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
    void severalItemsOfOneClauseAreSet(final String variable) {
      create();

      update(variable, "SET " + variable + ".a = 1, " + variable + " += {w: 8}, " + variable + "['dyn'] = 3");

      assertThat(valueOf("n.a")).isEqualTo(1L);
      assertThat(valueOf("n.w")).isEqualTo(8L);
      assertThat(valueOf("n.dyn")).isEqualTo(3L);
    }

    // Regression: #13180
    @ParameterizedTest
    @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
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

    // Regression: #13180
    @ParameterizedTest
    @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
    void propertyIsRemoved(final String variable) {
      create();

      update(variable, "REMOVE " + variable + ".p");

      assertThat(valueOf("n.p")).isNull();
      assertThat(valueOf("n.q")).isEqualTo(20L);
    }

    // Regression: #13180
    @ParameterizedTest
    @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
    void dynamicPropertyIsRemoved(final String variable) {
      create();

      update(variable, "REMOVE " + variable + "['p']");

      assertThat(valueOf("n.p")).isNull();
      assertThat(valueOf("n.q")).isEqualTo(20L);
    }

    // Regression: #13180
    @ParameterizedTest
    @ValueSource(strings = { PLAIN, QUOTED, WITH_SPACE, WITH_DOT, WITH_BACKTICK })
    void labelIsRemoved(final String variable) {
      create();
      update(variable, "SET " + variable + ":SetBacktickLabel");

      update(variable, "REMOVE " + variable + ":SetBacktickLabel");

      assertThat((Collection<?>) valueOf("labels(n)")).asList().doesNotContain("SetBacktickLabel");
    }

    // Regression: #13180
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

    // Regression: #13180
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

  /**
   * Issue #11839: {@code REMOVE n.`p`} kept the backticks in the variable and property names, so the property was not
   * removed, while the unquoted {@code REMOVE n.p} removed it. A backtick-quoted name is the same name as the bare one,
   * and it is the only way to write a name that holds a dot, so those are pinned here as well: a variable or a property
   * key such as {@code `a.b`} must not be split in the middle.
   */
  @Nested
  class RemoveBacktickedProperty extends TestHelper {

    /** The value {@code expression} answers for the one {@code RemoveBacktickRepro} node the test created. */
    private Object valueOf(final String expression) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:RemoveBacktickRepro) RETURN " + expression + " AS v")) {
        final Object value = rs.next().getProperty("v");
        assertThat(rs.hasNext()).isFalse();
        return value;
      }
    }

    private void create(final String properties) {
      database.transaction(() -> database.command("opencypher", "CREATE (n:RemoveBacktickRepro " + properties + ")").close());
    }

    private void remove(final String query) {
      database.transaction(() -> database.command("opencypher", query).close());
    }

    // Regression: #11839
    @Test
    void backtickedPropertyIsRemoved() {
      create("{p: 123, q: 7}");
      assertThat(valueOf("n.p")).isEqualTo(123);

      remove("MATCH (n:RemoveBacktickRepro) REMOVE n.`p`");

      assertThat(valueOf("n.p")).isNull();
      assertThat(valueOf("n.q")).as("only the named property goes").isEqualTo(7);
    }

    // Regression: #11839
    @Test
    void backtickedVariableIsRemoved() {
      create("{p: 123, q: 7}");

      remove("MATCH (`n`:RemoveBacktickRepro) REMOVE `n`.p");

      assertThat(valueOf("n.p")).isNull();
      assertThat(valueOf("n.q")).isEqualTo(7);
    }

    // Regression: #11839
    @Test
    void backtickedVariableAndPropertyAreRemoved() {
      create("{p: 123, q: 7}");

      remove("MATCH (`n`:RemoveBacktickRepro) REMOVE `n`.`p`");

      assertThat(valueOf("n.p")).isNull();
      assertThat(valueOf("n.q")).isEqualTo(7);
    }

    // Regression: #11839
    @Test
    void backtickedVariableWithDynamicKeyIsRemoved() {
      create("{p: 123, q: 7}");

      remove("MATCH (`n`:RemoveBacktickRepro) REMOVE `n`['p']");

      assertThat(valueOf("n.p")).isNull();
      assertThat(valueOf("n.q")).isEqualTo(7);
    }

    // Regression: #11839
    @Test
    void variableHoldingADotIsRemoved() {
      create("{p: 123, q: 7}");

      remove("MATCH (`a.b`:RemoveBacktickRepro) REMOVE `a.b`.p");

      assertThat(valueOf("n.p")).isNull();
      assertThat(valueOf("n.q")).isEqualTo(7);
    }

    // Regression: #11839
    @Test
    void propertyKeyHoldingADotIsRemoved() {
      create("{p: 123, `x.y`: 5}");
      assertThat(valueOf("n.`x.y`")).isEqualTo(5);

      remove("MATCH (n:RemoveBacktickRepro) REMOVE n.`x.y`");

      assertThat(valueOf("n.`x.y`")).isNull();
      assertThat(valueOf("n.p")).as("the neighbour of the dotted key stays").isEqualTo(123);
    }

    // Regression: #11839
    @Test
    void unquotedFormStaysTheControl() {
      create("{p: 123, q: 7}");

      remove("MATCH (n:RemoveBacktickRepro) REMOVE n.p");

      assertThat(valueOf("n.p")).isNull();
      assertThat(valueOf("n.q")).isEqualTo(7);
    }
  }

  /**
   * Regression tests for #13048: a SET target with more than one property accessor ({@code SET m.n.q = 7}) joined the
   * accessors into one property name and wrote it on the first variable. A map holding a node therefore received the
   * write instead of the node (silently dropped: no error, no change), and {@code SET n.a.b = 1} created a property named
   * {@code a.b}. The last accessor is the property written; the ones before it name the record, as in
   * {@code SET (m.n).q = 7}.
   * <p>
   * {@code REMOVE} joined the accessors the same way, so {@code REMOVE m.n.q} looked for a property {@code n.q} on
   * {@code m} and removed nothing: it reads its target as SET does.
   */
  @Nested
  class SetChainedProperty extends TestHelper {

    private void run(final String query) {
      database.transaction(() -> database.command("opencypher", query).close());
    }

    private Result single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next();
      }
    }

    private Object nodeProperty(final long id, final String property) {
      return single("MATCH (n:T {id: " + id + "}) RETURN n.`" + property + "` AS p").getProperty("p");
    }

    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE (:T {id: 1}), (:T {id: 2})").close();
    }

    // Regression: #13048
    @Test
    void aNodeHeldInAMapIsWritten() {
      run("MATCH (n:T {id: 1}) WITH {node: n} AS m SET m.node.q = 7");

      assertThat(nodeProperty(1, "q")).isEqualTo(7L);
      assertThat(nodeProperty(2, "q")).isNull();
    }

    // Regression: #13048
    @Test
    void aNodeNestedTwoMapsDeepIsWrittenAndReadBackThroughTheMap() {
      final Long[] read = new Long[2];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "MATCH (n:T {id: 1}) WITH n, {a: {b: n}} AS m SET m.a.b.q = 5 RETURN m.a.b.q AS q, n.q AS nq")) {
          final Result row = rs.next();
          read[0] = row.<Number>getProperty("q").longValue();
          read[1] = row.<Number>getProperty("nq").longValue();
        }
      });
      assertThat(read).containsExactly(5L, 5L);
      assertThat(nodeProperty(1, "q")).isEqualTo(5L);
    }

    // Regression: #13048
    @Test
    void theSameStatementWritesTheNodeOfEachRow() {
      run("MATCH (n:T) WITH {node: n, v: n.id * 10} AS m SET m.node.q = m.v");

      assertThat(nodeProperty(1, "q")).isEqualTo(10L);
      assertThat(nodeProperty(2, "q")).isEqualTo(20L);
    }

    // Regression: #13048
    @Test
    void aStatementRunTwiceWithDifferentParametersWritesEachTarget() {
      for (final long id : new long[] { 1, 2 })
        database.transaction(() -> database.command("opencypher",
            "MATCH (n:T {id: $id}) WITH {node: n} AS m SET m.node.q = $v", Map.of("id", id, "v", id * 100)).close());

      assertThat(nodeProperty(1, "q")).isEqualTo(100L);
      assertThat(nodeProperty(2, "q")).isEqualTo(200L);
    }

    // Regression: #13048
    @Test
    void twoItemsOnTheSameChainAreBothWritten() {
      run("MATCH (n:T {id: 1}) WITH {node: n} AS m SET m.node.q = 1, m.node.r = 2");

      assertThat(nodeProperty(1, "q")).isEqualTo(1L);
      assertThat(nodeProperty(1, "r")).isEqualTo(2L);
    }

    // Regression: #13048
    @Test
    void aRelationshipHeldInAMapIsWritten() {
      run("MATCH (a:T {id: 1}), (b:T {id: 2}) CREATE (a)-[:R {w: 1}]->(b)");
      run("MATCH ()-[r:R]->() WITH {rel: r} AS m SET m.rel.w = 9");

      assertThat(single("MATCH ()-[r:R]->() RETURN r.w AS w").<Number>getProperty("w").longValue()).isEqualTo(9L);
    }

    // Regression: #13048
    @Test
    void aNullTargetIsASkippedWrite() {
      run("OPTIONAL MATCH (n:T {id: 99}) WITH {node: n} AS m SET m.node.q = 1");

      assertThat(nodeProperty(1, "q")).isNull();
      assertThat(nodeProperty(2, "q")).isNull();
    }

    // Regression: #13048
    @Test
    void aMapTargetIsRefusedAndNothingIsWritten() {
      assertThatThrownBy(() -> run("MATCH (n:T {id: 1}) WITH n, {inner: {a: 1}} AS m SET n.p = 1, m.inner.q = 2"))
          .isInstanceOf(TypeMismatchException.class).hasMessageContaining("Node or Relationship");
      assertThat(nodeProperty(1, "p")).as("the clause is refused before any item is written").isNull();
    }

    // Regression: #13048
    @Test
    void aChainThroughANodePropertyThatIsNotARecordIsRefusedInsteadOfCreatingADottedProperty() {
      run("MATCH (n:T {id: 1}) SET n.a = 5");

      assertThatThrownBy(() -> run("MATCH (n:T {id: 1}) SET n.a.b = 1")).isInstanceOf(TypeMismatchException.class);
      final List<Object> keys = single("MATCH (n:T {id: 1}) RETURN keys(n) AS k").getProperty("k");
      assertThat(keys).doesNotContain("a.b");
    }

    // Regression: #13048
    @Test
    void aChainThroughAnAbsentPropertyIsASkippedWrite() {
      run("MATCH (n:T {id: 1}) SET n.absent.b = 1");

      final List<Object> keys = single("MATCH (n:T {id: 1}) RETURN keys(n) AS k").getProperty("k");
      assertThat(keys).doesNotContain("absent.b");
    }

    // Regression: #13048
    @Test
    void aBacktickedNameWithADotIsStillOneProperty() {
      run("MATCH (n:T {id: 1}) SET n.`a.b` = 1");

      assertThat(nodeProperty(1, "a.b")).isEqualTo(1L);
    }

    // Regression: #13048
    @Test
    void theParenthesisedFormStillWrites() {
      run("MATCH (n:T {id: 1}) WITH {node: n} AS m SET (m.node).q = 3");

      assertThat(nodeProperty(1, "q")).isEqualTo(3L);
    }

    // Regression: #13048
    @Test
    void removeReachesANodeHeldInAMap() {
      run("MATCH (n:T) SET n.q = 7");
      run("MATCH (n:T {id: 1}) WITH {node: n} AS m REMOVE m.node.q");

      assertThat(nodeProperty(1, "q")).isNull();
      assertThat(nodeProperty(2, "q")).isEqualTo(7L);
    }

    // Regression: #13048
    @Test
    void removeReachesANodeNestedTwoMapsDeepAndTheRowReadsItGone() {
      run("MATCH (n:T {id: 1}) SET n.q = 7");
      final Object[] read = new Object[] { "unread", "unread" };
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "MATCH (n:T {id: 1}) WITH n, {a: {b: n}} AS m REMOVE m.a.b.q RETURN m.a.b.q AS q, n.q AS nq")) {
          final Result row = rs.next();
          read[0] = row.getProperty("q");
          read[1] = row.getProperty("nq");
        }
      });
      assertThat(read).containsExactly(null, null);
      assertThat(nodeProperty(1, "q")).isNull();
    }

    // Regression: #13048
    @Test
    void removeReachesARelationshipHeldInAMap() {
      run("MATCH (a:T {id: 1}), (b:T {id: 2}) CREATE (a)-[:R {w: 1, keep: 2}]->(b)");
      run("MATCH ()-[r:R]->() WITH {rel: r} AS m REMOVE m.rel.w");

      final Result row = single("MATCH ()-[r:R]->() RETURN r.w AS w, r.keep AS keep");
      assertThat(row.<Object>getProperty("w")).isNull();
      assertThat(row.<Number>getProperty("keep").longValue()).isEqualTo(2L);
    }

    // Regression: #13048
    @Test
    void removeWithANullTargetIsSkipped() {
      run("MATCH (n:T) SET n.q = 7");
      run("OPTIONAL MATCH (n:T {id: 99}) WITH {node: n} AS m REMOVE m.node.q");

      assertThat(nodeProperty(1, "q")).isEqualTo(7L);
      assertThat(nodeProperty(2, "q")).isEqualTo(7L);
    }

    // Regression: #13048
    @Test
    void removeWithAMapTargetIsRefusedAndNothingIsRemoved() {
      run("MATCH (n:T {id: 1}) SET n.p = 1");

      assertThatThrownBy(() -> run("MATCH (n:T {id: 1}) WITH n, {inner: {a: 1}} AS m REMOVE n.p, m.inner.q"))
          .isInstanceOf(TypeMismatchException.class).hasMessageContaining("Node or Relationship");
      assertThat(nodeProperty(1, "p")).as("the clause is refused before any item is removed").isEqualTo(1L);
    }

    // Regression: #13048
    @Test
    void removeThroughANodePropertyThatIsNotARecordIsRefusedAndLeavesADottedPropertyAlone() {
      run("MATCH (n:T {id: 1}) SET n.a = 5, n.`a.b` = 1");

      assertThatThrownBy(() -> run("MATCH (n:T {id: 1}) REMOVE n.a.b")).isInstanceOf(TypeMismatchException.class);
      assertThat(nodeProperty(1, "a.b")).isEqualTo(1L);
      assertThat(nodeProperty(1, "a")).isEqualTo(5L);
    }

    // Regression: #13048
    @Test
    void removeThroughAnAbsentPropertyIsSkippedAndLeavesADottedPropertyAlone() {
      run("MATCH (n:T {id: 1}) SET n.`absent.b` = 1");
      run("MATCH (n:T {id: 1}) REMOVE n.absent.b");

      assertThat(nodeProperty(1, "absent.b")).isEqualTo(1L);
    }

    // Regression: #13048
    @Test
    void removeOfABacktickedNameWithADotIsStillOneProperty() {
      run("MATCH (n:T {id: 1}) SET n.`a.b` = 1");
      run("MATCH (n:T {id: 1}) REMOVE n.`a.b`");

      final List<Object> keys = single("MATCH (n:T {id: 1}) RETURN keys(n) AS k").getProperty("k");
      assertThat(keys).doesNotContain("a.b");
    }

    // Regression: #13048
    @Test
    void setThenRemoveOnAnEmbeddedDocumentWriteTheSameField() {
      database.transaction(() -> {
        database.getSchema().createDocumentType("Address").createProperty("city", Type.STRING);
        database.getSchema().createVertexType("Person").createProperty("home", Type.EMBEDDED, "Address");
        final MutableVertex person = database.newVertex("Person").set("name", "Cy");
        person.newEmbeddedDocument("Address", "home").set("city", "Delft").set("zip", "2611");
        person.save();
      });

      run("MATCH (p:Person) SET p.home.city = 'Gouda'");

      Result row = single("MATCH (p:Person) RETURN p.home.city AS city, keys(p) AS k");
      assertThat(row.<String>getProperty("city")).isEqualTo("Gouda");
      assertThat(row.<List<Object>>getProperty("k")).doesNotContain("home.city");

      run("MATCH (p:Person) REMOVE p.home.city");

      row = single("MATCH (p:Person) RETURN p.home.city AS city, p.home.zip AS zip");
      assertThat(row.<Object>getProperty("city")).as("the field SET wrote is the field REMOVE removes").isNull();
      assertThat(row.<String>getProperty("zip")).isEqualTo("2611");
    }
  }

  // Regression: #14510
  /**
   * Issue #14510: {@code SET n[key] = v} with a key that is not a string stored a property named after {@code key.toString()}, and
   * {@code REMOVE n[key]} ignored it. Neo4j refuses both: a property key must be given as a string.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class DynamicPropertyKeyNotString extends TestHelper {
    @BeforeEach
    void createNode() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {k: 1})"));
    }

    @Test
    void setRefusesAKeyThatIsNotAString() {
      for (final String key : new String[] { "3", "true", "[1, 2]", "1.5" }) {
        final String query = "MATCH (n:A) WITH n, " + key + " AS key SET n[key] = 5";
        assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", query))).as(query)//
            .isInstanceOf(TypeMismatchException.class)//
            .hasMessageContaining("property key must be given as String");
      }
      assertThat(propertyNames()).containsExactly("k");
    }

    @Test
    void mergeOnMatchSetRefusesAKeyThatIsNotAString() {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MERGE (n:A {k: 1}) ON MATCH SET n[3] = 5")))//
          .isInstanceOf(TypeMismatchException.class);
      assertThat(propertyNames()).containsExactly("k");
    }

    @Test
    void removeRefusesAKeyThatIsNotAString() {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (n:A) REMOVE n[3]")))//
          .isInstanceOf(TypeMismatchException.class);
    }

    @Test
    void aStringOrNullKeyIsStillAccepted() {
      database.transaction(() -> database.command("opencypher", "MATCH (n:A) WITH n, 'm' AS key SET n[key] = 5"));
      database.transaction(() -> database.command("opencypher", "MATCH (n:A) WITH n, null AS key REMOVE n[key]"));
      assertThat(propertyNames()).containsExactlyInAnyOrder("k", "m");
      database.transaction(() -> database.command("opencypher", "MATCH (n:A) WITH n, 'm' AS key REMOVE n[key]"));
      assertThat(propertyNames()).containsExactly("k");
    }

    private Set<String> propertyNames() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) RETURN properties(n) AS p")) {
        return rs.next().<Map<String, Object>>getProperty("p").keySet();
      }
    }
  }
}
