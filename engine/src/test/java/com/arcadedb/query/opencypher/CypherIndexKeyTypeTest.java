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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for an index whose keys are not of the type the value compared with them is: a numeric range over text keys
 * of undeclared properties, booleans and mixed integers and floats under an index created before the data, a string bound on a
 * numeric index, and a RID spelled as text against a numeric key. Every query answers as it does without the index.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue
 * number above each test: their fixtures differ.
 */
class CypherIndexKeyTypeTest {
  /**
   * Regression tests for #13849: a range on the leading property of a COMPOSITE index over properties the schema does not declare
   * was pushed into the index as it is, and answered by the lexicographic order of the keys. An index over an undeclared property
   * keys it as text, so a number is held as its decimal text: {@code 10} sorts before {@code 5}, {@code 100} before {@code 25}. A
   * single-property index drops a numeric bound from such a key (issue #5225) and lets the filter answer; the check read the key
   * type of a single-column index only, so a composite one was never asked.
   */
  @Nested
  class CompositeIndexRangeUndeclaredKey extends TestHelper {
    /** Numbers whose decimal text orders differently from the numbers: 10 < 2 and -3 < 2.5 < 7 < 10 as texts. */
    private static final double[] LEVELS = { 2, 10, 100, 7, 25, -3, 2.5 };

    @Override
    protected void beginTest() {
      // no property is declared: the keys of all three indexes are text
      database.command("opencypher", "CREATE INDEX FOR (n:Composite) ON (n.level, n.zone)");
      database.command("opencypher", "CREATE INDEX FOR (n:Single) ON (n.level)");
      database.command("opencypher", "CREATE INDEX FOR (n:Composite3) ON (n.level, n.zone, n.tag)");
      // declared INTEGER keys: the numeric order, which the range must still be pushed into
      database.command("sql", "CREATE VERTEX TYPE Typed");
      database.command("sql", "CREATE PROPERTY Typed.level INTEGER");
      database.command("sql", "CREATE PROPERTY Typed.zone STRING");
      database.command("sql", "CREATE INDEX ON Typed (level, zone) NOTUNIQUE");
      database.transaction(() -> {
        for (final String label : List.of("Composite", "Composite3", "Single", "Plain"))
          for (final double level : LEVELS)
            database.command("opencypher", "CREATE (:" + label + " {level: $level, zone: 'z', tag: 't'})",
                Map.of("level", level == Math.rint(level) ? (Object) (long) level : (Object) level));
        for (final double level : LEVELS)
          if (level == Math.rint(level))
            database.command("opencypher", "CREATE (:Typed {level: $level, zone: 'z'})", Map.of("level", (int) level));
      });
    }

    // Regression: #13849
    @Test
    void aLowerBoundIsTheNumericOne() {
      assertOnEveryLabel("n.level > 5", 7, 10, 25, 100);
      assertOnEveryLabel("n.level >= 7", 7, 10, 25, 100);
      assertOnEveryLabel("5 < n.level", 7, 10, 25, 100);
    }

    // Regression: #13849
    @Test
    void anUpperBoundIsTheNumericOne() {
      assertOnEveryLabel("n.level < 50", -3, 2, 2.5, 7, 10, 25);
      assertOnEveryLabel("n.level <= 25", -3, 2, 2.5, 7, 10, 25);
      assertOnEveryLabel("50 > n.level", -3, 2, 2.5, 7, 10, 25);
    }

    // Regression: #13849
    @Test
    void bothBoundsAreTheNumericOnes() {
      assertOnEveryLabel("n.level > 5 AND n.level < 50", 7, 10, 25);
      assertOnEveryLabel("n.level >= 2 AND n.level <= 10", 2, 2.5, 7, 10);
    }

    // Regression: #13849
    @Test
    void aBoundBeyondTheIntegerRangeKeepsEveryRow() {
      assertOnEveryLabel("n.level <= 2147483648", -3, 2, 2.5, 7, 10, 25, 100);
      assertOnEveryLabel("n.level < 1.0E10", -3, 2, 2.5, 7, 10, 25, 100);
      assertOnEveryLabel("n.level > -2147483649", -3, 2, 2.5, 7, 10, 25, 100);
    }

    // Regression: #13849
    @Test
    void aRangeNextToAnEqualityOnAnotherColumn() {
      assertOnEveryLabel("n.level > 5 AND n.zone = 'z'", 7, 10, 25, 100);
      assertOnEveryLabel("n.level < 50 AND n.zone = 'z' AND n.tag = 't'", -3, 2, 2.5, 7, 10, 25);
    }

    // Regression: #13849
    @Test
    void aBoundGivenAsAParameter() {
      for (final String label : List.of("Composite", "Composite3", "Single", "Plain"))
        assertThat(levels("MATCH (n:" + label + ") WHERE n.level > $low AND n.level < $high RETURN n.level AS level", Map.of("low", 5, "high", 50)))
            .as(label).containsExactlyInAnyOrder(7.0, 10.0, 25.0);
    }

    // Regression: #13849
    @Test
    void aCountOfARange() {
      for (final String label : List.of("Composite", "Composite3", "Single", "Plain"))
        try (final ResultSet rs = database.query("opencypher", "MATCH (n:" + label + ") WHERE n.level > 5 RETURN count(*) AS c")) {
          assertThat(((Number) rs.next().getProperty("c")).longValue()).as(label).isEqualTo(4L);
        }
    }

    // Regression: #13849
    @Test
    void aRangeWithTheOrderOfItsRows() {
      for (final String label : List.of("Composite", "Composite3", "Single", "Plain"))
        assertThat(levels("MATCH (n:" + label + ") WHERE n.level >= 2 RETURN n.level AS level ORDER BY n.level DESC LIMIT 3", Map.of()))
            .as(label).containsExactly(100.0, 25.0, 10.0);
    }

    // Regression: #13849
    @Test
    void aStringBoundIsStillPushedIntoATextKey() {
      // a range of text on text keys has nothing to give up: it still goes to the index, and answers the same
      database.command("opencypher", "CREATE INDEX FOR (n:Word) ON (n.text, n.zone)");
      database.transaction(() -> {
        for (final String text : List.of("apple", "banana", "cherry", "date"))
          database.command("opencypher", "CREATE (:Word {text: $text, zone: 'z'})", Map.of("text", text));
      });
      final List<String> got = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Word) WHERE n.text > 'b' AND n.text < 'd' RETURN n.text AS text ORDER BY text")) {
        while (rs.hasNext())
          got.add(rs.next().getProperty("text"));
      }
      assertThat(got).containsExactly("banana", "cherry");
    }

    // Regression: #13849
    @Test
    void aDeclaredIntegerCompositeKeyStillSeeksTheRange() {
      final String query = "MATCH (n:Typed) WHERE n.level > 5 AND n.level < 50 RETURN n.level AS level ORDER BY level";
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("NodeIndexRangeScan");
      }
      assertThat(levels(query, Map.of())).containsExactly(7.0, 10.0, 25.0);
    }

    // Regression: #13849
    @Test
    void anIntegerBoundBeyondWhatADoubleKeyHoldsIsLeftToTheFilter() {
      // 2^53 + 1 is not a double: a bound the index would round onto 2^53 answers for another bound than the exact comparison
      database.command("sql", "CREATE VERTEX TYPE Wide");
      database.command("sql", "CREATE PROPERTY Wide.level DOUBLE");
      database.command("sql", "CREATE PROPERTY Wide.zone STRING");
      database.command("sql", "CREATE INDEX ON Wide (level, zone) NOTUNIQUE");
      database.transaction(() -> {
        for (final double level : new double[] { 9007199254740992.0, 9007199254740994.0, 1.0 })
          database.command("opencypher", "CREATE (:Wide {level: $level, zone: 'z'})", Map.of("level", level));
      });
      assertThat(levels("MATCH (n:Wide) WHERE n.level > 9007199254740993 RETURN n.level AS level", Map.of())).containsExactly(9007199254740994.0);
      assertThat(levels("MATCH (n:Wide) WHERE n.level < 9007199254740993 RETURN n.level AS level ORDER BY level", Map.of()))
          .containsExactly(1.0, 9007199254740992.0);
    }

    private void assertOnEveryLabel(final String predicate, final double... expected) {
      for (final String label : List.of("Composite", "Composite3", "Single", "Plain")) {
        final List<Double> got = levels("MATCH (n:" + label + ") WHERE " + predicate + " RETURN n.level AS level", Map.of());
        got.sort(null);
        assertThat(got).as("%s WHERE %s", label, predicate).containsExactlyElementsOf(boxed(expected));
      }
    }

    private List<Double> levels(final String query, final Map<String, Object> parameters) {
      final List<Double> got = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, parameters)) {
        while (rs.hasNext())
          got.add(((Number) rs.next().getProperty("level")).doubleValue());
      }
      return got;
    }

    private static List<Double> boxed(final double... values) {
      final List<Double> boxed = new ArrayList<>();
      for (final double value : values)
        boxed.add(value);
      return boxed;
    }
  }

  /**
   * Regression test for #11587: a Cypher {@code CREATE INDEX} on a property no record has yet gives the index the key type
   * STRING without declaring the property, and the index stores a boolean under its text. A join on that property planned
   * as {@code IndexNestedLoopJoin} dropped every left row whose key was a boolean, so
   * {@code MATCH (a:A), (b:B) WHERE b.flag = a.flag} returned no row where the label scan finds them. A schemaless text
   * {@code 'true'} still differs from the boolean {@code true}: each answer is checked against the same question asked
   * without the index.
   */
  @Nested
  class IndexJoinBooleanKey extends TestHelper {

    private static final String[] QUERIES = {
        "MATCH (a:A), (b:B) WHERE b.flag = a.flag RETURN count(*) AS c",
        "MATCH (a:A) MATCH (b:B {flag: a.flag}) RETURN count(*) AS c",
        "MATCH (a:A), (b:B) WHERE b.flag = a.flag AND a.flag = true RETURN count(*) AS c" };

    private static final long[] EXPECTED = { 4L, 4L, 2L };

    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE INDEX FOR (n:B) ON (n.flag)");
      database.transaction(() -> database.command("opencypher",
          "CREATE (:A {flag: true}), (:A {flag: false}), (:A {flag: 'true'}), "
              + "(:B {flag: true}), (:B {flag: false}), (:B {flag: true}), (:B {flag: 'true'})"));
    }

    // Regression: #11587
    @Test
    void booleanKeysJoinThroughTheIndex() {
      for (int i = 0; i < QUERIES.length; i++) {
        assertThat(plan(QUERIES[i])).as(QUERIES[i]).contains("IndexNestedLoopJoin");
        assertThat(count(QUERIES[i])).as(QUERIES[i]).isEqualTo(EXPECTED[i]);
      }
    }

    // Regression: #11587
    @Test
    void sameAnswersWithoutTheIndex() {
      database.command("sql", "DROP INDEX `B[flag]`");
      for (int i = 0; i < QUERIES.length; i++) {
        assertThat(plan(QUERIES[i])).as(QUERIES[i]).doesNotContain("IndexNestedLoopJoin");
        assertThat(count(QUERIES[i])).as(QUERIES[i]).isEqualTo(EXPECTED[i]);
      }
    }

    // Regression: #11587
    @Test
    void booleanKeyJoinsThroughThePrefixOfACompositeIndex() {
      database.command("opencypher", "CREATE INDEX FOR (n:D) ON (n.flag, n.other)");
      database.transaction(() -> database.command("opencypher",
          "CREATE (:C {flag: true}), (:C {flag: false}), (:C {flag: 'true'}), "
              + "(:D {flag: true, other: 1}), (:D {flag: false, other: 2}), (:D {flag: true, other: 3}), (:D {flag: 'true', other: 4})"));
      final String query = "MATCH (a:C), (b:D) WHERE b.flag = a.flag RETURN count(*) AS c";
      assertThat(plan(query)).as(query).contains("IndexNestedLoopJoin");
      assertThat(count(query)).as(query).isEqualTo(4L);

      database.command("sql", "DROP INDEX `D[flag,other]`");
      assertThat(plan(query)).as(query).doesNotContain("IndexNestedLoopJoin");
      assertThat(count(query)).as(query).isEqualTo(4L);
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private String plan(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Issues #8999 and #8993: an index on a Cypher property that holds both integers and floats, or that is created before any
   * record has the property, must not change any answer (openCypher compares {@code 3 = 3.0} as true and orders numbers by value).
   * Neo4j returns the same rows with and without an index.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class IndexMixedNumeric {
    private static final String[] RANGE_QUERIES = {
        "MATCH (n:A) WHERE n.x > 2.2 RETURN n.id AS id ORDER BY id",
        "MATCH (n:A) WHERE n.x < 2.7 RETURN n.id AS id ORDER BY id",
        "MATCH (n:A) WHERE n.x > 2 AND n.x < 3 RETURN n.id AS id ORDER BY id",
        "MATCH (n:A) WHERE n.x >= 2.5 RETURN n.id AS id ORDER BY id" };

    private static final String[] EQUALITY_QUERIES = {
        "MATCH (n:A {x: 3}) RETURN n.id AS id ORDER BY id",
        "MATCH (n:A) WHERE n.x = 3 RETURN n.id AS id ORDER BY id",
        "MATCH (n:A) WHERE n.x IN [3] RETURN n.id AS id ORDER BY id",
        "MATCH (n:A) WHERE n.x = 7.0 RETURN n.id AS id ORDER BY id" };

    private Database database;

    @BeforeEach
    void setup() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/CypherIndexKeyTypeTest-mixedNumeric");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void teardown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    // Regression: #8999
    @Test
    void rangeOverIntegersAndFloatsIndexedAfterTheData() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, x: 3}), (:A {id: 2, x: 2.5}), (:A {id: 3, x: 2})"));
      final List<List<String>> without = run(RANGE_QUERIES);
      assertThat(without.get(0)).containsExactly("1", "2");
      assertThat(without.get(1)).containsExactly("2", "3");
      assertThat(without.get(2)).containsExactly("2");

      database.command("opencypher", "CREATE INDEX FOR (n:A) ON (n.x)");
      assertThat(run(RANGE_QUERIES)).isEqualTo(without);
      // the record still holds the float it was written with
      assertThat(run("MATCH (n:A) WHERE n.id = 2 RETURN n.x AS x")).containsExactly("2.5");
    }

    // Regression: #8999
    @Test
    void equalityOverIntegersAndFloatsIndexedBeforeTheData() {
      database.command("opencypher", "CREATE INDEX FOR (n:A) ON (n.x)");
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, x: 3.0}), (:A {id: 2, x: 7})"));

      for (final String q : EQUALITY_QUERIES)
        assertThat(run(q)).as(q).hasSize(1);
      assertThat(run(EQUALITY_QUERIES[0])).containsExactly("1");
      assertThat(run(EQUALITY_QUERIES[3])).containsExactly("2");
      assertThat(run("MERGE (n:A {x: 3}) ON CREATE SET n.id = 99 RETURN n.id AS id")).containsExactly("1");
      assertThat(run("MATCH (n:A) RETURN count(n) AS c")).containsExactly("2");
    }

    // Regression: #8999
    @Test
    void rangeOverNumbersIndexedBeforeTheData() {
      database.command("opencypher", "CREATE INDEX FOR (n:A) ON (n.x)");
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, x: 3}), (:A {id: 2, x: 2.5}), (:A {id: 3, x: 2}), (:A {id: 4, x: 10})"));
      assertThat(run("MATCH (n:A) WHERE n.x > 2.2 RETURN n.id AS id ORDER BY id")).containsExactly("1", "2", "4");
      assertThat(run("MATCH (n:A) WHERE n.x < 2.7 RETURN n.id AS id ORDER BY id")).containsExactly("2", "3");
      assertThat(run("MATCH (n:A) WHERE n.x > 9 RETURN n.id AS id ORDER BY id")).containsExactly("4");
    }

    // Regression: #8999
    @Test
    void stringsStayStringsWhenTheIndexIsCreatedFirst() {
      database.command("opencypher", "CREATE INDEX FOR (n:A) ON (n.x)");
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, x: 'abc'}), (:A {id: 2, x: 3})"));
      assertThat(run("MATCH (n:A) WHERE n.x = 'abc' RETURN n.id AS id")).containsExactly("1");
      assertThat(run("MATCH (n:A) WHERE n.x = 3 RETURN n.id AS id")).containsExactly("2");
      // Cypher: 3 = '3' is false
      assertThat(run("MATCH (n:A) WHERE n.x = '3' RETURN n.id AS id")).isEmpty();
    }

    // Regression: #8999
    @Test
    void indexOverIntegersAndStringsIsBuiltWithoutDeclaringAType() {
      database.transaction(() -> database.command("opencypher", "CREATE (:B {id: 1, x: 3}), (:B {id: 2, x: 'abc'})"));
      // Neo4j builds the index over integers and strings alike
      database.command("opencypher", "CREATE INDEX FOR (n:B) ON (n.x)");
      assertThat(database.getSchema().getType("B").getAllIndexes(false)).isNotEmpty();
      assertThat(run("MATCH (n:B) WHERE n.x = 3 RETURN n.id AS id")).containsExactly("1");
      assertThat(run("MATCH (n:B) WHERE n.x = 'abc' RETURN n.id AS id")).containsExactly("2");

      database.transaction(() -> database.command("opencypher", "CREATE (:B {id: 3, x: 4.5}), (:B {id: 4, x: 'def'})"));
      assertThat(run("MATCH (n:B) WHERE n.id = 3 RETURN n.x AS x")).containsExactly("4.5");
      assertThat(run("MATCH (n:B) WHERE n.id = 4 RETURN n.x AS x")).containsExactly("def");
      final Property declared = database.getSchema().getType("B").getPropertyIfExists("x");
      assertThat(declared).isNull();
    }

    // Regression: #8999
    @Test
    void integralAndFloatingValuesSettleOnTheWidestType() {
      database.transaction(() -> {
        database.getSchema().createVertexType("W1");
        database.getSchema().createVertexType("W2");
        database.newVertex("W1").set("x", 1).save();
        database.newVertex("W1").set("x", 5_000_000_000L).save();
        database.newVertex("W2").set("x", 1.5f).save();
        database.newVertex("W2").set("x", 2.5d).save();
      });
      // CREATE INDEX leaves the property undeclared (issue #11579); a constraint still declares it from the data
      database.command("opencypher", "CREATE CONSTRAINT FOR (n:W1) REQUIRE n.x IS NOT NULL");
      database.command("opencypher", "CREATE CONSTRAINT FOR (n:W2) REQUIRE n.x IS NOT NULL");
      assertThat(database.getSchema().getType("W1").getProperty("x").getType()).isEqualTo(Type.LONG);
      assertThat(database.getSchema().getType("W2").getProperty("x").getType()).isEqualTo(Type.DOUBLE);
    }

    private List<List<String>> run(final String[] queries) {
      final List<List<String>> out = new ArrayList<>();
      for (final String q : queries)
        out.add(run(q));
      return out;
    }

    private List<String> run(final String query) {
      return run(query, query.contains("AS c") ? "c" : query.contains("AS x") ? "x" : "id");
    }

    private List<String> run(final String query, final String column) {
      final List<String> out = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext()) {
            final Object value = rs.next().getProperty(column);
            out.add(String.valueOf(value));
          }
        }
      });
      return out;
    }

  }

  /**
   * Regression test for issue #5225. The property is declared {@code INTEGER} before the Cypher index is created (which
   * used to infer and declare it from the existing data, see issue #4222, and no longer declares anything since #11579). A
   * later {@code SET n.val = "1"} is therefore coerced to the integer {@code 1}. The bug was that a <em>range</em> predicate
   * against a String bound (e.g. {@code WHERE n.val < "zzz"}) crashed the index path with an internal
   * {@code ClassCastException} / {@code NumberFormatException}, while the same predicate without an index completed.
   * Cross-type comparisons are undefined (null) in Cypher, so the range must complete and return the same result as the
   * full-scan path, never throw.
   * <p>
   * Equality is different: since #9794 a declaration defines the text form of its values in both directions, so
   * {@code WHERE n.val = "1"} finds the node the same text was written into, on the index path and on the scan path alike
   * (#9935).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MixedTypeIndex {
    private Database database;

    @BeforeEach
    void setup() {
      database = new DatabaseFactory("./target/databases/CypherIndexKeyTypeTest-mixedType").create();
      database.command("cypher", "CREATE (:BugIdx {id: 1, val: 1})");
      database.command("cypher", "CREATE (:BugIdx {id: 2, val: 2})");
      database.command("cypher", "CREATE (:BugIdx {id: 3})");
      database.command("sql", "CREATE PROPERTY BugIdx.val INTEGER");
      database.command("cypher", "CREATE INDEX FOR (n:BugIdx) ON (n.val)");
      database.command("cypher", "MATCH (n:BugIdx) WHERE n.id = 1 SET n.val = \"1\" RETURN n.val");
    }

    @AfterEach
    void teardown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    private long count(final String query) {
      final ResultSet rs = database.command("cypher", query);
      assertThat(rs.hasNext()).isTrue();
      return ((Number) rs.next().getProperty("c")).longValue();
    }

    private List<Integer> ids(final String query) {
      final List<Integer> ids = new ArrayList<>();
      try (final ResultSet rs = database.command("cypher", query)) {
        while (rs.hasNext())
          ids.add(((Number) rs.next().getProperty("id")).intValue());
      }
      return ids;
    }

    private long rows(final String query) {
      long n = 0;
      final ResultSet rs = database.command("cypher", query);
      while (rs.hasNext()) {
        rs.next();
        n++;
      }
      return n;
    }

    // Regression: #5225
    @Test
    void equalityLookupIsCypherConsistent() {
      // The write was coerced: val holds the integer 1, not the text "1"
      try (final ResultSet rs = database.query("cypher", "MATCH (n:BugIdx) WHERE n.id = 1 RETURN n.val AS v")) {
        assertThat(rs.next().<Object>getProperty("v")).isInstanceOf(Integer.class).isEqualTo(1);
      }
      // val is declared INTEGER, so the text it was written with reads back as the same integer (#9794, #9935)
      assertThat(ids("MATCH (n:BugIdx) WHERE n.val = \"1\" RETURN n.id AS id")).containsExactly(1);
      assertThat(ids("MATCH (n:BugIdx) WHERE n.val IN [\"1\"] RETURN n.id AS id")).containsExactly(1);
      assertThat(ids("MATCH (n:BugIdx {val: \"1\"}) RETURN n.id AS id")).containsExactly(1);
      // A text with no integer form matches nothing, and the correctly-typed lookup still finds the node through the index
      assertThat(rows("MATCH (n:BugIdx) WHERE n.val = \"one\" RETURN n.id")).isZero();
      assertThat(ids("MATCH (n:BugIdx) WHERE n.val = 1 RETURN n.id AS id")).containsExactly(1);
    }

    // Regression: #5225
    @Test
    void rangeAgainstStringBoundDoesNotThrow() {
      // Upper bound only, lower bound only, and both bounds: none may throw; all match Neo4j's null-comparison
      // semantics (no numeric value is orderable against a String bound) -> count 0.
      assertThat(count("MATCH (n:BugIdx) WHERE n.val < \"zzz\" RETURN count(n) AS c")).isZero();
      assertThat(count("MATCH (n:BugIdx) WHERE n.val > \"a\" RETURN count(n) AS c")).isZero();
      assertThat(count("MATCH (n:BugIdx) WHERE n.val >= \"a\" AND n.val <= \"zzz\" RETURN count(n) AS c")).isZero();
    }

    // Regression: #5225
    @Test
    void indexPathMatchesFullScanPath() {
      // Within the same database, dropping the index must not change results: the index is only an access
      // path, never a semantic change. Capture results with the index, then after dropping it.
      final long eqIndexed = rows("MATCH (n:BugIdx) WHERE n.val = \"1\" RETURN n.id");
      final long rangeIndexed = count("MATCH (n:BugIdx) WHERE n.val < \"zzz\" RETURN count(n) AS c");
      // Both paths must agree on a non-empty answer, or the comparison below proves nothing
      assertThat(eqIndexed).isEqualTo(1);

      database.getSchema().dropIndex(database.getSchema().getType("BugIdx").getIndexByProperties("val").getName());

      assertThat(rows("MATCH (n:BugIdx) WHERE n.val = \"1\" RETURN n.id")).isEqualTo(eqIndexed);
      assertThat(count("MATCH (n:BugIdx) WHERE n.val < \"zzz\" RETURN count(n) AS c")).isEqualTo(rangeIndexed);
    }

    // Regression: #5225
    @Test
    void numericRangeStillUsesIndexCorrectly() {
      // Guard against over-eager fallback: a numeric bound on the numeric index must still return correct rows.
      assertThat(count("MATCH (n:BugIdx) WHERE n.val >= 1 AND n.val <= 5 RETURN count(n) AS c")).isEqualTo(2);
      assertThat(count("MATCH (n:BugIdx) WHERE n.val > 1 RETURN count(n) AS c")).isEqualTo(1);
    }
  }

  /**
   * Regression test for issue #11933: openCypher's {@code =} reads a text that spells a RID against a number as the id {@code id()}
   * encodes it to ({@code 1 = '#0:1'}, the id()/RID-text interop of issue #4183), while an index seek on a numeric property looked the
   * text up as a key and found nothing. The seek answered no rows where the scan of the same statement answered the vertex. The seek
   * now looks up the number the text stands for; a text column still looks up the text.
   * <p>
   * Every statement runs on {@code P}, whose properties are indexed, and on its twin {@code Q}, which has no index and can only be
   * scanned: the two have to answer alike.
   */
  @Nested
  class RidTextIndexSeek extends TestHelper {
    private static final int VERTICES = 40;

    private static final Map<String, Object> PARAMS = Map.of("rid", "#0:1", "ids", List.of("#0:1", "#0:2", 3L));

    @BeforeEach
    void createGraph() {
      for (final String[] types : new String[][] { { "P", "R" }, { "Q", "S" } }) {
        final String vertex = types[0];
        database.command("sql", "CREATE VERTEX TYPE " + vertex);
        database.command("sql", "CREATE EDGE TYPE " + types[1]);
        database.command("sql", "CREATE PROPERTY " + types[1] + ".w LONG");
        for (final String property : List.of("id LONG", "g LONG", "f DOUBLE", "i INTEGER", "s STRING", "a LONG", "b LONG", "d DECIMAL",
            "sh SHORT", "bt BYTE", "h LONG", "hd DECIMAL", "ha LONG", "hb LONG"))
          database.command("sql", "CREATE PROPERTY " + vertex + "." + property);
      }
      database.command("sql", "CREATE INDEX ON P (id) UNIQUE");
      database.command("sql", "CREATE INDEX ON P (d) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (sh) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (bt) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (g) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (f) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (i) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (s) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (a, b) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (h) UNIQUE_HASH");
      database.command("sql", "CREATE INDEX ON P (hd) NOTUNIQUE_HASH");
      database.command("sql", "CREATE INDEX ON P (ha, hb) NOTUNIQUE_HASH");
      database.command("sql", "CREATE INDEX ON R (w) NOTUNIQUE");
      database.transaction(() -> {
        for (final String[] types : new String[][] { { "P", "R" }, { "Q", "S" } }) {
          for (int n = 0; n < VERTICES; n++)
            database.command("opencypher",
                "CREATE (:" + types[0] + " {id: $n, g: $g, f: $f, i: $n, s: $s, a: $a, b: $b, d: $n, sh: $g, bt: $n, h: $n, hd: $n, ha: $a, hb: $b})",
                Map.of("n", n, "g", n % 10, "f", n * 0.5, "s", n == 7 ? "#0:1" : "s" + n, "a", n % 4, "b", n % 3)).close();
          database.command("opencypher",
              "MATCH (x:" + types[0] + "), (y:" + types[0] + ") WHERE y.id = x.id + 1 CREATE (x)-[:" + types[1] + " {w: x.id}]->(y)")
              .close();
        }
      });
    }

    // Regression: #11933
    @ParameterizedTest
    @ValueSource(strings = {
        "MATCH (p:{V}) WHERE p.id = '#0:1' RETURN p.id AS v",
        "MATCH (p:{V}) WHERE '#0:1' = p.id RETURN p.id AS v",
        "MATCH (p:{V} {id: '#0:1'}) RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.id = $rid RETURN p.id AS v",
        "MATCH (p:{V} {id: $rid}) RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.id IN ['#0:1', '#0:2', 3] RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.id IN $ids RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.id IN ['#0:1', 1] RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.g = '#0:1' RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.i = '#0:2' RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.f = '#0:1' RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.s = '#0:1' RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.d = '#0:1' RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.sh = '#0:2' RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.bt IN ['#0:1', '#0:3'] RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.a = '#0:1' AND p.b = '#0:2' RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.a = '#0:1' RETURN p.id AS v",
        "MATCH (p:{V}) WHERE p.id = '#0:1' OR p.g = '#0:2' RETURN p.id AS v",
        "OPTIONAL MATCH (p:{V}) WHERE p.id = '#0:1' RETURN p.id AS v",
        "OPTIONAL MATCH (p:{V}) WHERE p.id IN ['#0:1', '#0:2'] RETURN p.id AS v",
        "UNWIND ['#0:1', '#0:2'] AS r MATCH (p:{V}) WHERE p.id = r RETURN p.id AS v",
        "MATCH (p:{V} {id: '#0:1'})-[:{E}]->() RETURN count(*) AS v",
        "MATCH (p:{V})-[:{E}]->() WHERE p.id = '#0:1' RETURN count(*) AS v",
        "MATCH ()-[:{E}]->(p:{V}) WHERE p.id = '#0:2' RETURN count(*) AS v",
        "MATCH ()-[r:{E}]->() WHERE r.w = '#0:1' RETURN r.w AS v",
        "MATCH ()-[r:{E}]->() WHERE r.w IN ['#0:1', '#0:2'] RETURN r.w AS v" })
    void theSeekAnswersAsTheScan(final String template) {
      final List<Object> seek = column(template.replace("{V}", "P").replace("{E}", "R"));
      final List<Object> scan = column(template.replace("{V}", "Q").replace("{E}", "S"));
      assertThat(scan).as("the scan of %s", template).isNotEmpty();
      assertThat(seek).as(template).isEqualTo(scan);
    }

    // Regression: #11933
    /**
     * A property map matched per input row compares through {@code InlineProperties}, which does not read a RID spelled as text as an
     * id: the scan finds nothing there, and the seek of that path, which keeps the text as the key, finds nothing either. The leading
     * {@code WITH} keeps the second statement on that step plan: without it the optimizer plans the pattern from the index (issue
     * #11904) and reads the map as it reads a WHERE equality.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        "UNWIND ['#0:1', '#0:2'] AS r MATCH (p:{V} {id: r}) RETURN p.id AS v",
        "WITH 1 AS one MATCH (p:{V} {id: '#0:1'})-[:{E}]->(q) RETURN q.id AS v" })
    void aPropertyMapMatchedPerRowAnswersAsItsScan(final String template) {
      assertThat(column(template.replace("{V}", "P").replace("{E}", "R"))).as(template)
          .isEqualTo(column(template.replace("{V}", "Q").replace("{E}", "S")));
    }

    // Regression: #11933
    @Test
    void theSeekLooksUpTheIdTheTextStandsFor() {
      assertThat(column("MATCH (p:P) WHERE p.id = '#0:1' RETURN p.id AS v")).containsExactly(1L);
      assertThat(column("MATCH (p:P) WHERE p.s = '#0:1' RETURN p.id AS v")).containsExactly(7L);
      // The unique key pins the vertex the count starts from (issue #11594): vertex 1 has one outgoing relationship
      assertThat(column("MATCH (p:P)-[:R]->() WHERE p.id = '#0:1' RETURN count(*) AS v")).containsExactly(1L);
      assertThat(column("MATCH (p:Q)-[:S]->() WHERE p.id = '#0:1' RETURN count(*) AS v")).containsExactly(1L);
      try (final ResultSet rs = database.query("opencypher", "PROFILE MATCH (p:P) WHERE p.id = '#0:1' RETURN p.id AS v")) {
        while (rs.hasNext())
          rs.next();
        assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("NodeIndexSeek").doesNotContain("NodeByLabelScan");
      }
    }

    // Regression: #11933
    /**
     * A pattern over several labels, or none, seeks each indexed type on its own (issue #12522): a RID spelled as text is not a key of
     * a numeric index there, so the walk answers those types, with the same reading of {@code =} as the scan of {@code Q}.
     */
    @Test
    void aPatternOverSeveralLabelsAnswersAsTheScan() {
      assertThat(column("MATCH (p:P|Q) WHERE p.id = '#0:1' RETURN p.id AS v")).containsExactly(1L, 1L);
      assertThat(column("MATCH (p) WHERE p.id = '#0:1' RETURN p.id AS v")).containsExactly(1L, 1L);
      assertThat(column("MATCH (p:P|Q) WHERE p.id IN ['#0:1', '#0:2'] RETURN p.id AS v")).containsExactly(1L, 1L, 2L, 2L);
      assertThat(column("MATCH (p) WHERE p.id IN $ids RETURN p.id AS v")).containsExactly(1L, 1L, 2L, 2L, 3L, 3L);
      assertThat(column("MATCH (p) WHERE p.g = '#0:1' RETURN p.id AS v")).hasSize(8);
    }

    // Regression: #11933, #15795
    /**
     * A RID text whose bucket or position is negative, or does not fit the bits {@code id()} reserves for it, stands for no id: it is a
     * text, which equals no number and has no order with one, as in Neo4j. The comparison used to refuse the statement instead, and so
     * did the key of the seek. The statement answers the same rows with an index and without, whatever kind of index holds the key, and
     * the other values of a list still match.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        "MATCH (p:{V}) WHERE p.id = {R} RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE {R} = p.id RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.id IN [{R}] RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.id IN [{R}, 2] RETURN p.id AS v => [2]",
        "MATCH (p:{V}) WHERE p.id IN [{R}, '#0:1', 2, 'x'] RETURN p.id AS v => [1, 2]",
        "MATCH (p:{V}) WHERE p.id = {R} OR p.id = 2 RETURN p.id AS v => [2]",
        "MATCH (p:{V}) WHERE p.id <> {R} RETURN count(*) AS v => [40]",
        "MATCH (p:{V}) WHERE NOT p.id = {R} RETURN count(*) AS v => [40]",
        "MATCH (p:{V}) WHERE NOT p.id IN [{R}, 2] RETURN count(*) AS v => [39]",
        "MATCH (p:{V}) WHERE p.id < {R} RETURN count(*) AS v => [0]",
        "MATCH (p:{V}) WHERE p.id >= {R} RETURN count(*) AS v => [0]",
        "MATCH (p:{V}) WHERE {R} < p.id RETURN count(*) AS v => [0]",
        "MATCH (p:{V}) WHERE NOT p.id < {R} RETURN count(*) AS v => [0]",
        "MATCH (p:{V}) WHERE p.g = {R} RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.i = {R} RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.i IN [{R}, 2] RETURN p.id AS v => [2]",
        "MATCH (p:{V}) WHERE p.f = {R} RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.f IN [{R}, 2] RETURN p.id AS v => [4]",
        "MATCH (p:{V}) WHERE p.d = {R} RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.d IN [{R}, 2] RETURN p.id AS v => [2]",
        "MATCH (p:{V}) WHERE p.sh = {R} RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.bt IN [{R}, 2] RETURN p.id AS v => [2]",
        "MATCH (p:{V}) WHERE p.h = {R} RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.h IN [{R}, 2] RETURN p.id AS v => [2]",
        "MATCH (p:{V}) WHERE p.hd = {R} RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.hd IN [{R}, 2] RETURN p.id AS v => [2]",
        "MATCH (p:{V}) WHERE p.ha = {R} AND p.hb = 1 RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.ha = 1 AND p.hb = {R} RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.a = {R} RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.a = {R} AND p.b = 1 RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.a = 1 AND p.b = {R} RETURN p.id AS v => []",
        "MATCH (p:{V}) WHERE p.a IN [{R}, 1] AND p.b = 1 RETURN p.id AS v => [1, 13, 25, 37]",
        "MATCH (p:{V} {id: {R}}) RETURN p.id AS v => []",
        "MATCH (p:{V} {id: {R}})-[:{E}]->() RETURN count(*) AS v => [0]",
        "MATCH (p:{V})-[:{E}]->() WHERE p.id = {R} RETURN count(*) AS v => [0]",
        "MATCH (p:{V})-[:{E}]->(q) WHERE p.id IN [{R}, 2] RETURN q.id AS v => [3]",
        "MATCH ()-[r:{E} {w: {R}}]->() RETURN r.w AS v => []",
        "MATCH ()-[r:{E}]->() WHERE r.w = {R} RETURN r.w AS v => []",
        "MATCH ()-[r:{E}]->() WHERE {R} = r.w RETURN r.w AS v => []",
        "MATCH ()-[r:{E}]->() WHERE r.w IN [{R}, 2] RETURN r.w AS v => [2]",
        "MATCH ()-[r:{E}]->() WHERE r.w <> {R} RETURN count(*) AS v => [39]",
        "OPTIONAL MATCH (p:{V}) WHERE p.id = {R} RETURN p.id AS v => [null]",
        "OPTIONAL MATCH (p:{V}) WHERE p.id IN [{R}, 2] RETURN p.id AS v => [2]",
        LegacySteps.FIRST_CLAUSE + "MATCH (p:{V}) WHERE p.id = {R} RETURN p.id AS v => []",
        LegacySteps.FIRST_CLAUSE + "MATCH (p:{V}) WHERE p.hd IN [{R}, 2] RETURN p.id AS v => [2]",
        LegacySteps.FIRST_CLAUSE + "MATCH ()-[r:{E}]->() WHERE r.w IN [{R}, 2] RETURN r.w AS v => [2]",
        "UNWIND [{R}, 2] AS r MATCH (p:{V}) WHERE p.id = r RETURN p.id AS v => [2]",
        "UNWIND [{R}, 2] AS r MATCH (p:{V} {id: r}) RETURN p.id AS v => [2]",
        "UNWIND [{R}, 2] AS r MATCH (p:{V}) WHERE p.h = r RETURN p.id AS v => [2]",
        "MATCH (p:P|Q) WHERE p.id IN [{R}, 2] RETURN p.id AS v => [2, 2]" })
    void aRidTextNoIdEncodesEqualsNoNumber(final String testCase) {
      final String[] parts = testCase.split(" => ");
      for (final String rid : new String[] { "#70000:1", "#99999999:0", "#2147483648:0", "#-1:-1", "#0:-1", "#0:140737488355328",
          "#0:99999999999999999999" })
        for (final String[] types : new String[][] { { "P", "R" }, { "Q", "S" } }) {
          final String query = parts[0].replace("{V}", types[0]).replace("{E}", types[1]);
          assertThat(String.valueOf(column(query.replace("{R}", "'" + rid + "'"), Map.of()))).as("%s with %s", query, rid)
              .isEqualTo(parts[1]);
          assertThat(String.valueOf(column(query.replace("{R}", "$r"), Map.of("r", rid)))).as("%s with $r = %s", query, rid)
              .isEqualTo(parts[1]);
        }
    }

    // Regression: #11933
    /** An encodable text in a relationship's inline map is a key the seek keeps as text: the map rejects what the id would find. */
    @Test
    void aRidTextInARelationshipMapAnswersAsTheScan() {
      assertThat(column("MATCH ()-[r:R {w: '#0:1'}]->() RETURN r.w AS v"))
          .isEqualTo(column("MATCH ()-[r:S {w: '#0:1'}]->() RETURN r.w AS v"));
    }

    // Regression: #15795
    @Test
    void aRidTextNoIdEncodesComparesAsAnyText() {
      final Result row = single("RETURN 1 = '#99999999:0' AS eq, '#99999999:0' <> 1 AS ne, 1 < '#99999999:0' AS lt, "
          + "'#-1:-1' >= 1.5 AS ge, 1 IN ['#99999999:0', 1] AS found, 1 IN ['#99999999:0'] AS missed, [1] = ['#99999999:0'] AS lists");
      assertThat(row.<Boolean>getProperty("eq")).isFalse();
      assertThat(row.<Boolean>getProperty("ne")).isTrue();
      assertThat(row.<Boolean>getProperty("lt")).isNull();
      assertThat(row.<Boolean>getProperty("ge")).isNull();
      assertThat(row.<Boolean>getProperty("found")).isTrue();
      assertThat(row.<Boolean>getProperty("missed")).isFalse();
      assertThat(row.<Boolean>getProperty("lists")).isFalse();
    }

    // Regression: #11933
    /** The text stands for the id it encodes, compared as any number is: a FLOAT is not truncated to an integer first. */
    @Test
    void aFloatIsComparedWithTheIdAsANumber() {
      final Result row = single(
          "RETURN 1 = '#0:1' AS a, 1.0 = '#0:1' AS b, 1.5 = '#0:1' AS c, '#0:1' = 1.5 AS d, 1.5 > '#0:1' AS e, 0.5 < '#0:1' AS f, "
              + "1.5 IN ['#0:1'] AS g, 1.0 IN ['#0:1'] AS h");
      assertThat(row.<Boolean>getProperty("a")).isTrue();
      assertThat(row.<Boolean>getProperty("b")).isTrue();
      assertThat(row.<Boolean>getProperty("c")).isFalse();
      assertThat(row.<Boolean>getProperty("d")).isFalse();
      assertThat(row.<Boolean>getProperty("e")).isTrue();
      assertThat(row.<Boolean>getProperty("f")).isTrue();
      assertThat(row.<Boolean>getProperty("g")).isFalse();
      assertThat(row.<Boolean>getProperty("h")).isTrue();
    }

    private Result single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next();
      }
    }

    private List<Object> column(final String query) {
      return column(query, PARAMS);
    }

    @SuppressWarnings("unchecked")
    private List<Object> column(final String query, final Map<String, Object> parameters) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, parameters)) {
        while (rs.hasNext())
          values.add(rs.next().getProperty("v"));
      }
      values.sort((x, y) -> x == null ? (y == null ? 0 : -1) : y == null ? 1 : ((Comparable<Object>) x).compareTo(y));
      return values;
    }
  }
}
