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

import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * Type functions and conversions: special floats, toFloat on booleans, strict numeric types, the text parsing of toInteger()
 * and toBoolean(), toString() of a byte[], and string concatenation with a graph entity (refused) or a temporal (printed as
 * toString() prints it).
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name or its Javadoc carries.
 */
class CypherTypeConversionTest {
  /**
   * Issue #4141 (ISO/IEC 39075 GQL, section 3): strict numeric types - write side. A property declared with a
   * GQL width type ({@code INT8/16/32/64}, {@code FLOAT32/64}) must round-trip exactly: the schema property is
   * created at that width, a value written to it is stored and reloaded at that width, and it satisfies the
   * matching {@code IS TYPED} predicate (whose subtype hierarchy was already implemented for the read side).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue4141StrictNumericTypes {
    private Database database;

    @BeforeEach
    void setUp(final TestInfo testInfo) {
      final DatabaseFactory factory = new DatabaseFactory(
          "./target/databases/testIssue4141StrictNumeric-" + testInfo.getTestMethod().get().getName());
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.getSchema().createVertexType("Measure");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // ---- Schema declaration: each GQL width maps to the matching ArcadeDB Type --------------------

    @ParameterizedTest
    @CsvSource({
        "INT8, BYTE", "INTEGER8, BYTE",
        "INT16, SHORT", "INTEGER16, SHORT",
        "INT32, INTEGER", "INTEGER32, INTEGER",
        "INT, LONG", "INT64, LONG", "INTEGER64, LONG", "INTEGER, LONG", "SIGNED INTEGER, LONG",
        "FLOAT32, FLOAT",
        "FLOAT64, DOUBLE", "FLOAT, DOUBLE" })
    void gqlNumericTypeMapsToArcadeWidth(final String gqlType, final Type expected) {
      database.command("opencypher", "CREATE CONSTRAINT FOR (m:Measure) REQUIRE m.v IS TYPED " + gqlType).close();
      assertThat(database.getSchema().getType("Measure").getProperty("v").getType()).isEqualTo(expected);
    }

    // ---- Persistence round-trip: a value keeps its declared width through store + reload ----------

    @ParameterizedTest
    @CsvSource({
        "INT8, 5, Byte",
        "INT16, 5, Short",
        "INT32, 5, Integer",
        "INT64, 5, Long",
        "FLOAT32, 1.5, Float",
        "FLOAT64, 1.5, Double" })
    void valueRoundTripsAtDeclaredWidth(final String gqlType, final String literal, final String javaType) {
      database.command("opencypher", "CREATE CONSTRAINT FOR (m:Measure) REQUIRE m.v IS TYPED " + gqlType).close();
      database.command("opencypher", "CREATE (m:Measure {v: " + literal + "})").close();

      // The reloaded record holds the value at the declared Java width (not widened to Long/Double).
      database.transaction(() -> {
        final Document doc = (Document) database.iterateType("Measure", true).next();
        assertThat(doc.get("v").getClass().getSimpleName()).isEqualTo(javaType);
      });

      // And the value still satisfies its declared IS TYPED predicate after the round-trip.
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (m:Measure) RETURN m.v IS TYPED " + gqlType + " AS ok")) {
        assertThat(rs.next().<Boolean>getProperty("ok")).isTrue();
      }
    }

    // ---- INT32 is the 32-bit integer, INT is the 64-bit one as in Neo4j (issue #14314) ------------

    @ParameterizedTest
    @CsvSource({
        "INT16, INT8",   // a Short is not an INT8
        "INT32, INT16",  // an Integer is not an INT16
        "FLOAT64, FLOAT32" }) // a Double is not a FLOAT32
    void declaredWidthIsNotMatchedByANarrowerType(final String declared, final String narrower) {
      database.command("opencypher", "CREATE CONSTRAINT FOR (m:Measure) REQUIRE m.v IS TYPED " + declared).close();
      database.command("opencypher", "CREATE (m:Measure {v: 1})").close();

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (m:Measure) RETURN m.v IS TYPED " + narrower + " AS ok")) {
        assertThat(rs.next().<Boolean>getProperty("ok")).isFalse();
      }
    }
  }

  /**
   * Behaviour tests for issue #5292, which reported that {@code type()} "crashes" on NaN and Infinity
   * FLOAT values while allegedly returning {@code FLOAT} for finite floats such as {@code type(1.5)}.
   * <p>
   * That premise does not hold. In openCypher (and in Neo4j, the reference implementation) {@code type()}
   * is the <i>relationship-type</i> function: it takes a RELATIONSHIP and returns its type name, e.g.
   * {@code KNOWS}. Passing any non-relationship value is a TypeError regardless of the value, so
   * {@code type(1.5)} is rejected exactly like {@code type(sqrt(-1))} - the reported "control query"
   * fails too, and no NaN/Infinity-specific behaviour exists. The function that returns {@code FLOAT}
   * for a value is {@code valueType()}, which ArcadeDB implements and which handles NaN and Infinity.
   * <p>
   * These tests pin that contract: {@code type()} is uniformly a client-side TypeError for every float
   * (finite or special), {@code valueType()} classifies NaN/Infinity as FLOAT, the special values
   * themselves evaluate to the correct Double, and {@code type()} still works on real relationships.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5292TypeOnSpecialFloat extends TestHelper {

    /** The reporter's queries, plus the finite-float "control" query they claimed returned FLOAT. */
    private static final String[] TYPE_ON_FLOAT_QUERIES = {
        "RETURN type(sqrt(-1)) AS result",
        "RETURN type(log(0)) AS result",
        "RETURN type(exp(10000)) AS result",
        "RETURN type(1.0 / 0.0) AS result",
        "RETURN type(1.5) AS result",
    };

    /**
     * type() rejects every float argument identically. The special values are not a special case: the
     * reporter's own control query, type(1.5), fails the same way, so there is no NaN/Infinity bug.
     */
    @Test
    void typeOnAnyFloatIsAUniformTypeError() {
      for (final String query : TYPE_ON_FLOAT_QUERIES)
        assertThatThrownBy(() -> database.query("cypher", query).next())
            .as("type() must reject the float argument in: %s", query)
            .isInstanceOf(CommandSemanticException.class)
            .hasMessageContaining("relationship");
    }

    /** The TypeError must point the user at valueType(), the function that answers what they asked. */
    @Test
    void typeErrorSuggestsValueType() {
      assertThatThrownBy(() -> database.query("cypher", "RETURN type(sqrt(-1)) AS result").next())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("valueType()");
    }

    /** valueType() - the correct function - classifies NaN and both infinities as FLOAT, like Neo4j. */
    @Test
    void valueTypeClassifiesSpecialFloatsAsFloat() {
      final String[] queries = {
          "RETURN valueType(sqrt(-1)) AS result",
          "RETURN valueType(log(0)) AS result",
          "RETURN valueType(exp(10000)) AS result",
          "RETURN valueType(1.0 / 0.0) AS result",
          "RETURN valueType(1.5) AS result",
      };
      for (final String query : queries) {
        final ResultSet rs = database.query("cypher", query);
        assertThat(rs.hasNext()).as("no row for: %s", query).isTrue();
        assertThat((String) rs.next().getProperty("result")).as("valueType for: %s", query).isEqualTo("FLOAT NOT NULL");
      }
    }

    /** The special values evaluate to the correct Double, matching Neo4j's NaN / -Infinity / Infinity. */
    @Test
    void specialFloatsEvaluateToTheCorrectDouble() {
      final ResultSet rs = database.query("cypher",
          "RETURN sqrt(-1) AS nan, log(0) AS negInf, exp(10000) AS posInf, 1.0 / 0.0 AS divInf");
      assertThat(rs.hasNext()).isTrue();
      final var row = rs.next();
      assertThat((Double) row.getProperty("nan")).isNaN();
      assertThat((Double) row.getProperty("negInf")).isEqualTo(Double.NEGATIVE_INFINITY);
      assertThat((Double) row.getProperty("posInf")).isEqualTo(Double.POSITIVE_INFINITY);
      assertThat((Double) row.getProperty("divInf")).isEqualTo(Double.POSITIVE_INFINITY);
    }

    /** type() keeps doing its actual job: returning the type name of a relationship. */
    @Test
    void typeOnRelationshipReturnsTheRelationshipType() {
      database.command("cypher", "CREATE (:Person {name: 'a'})-[:KNOWS]->(:Person {name: 'b'})");
      final ResultSet rs = database.query("cypher", "MATCH ()-[r:KNOWS]->() RETURN type(r) AS result");
      assertThat(rs.hasNext()).isTrue();
      assertThat((String) rs.next().getProperty("result")).isEqualTo("KNOWS");
    }
  }

  /**
   * Regression test for issue #5294: passing an unsupported argument type to a Cypher scalar conversion
   * function ({@code toFloat}, {@code toInteger}, {@code toBoolean}) must fail as a client-side type error
   * ({@link TypeMismatchException}, mapped to HTTP 400 and to Neo4j's TypeError over Bolt, issue #13726), never as
   * a plain {@code CommandExecutionException} (mapped to HTTP 500). This mirrors the toString() fix from issue #5203.
   *
   * <p>Behaviour matches the Neo4j reference implementation:
   * <ul>
   *   <li>{@code toFloat()} accepts only STRING/INTEGER/FLOAT, so a BOOLEAN argument is a type error.</li>
   *   <li>{@code toInteger()} additionally accepts BOOLEAN (true -> 1, false -> 0).</li>
   *   <li>{@code toBoolean()} rejects FLOAT.</li>
   * </ul>
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5294ToFloatBoolean extends TestHelper {

    // ===================== toFloat() =====================

    @Test
    void toFloatWithBooleanTrueIsATypeError() {
      // Issue #5294: RETURN toFloat(true) used to crash with a 500 CommandExecutionException.
      assertThatThrownBy(() -> database.command("opencypher", "RETURN toFloat(true) AS r").stream().toList())
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("toFloat")
          .hasMessageContaining("Boolean");
    }

    @Test
    void toFloatWithBooleanFalseIsATypeError() {
      assertThatThrownBy(() -> database.command("opencypher", "RETURN toFloat(false) AS r").stream().toList())
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("toFloat");
    }

    @Test
    void toFloatWithListIsATypeError() {
      assertThatThrownBy(() -> database.command("opencypher", "RETURN toFloat([1, 2, 3]) AS r").stream().toList())
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("toFloat");
    }

    @Test
    void toFloatStillConvertsNumbersAndStrings() {
      try (final ResultSet rs = database.command("opencypher", "RETURN toFloat(1) AS a, toFloat(0) AS b, toFloat('11.5') AS c")) {
        assertThat(rs.hasNext()).isTrue();
        final var row = rs.next();
        assertThat(((Number) row.getProperty("a")).doubleValue()).isEqualTo(1.0);
        assertThat(((Number) row.getProperty("b")).doubleValue()).isEqualTo(0.0);
        assertThat(((Number) row.getProperty("c")).doubleValue()).isEqualTo(11.5);
      }
    }

    @Test
    void toFloatOrNullStillReturnsNullForBoolean() {
      // The OrNull variant swallows the type error into null, matching Neo4j's toFloatOrNull(true) -> null.
      try (final ResultSet rs = database.command("opencypher", "RETURN toFloatOrNull(true) AS r")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Object>getProperty("r")).isNull();
      }
    }

    // ===================== toInteger() =====================

    @Test
    void toIntegerStillConvertsBoolean() {
      // Neo4j (and ArcadeDB) DO accept boolean for toInteger: true -> 1, false -> 0.
      try (final ResultSet rs = database.command("opencypher", "RETURN toInteger(true) AS t, toInteger(false) AS f")) {
        assertThat(rs.hasNext()).isTrue();
        final var row = rs.next();
        assertThat(((Number) row.getProperty("t")).longValue()).isEqualTo(1L);
        assertThat(((Number) row.getProperty("f")).longValue()).isEqualTo(0L);
      }
    }

    @Test
    void toIntegerWithListIsATypeError() {
      assertThatThrownBy(() -> database.command("opencypher", "RETURN toInteger([1, 2, 3]) AS r").stream().toList())
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("toInteger");
    }

    // ===================== toBoolean() =====================

    @Test
    void toBooleanWithFloatIsATypeError() {
      assertThatThrownBy(() -> database.command("opencypher", "RETURN toBoolean(1.5) AS r").stream().toList())
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("toBoolean");
    }

    @Test
    void toBooleanWithListIsATypeError() {
      assertThatThrownBy(() -> database.command("opencypher", "RETURN toBoolean([1, 2, 3]) AS r").stream().toList())
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("toBoolean");
    }
  }

  /**
   * Regression test for issue #12400: the text parsing of {@code toInteger()} and {@code toBoolean()} differed from
   * Neo4j 5 on the surrounding whitespace and on the integers out of the 64-bit range. The expected values are the ones
   * Neo4j 5.26.33 answers (measured for this issue), except for the surrounding whitespace of {@code toInteger()}, where
   * issue #14084 follows Neo4j 2025.10.1:
   * <ul>
   *   <li>{@code toInteger(' 12 ')} is {@code 12}, the text is trimmed (5.26.33 answers {@code null})</li>
   *   <li>{@code toInteger('12.5')} is {@code 12}, a fraction is truncated</li>
   *   <li>{@code toInteger('9223372036854775808')} raises "integer, 9223372036854775808, is too large"</li>
   *   <li>{@code toIntegerOrNull('9223372036854775808')} is {@code null}</li>
   *   <li>{@code toBoolean(' true ')} is {@code true}, a boolean text is trimmed</li>
   * </ul>
   */
  @Nested
  class ToIntegerToBooleanParsing extends TestHelper {

    // Regression: #12400
    @Test
    void anIntegerTextIsTrimmed() {
      // issue #14084: Neo4j 2025.10.1 reads the text with the surrounding whitespace trimmed away
      assertThat(single("RETURN toInteger(' 12 ') AS r")).isEqualTo(12L);
      assertThat(single("RETURN toInteger('\\t12\\n') AS r")).isEqualTo(12L);
      assertThat(single("RETURN toInteger(' 12.5 ') AS r")).isEqualTo(12L);
      assertThat(single("RETURN toInteger('  1e3  ') AS r")).isEqualTo(1000L);
      assertThat(single("RETURN toInteger('12 ') AS r")).isEqualTo(12L);
    }

    // Regression: #12400
    @Test
    void anIntegerTextIsParsedAsItIsWritten() {
      assertThat(single("RETURN toInteger('12') AS r")).isEqualTo(12L);
      assertThat(single("RETURN toInteger('+12') AS r")).isEqualTo(12L);
      assertThat(single("RETURN toInteger('12.5') AS r")).isEqualTo(12L);
      assertThat(single("RETURN toInteger('-12.5') AS r")).isEqualTo(-12L);
      assertThat(single("RETURN toInteger('1e3') AS r")).isEqualTo(1000L);
      assertThat(single("RETURN toInteger('9223372036854775807') AS r")).isEqualTo(Long.MAX_VALUE);
      assertThat(single("RETURN toInteger('-9223372036854775808') AS r")).isEqualTo(Long.MIN_VALUE);
    }

    // Regression: #12400
    @Test
    void aTextThatIsNotANumberIsNull() {
      assertThat(single("RETURN toInteger('not a number') AS r")).isNull();
      assertThat(single("RETURN toInteger('12abc') AS r")).isNull();
      assertThat(single("RETURN toInteger('') AS r")).isNull();
    }

    // Regression: #12400
    @Test
    void anIntegerTextOutOfThe64BitRangeIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN toInteger('9223372036854775808') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("too large");
      assertThatThrownBy(() -> consume("RETURN toInteger('99999999999999999999') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("too large");
      assertThatThrownBy(() -> consume("RETURN toInteger('1e19') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("too large");
      assertThatThrownBy(() -> consume("RETURN toInteger('12.5e30') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("too large");
      assertThatThrownBy(() -> consume("RETURN toInteger('-9223372036854775809') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("too large");
      // the range is checked on the value as it is written, before the truncation
      assertThatThrownBy(() -> consume("RETURN toInteger('9223372036854775807.9') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("too large");
      assertThatThrownBy(() -> consume("RETURN toInteger('-9223372036854775808.9') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("too large");
    }

    // Regression: #12400
    @Test
    void aTextThatFitsIsTruncatedTowardsZero() {
      assertThat(single("RETURN toInteger('9223372036854775806.9') AS r")).isEqualTo(9223372036854775806L);
      assertThat(single("RETURN toInteger('9223372036854775807.0') AS r")).isEqualTo(Long.MAX_VALUE);
      assertThat(single("RETURN toInteger('1e18') AS r")).isEqualTo(1000000000000000000L);
      assertThat(single("RETURN toInteger('1e-30') AS r")).isEqualTo(0L);
    }

    // Regression: #12400
    /** The text is short, the divisor a plain truncation would build is 10^1000000000: the answer must come back at once. */
    @Test
    void aTinyFractionIsZeroWithoutBuildingAHugeDivisor() {
      assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
        assertThat(single("RETURN toInteger('1e-1000000000') AS r")).isEqualTo(0L);
        assertThat(single("RETURN toInteger('-1e-1000000000') AS r")).isEqualTo(0L);
      });
    }

    // Regression: #12400
    @Test
    void theOrNullAndListFormsAnswerNullForATextOutOfRange() {
      assertThat(single("RETURN toIntegerOrNull('9223372036854775808') AS r")).isNull();
      // issue #14084: the text is trimmed, so it is a number
      assertThat(single("RETURN toIntegerOrNull(' 12 ') AS r")).isEqualTo(12L);
      assertThat(list("RETURN toIntegerList([' 12 ']) AS r")).containsExactly(12L);
      assertThat(list("RETURN toIntegerList(['9223372036854775808']) AS r")).containsExactly((Object) null);
      assertThat(list("RETURN toIntegerList(['12','13']) AS r")).containsExactly(12L, 13L);
    }

    // Regression: #12400
    @Test
    void aBooleanTextIsTrimmed() {
      assertThat(single("RETURN toBoolean(' true ') AS r")).isEqualTo(Boolean.TRUE);
      assertThat(single("RETURN toBoolean('true ') AS r")).isEqualTo(Boolean.TRUE);
      assertThat(single("RETURN toBoolean(' false') AS r")).isEqualTo(Boolean.FALSE);
      assertThat(single("RETURN toBoolean('FALSE ') AS r")).isEqualTo(Boolean.FALSE);
      assertThat(single("RETURN toBoolean('TrUe') AS r")).isEqualTo(Boolean.TRUE);
    }

    // Regression: #12400
    @Test
    void aTextThatIsNotABooleanIsNull() {
      assertThat(single("RETURN toBoolean('yes') AS r")).isNull();
      assertThat(single("RETURN toBoolean('1') AS r")).isNull();
      assertThat(single("RETURN toBoolean('  ') AS r")).isNull();
    }

    // Regression: #12400
    /** Neo4j 5.26.33: the text is stripped by Character.isWhitespace, so a NUL or a no-break space around it is not stripped. */
    @Test
    void aBooleanTextIsStrippedByCharacterIsWhitespace() {
      assertThat(single("RETURN toBoolean('\\u0000true\\u0000') AS r")).isNull();
      assertThat(single("RETURN toBoolean('\\u00a0true\\u00a0') AS r")).isNull();
      assertThat(single("RETURN toBoolean('\\u2003true\\u2003') AS r")).isEqualTo(Boolean.TRUE);
      assertThat(single("RETURN toBoolean('\\ttrue\\n') AS r")).isEqualTo(Boolean.TRUE);
    }

    // Regression: #12400
    @Test
    void theOrNullAndListFormsOfToBooleanTrimAsWell() {
      assertThat(single("RETURN toBooleanOrNull(' true ') AS r")).isEqualTo(Boolean.TRUE);
      assertThat(list("RETURN toBooleanList([' true ']) AS r")).containsExactly(Boolean.TRUE);
      assertThat(list("RETURN toBooleanList(['bogus']) AS r")).containsExactly((Object) null);
    }

    // Regression: #12400
    @Test
    void toFloatIsNotAffected() {
      assertThat(single("RETURN toFloat(' 1.5 ') AS r")).isEqualTo(1.5d);
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    @SuppressWarnings("unchecked")
    private List<Object> list(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return (List<Object>) rs.next().getProperty("r");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }

  /**
   * Issue #12780: {@code toString()}, {@code toStringOrNull()} and {@code apoc.convert.toJson()} answered the Java identity
   * string {@code [B@...} for a byte[] (a BINARY property or a bytes parameter). {@code toString()} must refuse it like any
   * other value it cannot convert, {@code toStringOrNull()} must then answer null, and {@code toJson()} must serialize it as
   * the JSON array of signed bytes it already gives for a byte[] nested in a map. Indexing into a byte[] stays refused
   * (#8098), with a message that names the byte[] rather than calling it a list.
   */
  @Nested
  class BinaryToString extends TestHelper {
    private static final byte[] BYTES = { 1, -1 };

    @BeforeEach
    void createBinaryProperty() {
      database.command("sql", "CREATE VERTEX TYPE Blob IF NOT EXISTS");
      database.transaction(() -> database.command("sql", "INSERT INTO Blob SET bin = decode('Af8=', 'base64')"));
    }

    // Regression: #12780
    @Test
    void toStringRefusesABinaryProperty() {
      assertThatThrownBy(() -> evaluate("MATCH (n:Blob) RETURN toString(n.bin) AS v"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("toString() cannot convert byte[]");
    }

    // Regression: #12780
    @Test
    void toStringRefusesABytesParameter() {
      assertThatThrownBy(() -> evaluate("RETURN toString($b) AS v"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("toString() cannot convert byte[]");
    }

    // Regression: #12780
    @Test
    void toStringOrNullAnswersNullForABinaryValue() {
      assertThat(evaluate("MATCH (n:Blob) RETURN toStringOrNull(n.bin) AS v")).isNull();
      assertThat(evaluate("RETURN toStringOrNull($b) AS v")).isNull();
    }

    // Regression: #12780
    @Test
    @SuppressWarnings("unchecked")
    void toStringListAnswersNullForABinaryElement() {
      // toStringList() converts each element through toString() and answers null for one it cannot convert
      assertThat((List<Object>) evaluate("MATCH (n:Blob) RETURN toStringList([n.bin, 7]) AS v")).containsExactly(null, "7");
      assertThat((List<Object>) evaluate("RETURN toStringList([$b]) AS v")).containsExactly((Object) null);
    }

    // Regression: #12780
    @Test
    void toJsonSerializesABinaryValueAsTheArrayOfItsSignedBytes() {
      assertThat(evaluate("MATCH (n:Blob) RETURN apoc.convert.toJson(n.bin) AS v")).isEqualTo("[1,-1]");
      assertThat(evaluate("RETURN apoc.convert.toJson($b) AS v")).isEqualTo("[1,-1]");
    }

    // Regression: #12780
    @Test
    void nestedToJsonIsUnchanged() {
      assertThat(evaluate("RETURN apoc.convert.toJson({b: $b}) AS v")).isEqualTo("{\"b\":[1,-1]}");
    }

    // Regression: #12780
    @Test
    void indexingIntoABinaryValueIsStillRefusedWithoutCallingItAList() {
      assertThatThrownBy(() -> evaluate("MATCH (n:Blob) RETURN n.bin[0] AS v"))
          .hasMessageContaining("Cannot index into type: byte[]")
          .hasMessageNotContaining("LIST");
      assertThatThrownBy(() -> evaluate("RETURN $b[0] AS v"))
          .hasMessageContaining("Cannot index into type: byte[]")
          .hasMessageNotContaining("LIST");
    }

    private Object evaluate(final String query) {
      try (final ResultSet result = database.query("opencypher", query, Map.of("b", BYTES))) {
        return result.next().getProperty("v");
      }
    }
  }

  /**
   * Concatenating a string with a node, a relationship or a path is a type error, as it is in Neo4j (issue #12622). The {@code +}
   * operator used to answer the Java {@code toString()} of the record ({@code x:#1:0[name=Alice]}), which leaks the internal RID
   * and the storage spelling into a user-facing string. Issue #12397 refused a map and a point the same way.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class StringConcatGraphEntity {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/CypherTypeConversionTest-StringConcatGraphEntity");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.getSchema().createDocumentType("Doc");
      database.transaction(() -> database.command("opencypher", "CREATE (a:Person {name:'Alice'})-[:Knows]->(b:Person {name:'Bob'})"));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #12622
    @Test
    void concatenatingAStringWithANodeIsRefused() {
      assertRefused("MATCH (a:Person {name:'Alice'}) RETURN 'x:' + a AS v", "Node");
    }

    // Regression: #12622
    @Test
    void concatenatingANodeWithAStringIsRefused() {
      assertRefused("MATCH (a:Person {name:'Alice'}) RETURN a + ':x' AS v", "Node");
    }

    // Regression: #12622
    @Test
    void concatenatingANodeCarriedThroughWithIsRefused() {
      assertRefused("MATCH (a:Person {name:'Alice'}) WITH a AS n RETURN 'x:' + n AS v", "Node");
    }

    // Regression: #12622
    @Test
    void concatenatingAStringWithARelationshipIsRefused() {
      assertRefused("MATCH ()-[r:Knows]->() RETURN 'r:' + r AS v", "Relationship");
    }

    // Regression: #12622
    @Test
    void concatenatingARelationshipWithAStringIsRefused() {
      assertRefused("MATCH ()-[r:Knows]->() RETURN r + ':r' AS v", "Relationship");
    }

    // Regression: #12622
    @Test
    void concatenatingAStringWithAPathIsRefused() {
      assertRefused("MATCH p = (a:Person {name:'Alice'})-->() RETURN 'p:' + p AS v", "Path");
    }

    // Regression: #12622
    @Test
    void concatenatingAPathWithAStringIsRefused() {
      assertRefused("MATCH p = (a:Person {name:'Alice'})-->() RETURN p + ':p' AS v", "Path");
    }

    // Regression: #12622
    @Test
    void concatenatingAStringWithAShortestPathIsRefused() {
      assertRefused("MATCH p = shortestPath((a:Person {name:'Alice'})-[*]->(b:Person {name:'Bob'})) RETURN 'p:' + p AS v", "Path");
    }

    // Regression: #12622
    @Test
    void concatenatingAStringWithAVariableLengthRelationshipListAppends() {
      // a variable-length relationship binds a LIST, and + appends a string to a list: no record is turned into a string
      final ResultSet rs = database.query("opencypher", "MATCH (a:Person {name:'Alice'})-[r*1..1]->() RETURN r + 'x' AS v");
      assertThat(rs.hasNext()).isTrue();
      final Object v = rs.next().getProperty("v");
      assertThat(v).isInstanceOf(List.class);
      assertThat((List<?>) v).hasSize(2);
      assertThat(((List<?>) v).get(1)).isEqualTo("x");
    }

    // Regression: #12622
    @Test
    void concatenatingAStringWithADocumentIsRefused() {
      final Document[] doc = new Document[1];
      database.transaction(() -> {
        final MutableDocument d = database.newDocument("Doc");
        d.set("name", "Carol");
        d.save();
        doc[0] = d;
      });
      final Document loaded = doc[0].getIdentity().asDocument();
      assertThatThrownBy(() -> database.query("opencypher", "RETURN 'd:' + $d AS v", Map.of("d", loaded)).next())
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("but was Map");
    }

    // Regression: #12622
    /** The controls: strings, numbers, booleans, a temporal value and a RID keep concatenating. */
    @Test
    void concatenatingScalarsIsUntouched() {
      assertThat(scalar("RETURN 'a' + 'b' AS v")).isEqualTo("ab");
      assertThat(scalar("RETURN 'a' + 1 AS v")).isEqualTo("a1");
      assertThat(scalar("RETURN 1.5 + 'a' AS v")).isEqualTo("1.5a");
      assertThat(scalar("RETURN 'a' + true AS v")).isEqualTo("atrue");
      assertThat(scalar("MATCH (a:Person {name:'Alice'}) RETURN 'x:' + a.name AS v")).isEqualTo("x:Alice");
      assertThat(scalar("RETURN 'd:' + date('2020-01-02') AS v")).startsWith("d:2020-01-02");
      final RID rid = new RID(1, 0);
      assertThat((String) database.query("opencypher", "RETURN 'r:' + $rid AS v", Map.of("rid", rid)).next().getProperty("v"))
          .isEqualTo("r:" + rid);
    }

    private void assertRefused(final String query, final String typeName) {
      assertThatThrownBy(() -> {
        final ResultSet rs = database.query("opencypher", query);
        while (rs.hasNext())
          rs.next();
      })
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("but was " + typeName);
    }

    private String scalar(final String query) {
      final ResultSet rs = database.query("opencypher", query);
      assertThat(rs.hasNext()).as("no row for: %s", query).isTrue();
      return (String) rs.next().getProperty("v");
    }
  }

  /**
   * Concatenating a string with a temporal prints the temporal as {@code toString()} does (issue #13183). Since #11912
   * {@code toString()} gives the Neo4j 5 text (seconds always present, no trailing zeros in the fraction), while {@code +}
   * still used the Java text of the value, so {@code '' + localtime('10:00')} gave {@code 10:00} and
   * {@code toString(localtime('10:00'))} gave {@code 10:00:00}.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class TemporalConcat {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/CypherTypeConversionTest-TemporalConcat");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #13183
    @Test
    void issueExamples() {
      assertThat(scalar("RETURN '' + localtime('10:00') AS v")).isEqualTo("10:00:00");
      assertThat(scalar("RETURN 'x' + datetime('2020-01-01T10:00:00.500Z') AS v")).isEqualTo("x2020-01-01T10:00:00.5Z");
    }

    // Regression: #13183
    @ParameterizedTest
    @ValueSource(strings = { "localtime('10:00')", "localtime('10:00:00.120')", "time('09:00Z')", "time('09:00:01.500+02:00')",
        "localdatetime('2020-01-01T10:00')", "localdatetime('2020-01-01T10:00:00.250')", "datetime('2020-01-01T10:00:00.500Z')",
        "datetime('2020-01-01T10:00[Europe/Rome]')", "date('2020-01-02')", "duration('P1DT2H')" })
    void concatenationPrintsTheTemporalAsToStringDoes(final String temporal) {
      final Result row = database.query("opencypher",
          "WITH " + temporal + " AS t RETURN 'x' + t AS left, t + 'x' AS right, '' + t AS empty, 'x' + toString(t) AS leftText, "
              + "toString(t) + 'x' AS rightText, toString(t) AS text").next();
      assertThat((String) row.getProperty("left")).isEqualTo(row.getProperty("leftText"));
      assertThat((String) row.getProperty("right")).isEqualTo(row.getProperty("rightText"));
      assertThat((String) row.getProperty("empty")).isEqualTo(row.getProperty("text"));
    }

    // Regression: #13183
    @Test
    void constantFoldedConcatenationAgreesToo() {
      // literal operands are folded at plan time: the folded value must be the same text
      assertThat(scalar("RETURN 'a' + localtime('10:00') + 'b' AS v")).isEqualTo("a10:00:00b");
      assertThat(scalar("RETURN localdatetime('2020-01-01T10:00:00.500') + '!' AS v")).isEqualTo("2020-01-01T10:00:00.5!");
    }

    // Regression: #13183
    @Test
    void nativeTemporalParametersPrintAsTheCypherTemporal() {
      final Map<String, Object> params = Map.of(//
          "lt", LocalTime.of(10, 0),//
          "ot", OffsetTime.of(9, 0, 0, 0, ZoneOffset.UTC),//
          "ldt", LocalDateTime.of(2020, 1, 1, 10, 0, 0, 500_000_000),//
          "zdt", ZonedDateTime.of(2020, 1, 1, 10, 0, 0, 500_000_000, ZoneOffset.UTC));
      final Result row = database.query("opencypher",
          "RETURN 'x' + $lt AS lt, 'x' + toString($lt) AS ltText, $ot + 'x' AS ot, toString($ot) + 'x' AS otText, "
              + "'x' + $ldt AS ldt, 'x' + toString($ldt) AS ldtText, 'x' + $zdt AS zdt, 'x' + toString($zdt) AS zdtText", params).next();
      assertThat((String) row.getProperty("lt")).isEqualTo("x10:00:00").isEqualTo(row.getProperty("ltText"));
      assertThat((String) row.getProperty("ot")).isEqualTo(row.getProperty("otText"));
      assertThat((String) row.getProperty("ldt")).isEqualTo("x2020-01-01T10:00:00.5").isEqualTo(row.getProperty("ldtText"));
      assertThat((String) row.getProperty("zdt")).isEqualTo("x2020-01-01T10:00:00.5Z").isEqualTo(row.getProperty("zdtText"));
    }

    // Regression: #13183
    @Test
    void storedTemporalPropertyPrintsAsToStringDoes() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Event {at: localdatetime('2020-01-01T10:00'), t: localtime('08:30')})"));
      final Result row = database.query("opencypher",
          "MATCH (e:Event) RETURN 'at ' + e.at AS at, 'at ' + toString(e.at) AS atText, e.t + '' AS t, toString(e.t) AS tText").next();
      assertThat((String) row.getProperty("at")).isEqualTo("at 2020-01-01T10:00:00").isEqualTo(row.getProperty("atText"));
      assertThat((String) row.getProperty("t")).isEqualTo("08:30:00").isEqualTo(row.getProperty("tText"));
    }

    private String scalar(final String query) {
      final ResultSet rs = database.query("opencypher", query);
      assertThat(rs.hasNext()).as("no row for: %s", query).isTrue();
      return (String) rs.next().getProperty("v");
    }
  }

  /**
   * valueType() of a list, as Neo4j answers it (issue #12395).
   * <p>
   * Every list answered {@code LIST<ANY> NOT NULL}, whatever its elements held, so a type check written against Neo4j
   * ({@code WHERE valueType(x) = 'LIST<INTEGER NOT NULL> NOT NULL'}) was false for every list.
   */
  @Nested
  class ValueTypeOfList {
    private Database database;

    @BeforeEach
    void setUp(final TestInfo testInfo) {
      final DatabaseFactory factory = new DatabaseFactory(
          "./target/databases/ValueTypeOfList-" + testInfo.getTestMethod().get().getName());
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #12395
    /** A list of elements of one type reports that type. */
    @Test
    void listOfOneTypeReportsThatType() {
      assertThat(valueType("[1, 2]")).isEqualTo("LIST<INTEGER NOT NULL> NOT NULL");
      assertThat(valueType("['a']")).isEqualTo("LIST<STRING NOT NULL> NOT NULL");
      assertThat(valueType("[1.5]")).isEqualTo("LIST<FLOAT NOT NULL> NOT NULL");
      assertThat(valueType("[true]")).isEqualTo("LIST<BOOLEAN NOT NULL> NOT NULL");
    }

    // Regression: #12395
    /** An empty list has no element type at all: Neo4j answers LIST&lt;NOTHING&gt;. */
    @Test
    void emptyListReportsNothing() {
      assertThat(valueType("[]")).isEqualTo("LIST<NOTHING> NOT NULL");
    }

    // Regression: #12395
    /** A list holding a null element has a nullable element type. */
    @Test
    void listHoldingANullHasANullableElementType() {
      assertThat(valueType("[1, null]")).isEqualTo("LIST<INTEGER> NOT NULL");
      assertThat(valueType("[null]")).isEqualTo("LIST<NULL> NOT NULL");
      assertThat(valueType("[1, 'a', null]")).isEqualTo("LIST<STRING | INTEGER> NOT NULL");
    }

    // Regression: #12395
    /** A list holding elements of more than one type reports the union of them, in the order Neo4j renders it. */
    @Test
    void listOfSeveralTypesReportsTheirUnion() {
      assertThat(valueType("[1, 'a']")).isEqualTo("LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL");
      assertThat(valueType("['a', 1]")).isEqualTo("LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL");
      assertThat(valueType("[1, 'a', true]")).isEqualTo("LIST<BOOLEAN NOT NULL | STRING NOT NULL | INTEGER NOT NULL> NOT NULL");
      assertThat(valueType("[1, 2.5]")).isEqualTo("LIST<INTEGER NOT NULL | FLOAT NOT NULL> NOT NULL");
    }

    // Regression: #12395
    /** A list of lists reports the type of the lists it holds. */
    @Test
    void listOfListsReportsTheTypeOfItsElements() {
      assertThat(valueType("[[1]]")).isEqualTo("LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[1], ['a']]")).isEqualTo(
          "LIST<LIST<STRING NOT NULL> NOT NULL | LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[1], [true]]")).isEqualTo(
          "LIST<LIST<BOOLEAN NOT NULL> NOT NULL | LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[]]")).isEqualTo("LIST<LIST<NOTHING> NOT NULL> NOT NULL");
    }

    // Regression: #12395
    /** A list of lists holding a null element has a nullable element type, as any other list does. */
    @Test
    void listOfListsHoldingANullHasANullableElementType() {
      assertThat(valueType("[[1], null]")).isEqualTo("LIST<LIST<INTEGER NOT NULL>> NOT NULL");
      assertThat(valueType("[[1], ['a'], null]")).isEqualTo(
          "LIST<LIST<STRING NOT NULL> | LIST<INTEGER NOT NULL>> NOT NULL");
    }

    // Regression: #12395
    /** A point is a point, and a map is a map, inside a list as well. */
    @Test
    void listOfMapsAndPointsReportsThem() {
      assertThat(valueType("[{a: 1}]")).isEqualTo("LIST<MAP NOT NULL> NOT NULL");
      assertThat(valueType("[point({x: 1, y: 2})]")).isEqualTo("LIST<POINT NOT NULL> NOT NULL");
    }

    // Regression: #12395
    /** The controls: the types that are not lists are untouched. */
    @Test
    void typesThatAreNotListsAreUntouched() {
      assertThat(valueType("1")).isEqualTo("INTEGER NOT NULL");
      assertThat(valueType("1.5")).isEqualTo("FLOAT NOT NULL");
      assertThat(valueType("'a'")).isEqualTo("STRING NOT NULL");
      assertThat(valueType("true")).isEqualTo("BOOLEAN NOT NULL");
      assertThat(valueType("null")).isEqualTo("NULL");
      assertThat(valueType("{a: 1}")).isEqualTo("MAP NOT NULL");
      assertThat(valueType("point({x: 1, y: 2})")).isEqualTo("POINT NOT NULL");
      assertThat(valueType("date()")).isEqualTo("DATE NOT NULL");
    }

    // Regression: #12395
    /** An array, which asListOrNull reads as a list, is a list here too: the numeric-array parameter of issue #4284. */
    @Test
    void aPrimitiveArrayIsAListOfItsElementType() {
      assertThat(valueTypeOf(new long[] { 1L, 2L })).isEqualTo("LIST<INTEGER NOT NULL> NOT NULL");
      assertThat(valueTypeOf(new double[] { 1.5d })).isEqualTo("LIST<FLOAT NOT NULL> NOT NULL");
      assertThat(valueTypeOf(new int[0])).isEqualTo("LIST<NOTHING> NOT NULL");
      // and as an element of a list
      assertThat(valueTypeOf(List.of(new long[] { 1L }, new long[] { 2L })))
          .isEqualTo("LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
    }

    // Regression: #12395
    /** The union does not depend on the order the elements come in; the values are the ones Neo4j 5.26.33 answers. */
    @Test
    void theUnionOfNestedListsDoesNotDependOnTheOrderOfTheElements() {
      final String expected = "LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL | LIST<LIST<INTEGER> NOT NULL> NOT NULL> NOT NULL";
      assertThat(valueType("[[[1]], [[1, null]]]")).isEqualTo(expected);
      assertThat(valueType("[[[1, null]], [[1]]]")).isEqualTo(expected);
      // two members with the same key that differ only in the nullability of their elements
      assertThat(valueType("[[1], [1, null]]")).isEqualTo(valueType("[[1, null], [1]]"));
      // different element types are ordered by type, whatever the order of the elements
      assertThat(valueType("[[1], [1.5, null]]")).isEqualTo("LIST<LIST<INTEGER NOT NULL> NOT NULL | LIST<FLOAT> NOT NULL> NOT NULL");
      assertThat(valueType("[[1.5, null], [1]]")).isEqualTo("LIST<LIST<INTEGER NOT NULL> NOT NULL | LIST<FLOAT> NOT NULL> NOT NULL");
    }

    // Regression: #14878
    /**
     * The type of an empty list, LIST&lt;NOTHING&gt;, is absorbed by any other list type: Neo4j normalizes the union of the
     * element types. Every expected value of the #14878 tests is the one Neo4j 5.26 answers.
     */
    @Test
    void theTypeOfAnEmptyListIsAbsorbedByAnotherList() {
      assertThat(valueType("[[1, 2], []]")).isEqualTo("LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[], [1, 2]]")).isEqualTo("LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[null], []]")).isEqualTo("LIST<LIST<NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[{a: 1}], []]")).isEqualTo("LIST<LIST<MAP NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[1], [1.5], []]")).isEqualTo("LIST<LIST<INTEGER NOT NULL> NOT NULL | LIST<FLOAT NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[1], [], null]")).isEqualTo("LIST<LIST<INTEGER NOT NULL>> NOT NULL");
      // at any depth
      assertThat(valueType("[[[1]], []]")).isEqualTo("LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[[1]], [[]]]")).isEqualTo("LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[[]], []]")).isEqualTo("LIST<LIST<LIST<NOTHING> NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[[[1]]], [[[]]]]")).isEqualTo("LIST<LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL> NOT NULL");
    }

    // Regression: #14878
    /** A list with a NOT NULL element type is absorbed by the same list with a nullable one, and so is a list of nulls. */
    @Test
    void aListOfNotNullElementsIsAbsorbedByAListOfNullableOnes() {
      assertThat(valueType("[[1], [1, null]]")).isEqualTo("LIST<LIST<INTEGER> NOT NULL> NOT NULL");
      assertThat(valueType("[[1, null], [1]]")).isEqualTo("LIST<LIST<INTEGER> NOT NULL> NOT NULL");
      assertThat(valueType("[[1], [1, null], [null]]")).isEqualTo("LIST<LIST<INTEGER> NOT NULL> NOT NULL");
      assertThat(valueType("[[null], [1, null]]")).isEqualTo("LIST<LIST<INTEGER> NOT NULL> NOT NULL");
      assertThat(valueType("[[1], [1, null], null]")).isEqualTo("LIST<LIST<INTEGER>> NOT NULL");
      assertThat(valueType("[[{a: 1}], [{b: 1}, null]]")).isEqualTo("LIST<LIST<MAP> NOT NULL> NOT NULL");
    }

    // Regression: #14878
    /** A list whose element types are a subset of the ones of another list is absorbed by it. */
    @Test
    void aListOfFewerElementTypesIsAbsorbedByAListOfMore() {
      assertThat(valueType("[[1, 'a'], [1]]")).isEqualTo("LIST<LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[1, 'a'], [1], ['a']]")).isEqualTo("LIST<LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[1, 'a', null], [1]]")).isEqualTo("LIST<LIST<STRING | INTEGER> NOT NULL> NOT NULL");
      assertThat(valueType("[[null], [1, 'a', null]]")).isEqualTo("LIST<LIST<STRING | INTEGER> NOT NULL> NOT NULL");
      assertThat(valueType("[[1, null], [1, 'a', null]]")).isEqualTo("LIST<LIST<STRING | INTEGER> NOT NULL> NOT NULL");
      assertThat(valueType("[[1], [1, 'a'], null]")).isEqualTo("LIST<LIST<STRING NOT NULL | INTEGER NOT NULL>> NOT NULL");
      assertThat(valueType("[[1, 'a', null], [1, 'a'], ['a', null]]")).isEqualTo("LIST<LIST<STRING | INTEGER> NOT NULL> NOT NULL");
    }

    // Regression: #14878
    /** The controls: neither member encapsulates the other, so both stay. */
    @Test
    void membersThatDoNotEncapsulateEachOtherStay() {
      assertThat(valueType("[[1], [null]]")).isEqualTo("LIST<LIST<NULL> NOT NULL | LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[1], [null], []]")).isEqualTo("LIST<LIST<NULL> NOT NULL | LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[[1]], [null]]")).isEqualTo("LIST<LIST<NULL> NOT NULL | LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[[1]], [[1], null]]"))
          .isEqualTo("LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL | LIST<LIST<INTEGER NOT NULL>> NOT NULL> NOT NULL");
      // NOTHING is absorbed only by another list, not by a type of another kind
      assertThat(valueType("[[1, []]]")).isEqualTo("LIST<LIST<INTEGER NOT NULL | LIST<NOTHING> NOT NULL> NOT NULL> NOT NULL");
    }

    // Regression: #14878
    /**
     * Neo4j compares a list of lists with the whole other list, not with its element type, and only drops a member that
     * a member ordered after it encapsulates. So LIST&lt;LIST&lt;INTEGER&gt;&gt; is dropped next to a list of a union that
     * holds INTEGER, which comes after it, and kept next to LIST&lt;INTEGER&gt;, which comes before it.
     */
    @Test
    void aListOfListsIsComparedWithTheWholeOtherList() {
      assertThat(valueType("[[[1]], [[1, null]]]"))
          .isEqualTo("LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL | LIST<LIST<INTEGER> NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[[1]], [1]]"))
          .isEqualTo("LIST<LIST<INTEGER NOT NULL> NOT NULL | LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[1, 'a'], [[1]]]")).isEqualTo("LIST<LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[1, 'a'], [[1]], [true]]"))
          .isEqualTo("LIST<LIST<BOOLEAN NOT NULL> NOT NULL | LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[[2]], [point({x: 1, y: 2})], [2, {a: 1}]]"))
          .isEqualTo("LIST<LIST<POINT NOT NULL> NOT NULL | LIST<INTEGER NOT NULL | MAP NOT NULL> NOT NULL> NOT NULL");
    }

    // Regression: #14878
    /** A list of one element type comes before a list of a union of them, whatever the types. */
    @Test
    void aListOfOneTypeComesBeforeAListOfAUnion() {
      assertThat(valueType("[[1, 'a'], [1, null]]"))
          .isEqualTo("LIST<LIST<INTEGER> NOT NULL | LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[1, 'a'], [1.5, null]]"))
          .isEqualTo("LIST<LIST<FLOAT> NOT NULL | LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[1, 1.5], [1, null]]"))
          .isEqualTo("LIST<LIST<INTEGER> NOT NULL | LIST<INTEGER NOT NULL | FLOAT NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[[1]], [[1, 'a']]]")).isEqualTo(
          "LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL | LIST<LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[[1]], [['a']], [[1], ['a']]]")).isEqualTo(
          "LIST<LIST<LIST<STRING NOT NULL> NOT NULL> NOT NULL | LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL"
              + " | LIST<LIST<STRING NOT NULL> NOT NULL | LIST<INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[[[1, 'a']], [[1], ['a']]]")).isEqualTo(
          "LIST<LIST<LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL"
              + " | LIST<LIST<STRING NOT NULL> NOT NULL | LIST<INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL");
      assertThat(valueType("[date('2020-01-01'), [], 1, [2]]"))
          .isEqualTo("LIST<INTEGER NOT NULL | DATE NOT NULL | LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
    }

    // Regression: #14878, #15011
    /**
     * A Java value the language has no type for is ANY (#15011), and ANY is the supertype of every type, so a union that holds it is
     * ANY whatever the order of the elements, inside a list or a union as well. A DECIMAL is a FLOAT.
     */
    @Test
    void typesTheOrderDoesNotNameDoNotDependOnTheOrderOfTheElements() {
      final BigDecimal decimal = new BigDecimal("1.5");
      final UUID uuid = new UUID(1L, 2L);
      assertThat(CypherFunctionHelper.cypherValueType(List.of(uuid, decimal))).isEqualTo("LIST<ANY NOT NULL> NOT NULL");
      assertThat(CypherFunctionHelper.cypherValueType(List.of(decimal, uuid))).isEqualTo("LIST<ANY NOT NULL> NOT NULL");
      assertThat(CypherFunctionHelper.cypherValueType(List.of(decimal, 1L))).isEqualTo("LIST<INTEGER NOT NULL | FLOAT NOT NULL> NOT NULL");

      final String lists = "LIST<LIST<ANY NOT NULL> NOT NULL> NOT NULL";
      assertThat(CypherFunctionHelper.cypherValueType(List.of(List.of(uuid), List.of(decimal)))).isEqualTo(lists);
      assertThat(CypherFunctionHelper.cypherValueType(List.of(List.of(decimal), List.of(uuid)))).isEqualTo(lists);

      // a list of a union is a list of ANY too
      final String unions = "LIST<LIST<ANY NOT NULL> NOT NULL> NOT NULL";
      assertThat(CypherFunctionHelper.cypherValueType(List.of(List.of(1L, uuid), List.of(1L, decimal)))).isEqualTo(unions);
      assertThat(CypherFunctionHelper.cypherValueType(List.of(List.of(1L, decimal), List.of(1L, uuid)))).isEqualTo(unions);
      // at any depth
      assertThat(CypherFunctionHelper.cypherValueType(List.of(List.of(List.of(uuid)), List.of(List.of(1L)))))
          .isEqualTo("LIST<LIST<LIST<ANY NOT NULL> NOT NULL> NOT NULL> NOT NULL");
    }

    private String valueType(final String expression) {
      try (final ResultSet rs = database.query("cypher", "RETURN valueType(" + expression + ") AS v")) {
        assertThat(rs.hasNext()).as("no row for: %s", expression).isTrue();
        return (String) rs.next().getProperty("v");
      }
    }

    private String valueTypeOf(final Object parameter) {
      try (final ResultSet rs = database.query("cypher", "RETURN valueType($xs) AS v", Map.of("xs", parameter))) {
        assertThat(rs.hasNext()).isTrue();
        return (String) rs.next().getProperty("v");
      }
    }
  }

  // Regression: #14645
  /**
   * Issue #14645: an exact integer past the 64-bit range (a BIGDECIMAL or BigInteger parameter) was wrapped
   * to its low 64 bits by {@code toInteger()}, {@code toIntegerOrNull()}, {@code toIntegerList()}, {@code convert.toInteger()} and
   * {@code duration()}: 2^64 + 1 became 1. It is refused (or null where the function answers null for what it cannot convert).
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class ToIntegerBeyondLongRange extends TestHelper {
    private static final List<Number> BEYOND = List.of(new BigDecimal("18446744073709551617"), new BigDecimal("9223372036854775808"),
        new BigDecimal("-9223372036854775809"), new BigInteger("18446744073709551617"), new BigDecimal("1e400"));

    @Test
    void toIntegerRefusesAnExactIntegerBeyondTheLongRange() {
      for (final Number x : BEYOND)
        assertThatThrownBy(() -> value("RETURN toInteger($x) AS v", x)).as(x.toString())//
            .isInstanceOf(CommandSemanticException.class)//
            .hasMessageContaining("is too large");
    }

    @Test
    void toIntegerOrNullAndListAnswerNull() {
      for (final Number x : BEYOND) {
        assertThat(value("RETURN toIntegerOrNull($x) AS v", x)).as(x.toString()).isNull();
        assertThat(value("RETURN toIntegerList([$x, 2]) AS v", x)).as(x.toString()).isEqualTo(Arrays.asList(null, 2L));
        assertThat(value("RETURN convert.toInteger($x) AS v", x)).as(x.toString()).isNull();
      }
    }

    @Test
    void durationRefusesAFieldBeyondTheLongRange() {
      for (final Number x : BEYOND)
        for (final String field : new String[] { "days", "months", "seconds", "milliseconds" })
          assertThatThrownBy(() -> value("RETURN duration({" + field + ": $x}) AS v", x)).as(field + ": " + x)//
              .isInstanceOf(ArithmeticErrorException.class);
      assertThatThrownBy(() -> value("RETURN duration({days: $x, hours: 1}) AS v", new BigDecimal("18446744073709551617")))//
          .isInstanceOf(ArithmeticErrorException.class);
    }

    @Test
    void aLookupByAnIntegerBeyondTheLongRangeDoesNotFindTheWrappedId() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:P {id: 2})"));
      assertThat(value("MATCH (p:P {id: toIntegerOrNull($x)}) RETURN count(p) AS v", new BigDecimal("18446744073709551617"))).isEqualTo(0L);
    }

    @Test
    void valuesInsideTheRangeAreStillConverted() {
      assertThat(value("RETURN toInteger($x) AS v", new BigDecimal("9223372036854775807"))).isEqualTo(Long.MAX_VALUE);
      assertThat(value("RETURN toInteger($x) AS v", new BigDecimal("-9223372036854775808"))).isEqualTo(Long.MIN_VALUE);
      assertThat(value("RETURN toInteger($x) AS v", new BigInteger("42"))).isEqualTo(42L);
      assertThat(value("RETURN convert.toInteger($x) AS v", new BigDecimal("42"))).isEqualTo(42L);
      assertThat(value("RETURN toString(duration({days: $x})) AS v", new BigDecimal("9223372036854775807"))).isEqualTo("P9223372036854775807D");
      // a float past the range still saturates, as Neo4j's toInteger() does
      assertThat(value("RETURN toInteger(1e19) AS v", null)).isEqualTo(Long.MAX_VALUE);
    }

    private Object value(final String query, final Object x) {
      try (final ResultSet rs = x == null ? database.query("opencypher", query) : database.query("opencypher", query, Map.of("x", x))) {
        return rs.next().getProperty("v");
      }
    }
  }

  // Regression: #14084
  /**
   * Regression test for issue #14084: the text of {@code toInteger()} (and of {@code toIntegerOrNull()}, of
   * {@code toIntegerList()} and of {@code toFloat()}) is read the way the reference implementation reads it.
   * <p>
   * The expected values follow Neo4j 2025.10.1 (Cypher 5.25), not the 5.26 LTS, which parses a text as it is written:
   * <ul>
   *   <li>{@code toInteger(' 12 ')} is {@code 12}: the surrounding whitespace is not part of the number</li>
   *   <li>{@code toInteger('0x10')} is {@code 16} and {@code toFloat('0x10')} is {@code 16.0}: the hexadecimal
   *   form is read too</li>
   *   <li>{@code toInteger('not a number')} is still {@code null}</li>
   * </ul>
   */
  @Nested
  class ToIntegerTrimsText extends TestHelper {
    @Test
    void anIntegerTextIsTrimmed() {
      assertThat(single("RETURN toInteger(' 12 ') AS r")).isEqualTo(12L);
      assertThat(single("RETURN toInteger('12 ') AS r")).isEqualTo(12L);
      assertThat(single("RETURN toInteger(' 12') AS r")).isEqualTo(12L);
      assertThat(single("RETURN toInteger('\\t12\\n') AS r")).isEqualTo(12L);
      assertThat(single("RETURN toInteger('  1e3  ') AS r")).isEqualTo(1000L);
      assertThat(single("RETURN toInteger(' 12.5 ') AS r")).isEqualTo(12L);
      assertThat(single("RETURN toInteger(' -12 ') AS r")).isEqualTo(-12L);
    }

    @Test
    void theOrNullAndListFormsTrimTheTextToo() {
      assertThat(single("RETURN toIntegerOrNull(' 12 ') AS r")).isEqualTo(12L);
      assertThat(list("RETURN toIntegerList([' 12 ']) AS r")).containsExactly(12L);
      assertThat(list("RETURN toIntegerList([' 12 ', 'not a number']) AS r")).containsExactly(12L, null);
    }

    @Test
    void theHexadecimalFormIsRead() {
      assertThat(single("RETURN toInteger('0x10') AS r")).isEqualTo(16L);
      assertThat(single("RETURN toInteger(' 0x10 ') AS r")).isEqualTo(16L);
      assertThat(single("RETURN toInteger('-0x10') AS r")).isEqualTo(-16L);
      assertThat(single("RETURN toInteger('0x7fffffffffffffff') AS r")).isEqualTo(Long.MAX_VALUE);
      assertThat(single("RETURN toFloat('0x10') AS r")).isEqualTo(16.0d);
      assertThat(single("RETURN toFloat(' 0x10 ') AS r")).isEqualTo(16.0d);
    }

    @Test
    void aHexadecimalTextThatIsNotOneIsNotANumber() {
      assertThat(single("RETURN toInteger('0x') AS r")).isNull();
      assertThat(single("RETURN toInteger('0X10') AS r")).isNull();
      assertThat(single("RETURN toInteger('0xzz') AS r")).isNull();
      assertThat(single("RETURN toInteger('#10') AS r")).isNull();
      // a value that does not fit a long is not a number
      assertThat(single("RETURN toInteger('0x8000000000000000') AS r")).isNull();
    }

    @Test
    void aTextThatIsNotANumberIsStillNull() {
      assertThat(single("RETURN toInteger('not a number') AS r")).isNull();
      assertThat(single("RETURN toInteger('12abc') AS r")).isNull();
      assertThat(single("RETURN toInteger('') AS r")).isNull();
      assertThat(single("RETURN toInteger('4 2') AS r")).isNull();
      assertThat(single("RETURN toInteger(' ') AS r")).isNull();
    }

    /** The padded and the unpadded form of one out of range text differ, as they do on Neo4j 2025.10.1. */
    @Test
    void aPaddedFloatTextOutOfRangeSaturates() {
      assertThat(single("RETURN toInteger(' 1e19 ') AS r")).isEqualTo(Long.MAX_VALUE);
      assertThat(single("RETURN toInteger('1e19 ') AS r")).isEqualTo(Long.MAX_VALUE);
      assertThat(single("RETURN toInteger(' -1e19 ') AS r")).isEqualTo(Long.MIN_VALUE);
      assertThat(single("RETURN toInteger(' 9223372036854775807.9 ') AS r")).isEqualTo(Long.MAX_VALUE);
      // a decimal point or an exponent makes a float, however the digits and the exponent add up
      assertThat(single("RETURN toInteger(' 12345678901234567890.0 ') AS r")).isEqualTo(Long.MAX_VALUE);
      assertThat(single("RETURN toInteger(' 12345678901234567890e0 ') AS r")).isEqualTo(Long.MAX_VALUE);
      assertThat(single("RETURN toInteger(' 9.223372036854775808E18 ') AS r")).isEqualTo(Long.MAX_VALUE);
      assertThat(single("RETURN toInteger(' -9.223372036854775809e18 ') AS r")).isEqualTo(Long.MIN_VALUE);
    }

    @Test
    void aPaddedIntegerTextOutOfRangeIsNotANumber() {
      assertThat(single("RETURN toInteger(' 9223372036854775808 ') AS r")).isNull();
      assertThat(single("RETURN toInteger(' -9223372036854775809 ') AS r")).isNull();
      assertThat(single("RETURN toInteger(' 12345678901234567890 ') AS r")).isNull();
      assertThat(single("RETURN toInteger(' -12345678901234567890 ') AS r")).isNull();
      assertThat(single("RETURN toInteger(' 12345678901234567890. ') AS r")).isNull();
      assertThat(single("RETURN toInteger(' -9223372036854775808 ') AS r")).isEqualTo(Long.MIN_VALUE);
    }

    @Test
    void anUnpaddedTextOutOfRangeIsStillAnError() {
      for (final String text : List.of("1e19", "-1e19", "12345678901234567890", "12345678901234567890e0"))
        assertThatThrownBy(() -> single("RETURN toInteger('" + text + "') AS r")).hasMessageContaining("is too large");
    }

    @Test
    void theOrNullAndListFormsReadATextOutOfRangeAsToIntegerDoes() {
      assertThat(single("RETURN toIntegerOrNull(' 1e19 ') AS r")).isEqualTo(Long.MAX_VALUE);
      assertThat(single("RETURN toIntegerOrNull(' 12345678901234567890 ') AS r")).isNull();
      assertThat(single("RETURN toIntegerOrNull('12345678901234567890') AS r")).isNull();
      assertThat(single("RETURN toIntegerOrNull('1e19') AS r")).isNull();
      assertThat(list("RETURN toIntegerList([' 1e19 ', ' -1e19 ', ' 12345678901234567890 ', '12345678901234567890', '1e19']) AS r"))
          .containsExactly(Long.MAX_VALUE, Long.MIN_VALUE, null, null, null);
    }

    @Test
    void theHexadecimalFormCoversTheWholeLongRange() {
      assertThat(single("RETURN toInteger('-0x8000000000000000') AS r")).isEqualTo(Long.MIN_VALUE);
      assertThat(single("RETURN toFloat('-0x8000000000000000') AS r")).isEqualTo((double) Long.MIN_VALUE);
      assertThat(single("RETURN toInteger('-0x8000000000000001') AS r")).isNull();
      assertThat(single("RETURN toInteger('0xffffffffffffffff') AS r")).isNull();
      assertThat(single("RETURN toInteger('0x10000000000000000') AS r")).isNull();
      assertThat(single("RETURN toInteger('0x0000000000000000000010') AS r")).isEqualTo(16L);
      assertThat(single("RETURN toInteger('0xaBcDeF') AS r")).isEqualTo(0xABCDEFL);
      // fullwidth digits, which Neo4j 2025.10.1 reads too
      assertThat(single("toInteger", "0x\uFF11\uFF10")).isEqualTo(16L);
    }

    @Test
    void aSignedHexadecimalTextTakesOnlyALeadingMinus() {
      for (final String text : List.of("+0x10", " +0x10 ", "0x+10", "0x-10", "-0x-10", "--0x10", "-0x")) {
        assertThat(single("toInteger", text)).as(text).isNull();
        assertThat(single("toFloat", text)).as(text).isNull();
      }
    }

    @Test
    void toFloatReadsTheHexadecimalFormAndKeepsItsOtherForms() {
      assertThat(single("RETURN toFloat('-0x10') AS r")).isEqualTo(-16.0d);
      assertThat(single("RETURN toFloat('0X10') AS r")).isNull();
      assertThat(single("RETURN toFloat('0x') AS r")).isNull();
      assertThat(single("RETURN toFloat('0x8000000000000000') AS r")).isNull();
      assertThat(single("RETURN toFloatOrNull(' 0x10 ') AS r")).isEqualTo(16.0d);
      assertThat(list("RETURN toFloatList(['0x10', '0X10']) AS r")).containsExactly(16.0d, null);
      // the forms Double.parseDouble() reads, which Neo4j reads as well
      assertThat(single("RETURN toFloat('0x1p3') AS r")).isEqualTo(8.0d);
      assertThat(single("RETURN toFloat(' 1d ') AS r")).isEqualTo(1.0d);
      assertThat((Double) single("RETURN toFloat(' NaN ') AS r")).isNaN();
    }

    /**
     * Only the characters {@link String#trim()} strips are surrounding whitespace. Neo4j 5.26 answers {@code null} for these
     * texts too, while 2025.10.1 answers 12: a known difference from the latter.
     */
    @Test
    void aNonAsciiSpaceIsNotTrimmed() {
      assertThat(single("toInteger", "\u00A012")).isNull();
      assertThat(single("toInteger", "\u300012")).isNull();
      assertThat(single("toFloat", "\u300012")).isNull();
    }

    private Object single(final String function, final String text) {
      try (final ResultSet rs = database.query("opencypher", "RETURN " + function + "($text) AS r", Map.of("text", text))) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    @SuppressWarnings("unchecked")
    private List<Object> list(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return (List<Object>) rs.next().getProperty("r");
      }
    }
  }

  /**
   * {@code toString()}, {@code toInteger()}, {@code toFloat()} and {@code toBoolean()} of a value of a kind they do not convert, read at run time (a list
   * property, a node), is a {@link TypeMismatchException}: the engine's type error, which Bolt answers as Neo4j's
   * {@code Neo.ClientError.Statement.TypeError} (the driver's {@code CypherTypeError}, which neo4j-graphrag and langchain-neo4j catch around their
   * enhanced-schema query). It was a {@code CommandSemanticException}, which Bolt answers as {@code SemanticError}. HTTP answers 400 for both.
   */
  // Regression: #13726
  @Nested
  class ConversionOfAnUnconvertibleKind extends TestHelper {
    @BeforeEach
    void createData() {
      database.command("sql", "CREATE VERTEX TYPE T IF NOT EXISTS");
      database.transaction(() -> database.command("opencypher", "CREATE (:T {v: [1, 2], m: 'x'})"));
    }

    private void run(final String query) {
      try (final ResultSet result = database.query("opencypher", query)) {
        while (result.hasNext())
          result.next();
      }
    }

    @Test
    void aListPropertyIsATypeError() {
      for (final String function : List.of("toString", "toInteger", "toFloat", "toBoolean"))
        assertThatThrownBy(() -> run("MATCH (n:T) RETURN " + function + "(n.v) AS x"))
            .as(function)
            .isInstanceOf(TypeMismatchException.class)
            .hasMessageContaining(function + "() cannot convert");
    }

    @Test
    void aMapAndANodeAreATypeError() {
      assertThatThrownBy(() -> run("MATCH (n:T) RETURN toString({a: n.m}) AS x")).isInstanceOf(TypeMismatchException.class);
      assertThatThrownBy(() -> run("MATCH (n:T) RETURN toString(n) AS x")).isInstanceOf(TypeMismatchException.class);
      assertThatThrownBy(() -> run("MATCH (n:T) RETURN toBoolean(n) AS x")).isInstanceOf(TypeMismatchException.class);
    }

    @Test
    void theErrorIsAClientErrorOnEveryProtocol() {
      try {
        run("MATCH (n:T) RETURN toString(n.v) AS x");
      } catch (final RuntimeException e) {
        assertThat(ErrorCategory.of(e)).isEqualTo(ErrorCategory.VALIDATION);
        return;
      }
      throw new AssertionError("toString of a list property must be refused");
    }

    /**
     * OPTIONAL suppresses "no rows", not a bad argument type (issue #5602). {@code apoc.convert.toString()} runs
     * {@code toString()} and, unlike it, can be called through CALL: its type error is raised inside OPTIONAL CALL as well, and
     * keeps its class outside it, instead of being answered as a null row or wrapped as a server fault.
     */
    @Test
    void aTypeErrorIsNotSwallowedByOptionalCall() {
      for (final String call : List.of("OPTIONAL CALL", "CALL"))
        assertThatThrownBy(() -> run("MATCH (n:T) " + call + " apoc.convert.toString(n.v) RETURN n.m AS m"))
            .as(call)
            .isInstanceOf(TypeMismatchException.class)
            .hasMessageContaining("toString() cannot convert");
    }

    @Test
    void theOrNullVariantsStillAnswerNull() {
      for (final String function : List.of("toStringOrNull", "toIntegerOrNull", "toFloatOrNull", "toBooleanOrNull"))
        try (final ResultSet result = database.query("opencypher", "MATCH (n:T) RETURN " + function + "(n.v) AS x")) {
          assertThat(result.next().<Object>getProperty("x")).as(function).isNull();
        }
    }

    @Test
    void convertibleValuesStillConvert() {
      try (final ResultSet result = database.query("opencypher",
          "MATCH (n:T) RETURN toString(n.m) AS s, toInteger('12') AS i, toFloat('1.5') AS f, toBoolean('true') AS b")) {
        final var row = result.next();
        assertThat(row.<String>getProperty("s")).isEqualTo("x");
        assertThat(row.<Long>getProperty("i")).isEqualTo(12L);
        assertThat(row.<Double>getProperty("f")).isEqualTo(1.5);
        assertThat(row.<Boolean>getProperty("b")).isTrue();
      }
    }
  }
}
