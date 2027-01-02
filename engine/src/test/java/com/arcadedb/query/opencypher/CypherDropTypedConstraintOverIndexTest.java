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
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15553: dropping a type constraint over a property an index uses left the property declared with the type of the constraint, so
 * every later write was still converted to it ({@code 3.5} stored as {@code 3}).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherDropTypedConstraintOverIndexTest extends TestHelper {
  private static final String UNIQUE = "CREATE CONSTRAINT u FOR (n:P) REQUIRE n.v IS UNIQUE";
  private static final String INDEX  = "CREATE INDEX i FOR (n:P) ON (n.v)";

  @Test
  void theIssue() {
    command("CREATE (n:P {v: 2})");
    command(UNIQUE);
    command("CREATE CONSTRAINT t FOR (n:P) REQUIRE n.v IS TYPED INTEGER");
    command("DROP CONSTRAINT t");

    assertThat(column("SHOW CONSTRAINTS YIELD name RETURN name AS v")).containsExactly("u");
    assertThat(column("CREATE (n:P {v: 3.5}) RETURN n.v AS v")).containsExactly(3.5);
    assertThat(type().existsProperty("v")).isFalse();
  }

  /** Before the constraint, under it and after it; the index built before the property is declared, and after. */
  @ParameterizedTest
  @CsvSource({
      "INTEGER,          false, 1, 2, 3.5",
      "INTEGER,          true,  1, 2, 3.5",
      "FLOAT,            false, 1.0, 2.0, \"'text'\"",
      "FLOAT,            true,  1.0, 2.0, \"'text'\"",
      "FLOAT,            false, 1.25, 1.0E20, 7",
      "FLOAT,            true,  1.25, 1.0E20, 7",
      "STRING,           false, \"'1'\", \"'2.0'\", 3.5",
      "STRING,           true,  \"'1'\", \"'2.0'\", 3.5",
      "BOOLEAN,          false, true, false, 3.5",
      "BOOLEAN,          true,  true, false, 3.5",
      "DATE,             false, date('2024-01-01'), date('2024-01-02'), 3.5",
      "DATE,             true,  date('2024-01-01'), date('2024-01-02'), 3.5",
      "LOCAL DATETIME,   false, localdatetime('2024-01-01T10:00:00'), localdatetime('2024-01-01T10:00:00.123456'), 3.5",
      "LOCAL DATETIME,   true,  localdatetime('2024-01-01T10:00:00'), localdatetime('2024-01-01T10:00:00.123456'), 3.5",
      "ZONED DATETIME,   false, datetime('2024-01-01T10:00:00Z'), datetime('2024-01-01T10:00:00.5+02:00'), 3.5",
      "ZONED DATETIME,   true,  datetime('2024-01-01T10:00:00Z'), datetime('2024-01-01T10:00:00.5+02:00'), 3.5",
      "DURATION,         false, duration('P1D'), duration('PT36H'), 3.5",
      "DURATION,         true,  duration('P1D'), duration('PT36H'), 3.5",
      "LIST<INTEGER NOT NULL>, false, '[1, 2]', '[3]', 3.5",
      "LIST<INTEGER NOT NULL>, true,  '[1, 2]', '[3]', 3.5",
      "LIST<FLOAT NOT NULL>,   false, '[1.0, 2.0]', '[3.0]', 3.5",
      "LIST<FLOAT NOT NULL>,   true,  '[1.0, 2.0]', '[3.0]', 3.5" })
  void uniquenessAndLookupsHoldForEveryValue(final String cypherType, final boolean typedFirst, final String first, final String second,
      final String third) {
    final String typed = "CREATE CONSTRAINT t FOR (n:P) REQUIRE n.v IS :: " + cypherType;
    command("CREATE (n:P {v: " + first + "})");
    command(typedFirst ? typed : UNIQUE);
    command(typedFirst ? UNIQUE : typed);
    assertHeldOnce(first);
    command("CREATE (n:P {v: " + second + "})");
    assertHeldOnce(first, second);

    command("DROP CONSTRAINT t");
    assertThat(type().existsProperty("v")).isFalse();
    assertHeldOnce(first, second);
    command("CREATE (n:P {v: " + third + "})");
    assertHeldOnce(first, second, third);

    reopenDatabase();
    assertThat(type().existsProperty("v")).isFalse();
    assertHeldOnce(first, second, third);

    // the entries written under the constraint are found when their records go: none is left to refuse the value again
    for (final String value : List.of(first, second, third)) {
      command("MATCH (n:P) WHERE n.v = " + value + " SET n.v = 'moved'");
      command("CREATE (n:P {v: " + value + "})");
      command("MATCH (n:P) WHERE n.v = 'moved' DELETE n");
    }
    assertHeldOnce(first, second, third);

    command("DROP CONSTRAINT u");
    assertThat(type().getAllIndexes(false)).isEmpty();
    command("CREATE (n:P {v: " + first + "})");
  }

  /** One number is one key whatever type it was written with, under the constraint and once it is gone. */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void anIntegerAndTheEqualFloatStayOneKey(final boolean typedFirst) {
    final String typed = "CREATE CONSTRAINT t FOR (n:P) REQUIRE n.v IS :: FLOAT";
    command(typedFirst ? typed : UNIQUE);
    command(typedFirst ? UNIQUE : typed);
    command("CREATE (n:P {v: 3.0})");
    assertHeldOnce("3.0", "3");
    command("DROP CONSTRAINT t");
    assertHeldOnce("3.0", "3");
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aRangeIsAnsweredByTheNumbers(final boolean typedFirst) {
    final String typed = "CREATE CONSTRAINT t FOR (n:P) REQUIRE n.v IS :: INTEGER";
    command(typedFirst ? typed : INDEX);
    command(typedFirst ? INDEX : typed);
    command("UNWIND [5, 10, 100] AS v CREATE (n:P {v: v})");
    assertThat(column("MATCH (n:P) WHERE n.v > 6 RETURN n.v AS v ORDER BY v")).containsExactly(10L, 100L);
    command("DROP CONSTRAINT t");
    command("CREATE (n:P {v: 6.5})");
    assertThat(column("MATCH (n:P) WHERE n.v > 6 RETURN n.v AS v ORDER BY v")).containsExactly(6.5, 10L, 100L);
    assertThat(((TypeIndex) database.getSchema().getIndexByName("i")).isUnique()).isFalse();
  }

  /** An index built over the declaration of another property keeps the keys of that one. */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aCompositeUniqueConstraint(final boolean typedFirst) {
    database.command("sql", "CREATE VERTEX TYPE P").close();
    database.command("sql", "CREATE PROPERTY P.k LONG").close();
    final String typed = "CREATE CONSTRAINT t FOR (n:P) REQUIRE n.v IS :: INTEGER";
    final String unique = "CREATE CONSTRAINT u FOR (n:P) REQUIRE (n.k, n.v) IS UNIQUE";
    command(typedFirst ? typed : unique);
    command(typedFirst ? unique : typed);
    command("CREATE (n:P {k: 1, v: 3})");

    command("DROP CONSTRAINT t");
    assertThat(index().getKeyTypes()).containsExactly(Type.LONG, Type.STRING);
    command("CREATE (n:P {k: 1, v: 3.5})");
    command("CREATE (n:P {k: 2, v: 3})");
    assertThat(column("MATCH (n:P) WHERE n.k = 1 AND n.v = 3.5 RETURN n.v AS v")).containsExactly(3.5);
    assertThat(column("MATCH (n:P) WHERE n.k = 1 AND n.v = 3 RETURN n.v AS v")).containsExactly(3L);
    assertThatThrownBy(() -> command("CREATE (n:P {k: 1, v: 3})")).hasStackTraceContaining("Duplicated key");
    assertThat(type().existsProperty("k")).isTrue();
  }

  /** A sub type's index on the property it inherits. */
  @Test
  void anIndexOfASubTypeIsBuiltAgainToo() {
    command("CREATE CONSTRAINT t FOR (n:P) REQUIRE n.v IS :: INTEGER");
    database.command("sql", "CREATE VERTEX TYPE Below EXTENDS P").close();
    command("CREATE CONSTRAINT below FOR (n:Below) REQUIRE n.v IS UNIQUE");
    command("CREATE (n:Below {v: 3})");

    command("DROP CONSTRAINT t");
    assertThat(type().existsProperty("v")).isFalse();
    assertThat(column("CREATE (n:Below {v: 3.5}) RETURN n.v AS v")).containsExactly(3.5);
    assertThat(column("MATCH (n:Below) WHERE n.v = 3 RETURN n.v AS v")).containsExactly(3L);
    assertThatThrownBy(() -> command("CREATE (n:Below {v: 3})")).hasStackTraceContaining("Duplicated key");
  }

  @Test
  void aHashAndAFullTextIndexDoNotKeepTheDeclaration() {
    command("CREATE CONSTRAINT t FOR (n:P) REQUIRE n.v IS :: INTEGER");
    command("CREATE CONSTRAINT x FOR (n:P) REQUIRE n.text IS :: STRING");
    database.command("sql", "CREATE INDEX ON P (v) UNIQUE_HASH").close();
    database.command("sql", "CREATE INDEX ON P (text) FULL_TEXT").close();
    command("CREATE (n:P {v: 3, text: 'hello world'})");

    command("DROP CONSTRAINT t");
    command("DROP CONSTRAINT x");
    assertThat(type().getProperties()).isEmpty();
    command("CREATE (n:P {v: 3.5, text: 4})");
    assertHeldOnce("3", "3.5");
    try (final ResultSet rs = database.query("sql", "SELECT v FROM P WHERE SEARCH_INDEX('P[text]', 'hello') = true")) {
      assertThat(rs.next().<Long>getProperty("v")).isEqualTo(3L);
    }
  }

  /** What still requires the property to be declared keeps the declaration, until it goes as well. */
  @Test
  void aConstraintThatNeedsTheDeclarationTakesItOver() {
    command(UNIQUE);
    command("CREATE CONSTRAINT t FOR (n:P) REQUIRE n.v IS :: INTEGER");
    command("CREATE CONSTRAINT nn FOR (n:P) REQUIRE n.v IS NOT NULL");

    command("DROP CONSTRAINT t");
    assertThat(type().getProperty("v").isMandatory()).isTrue();
    command("DROP CONSTRAINT nn");
    assertThat(type().existsProperty("v")).isFalse();
    assertThat(column("CREATE (n:P {v: 3.5}) RETURN n.v AS v")).containsExactly(3.5);
  }

  /** Two values the declared type tells apart and their text does not: the index is put back, over the declaration. */
  @Test
  void anIndexThatCannotBeBuiltAgainKeepsTheDeclaration() {
    command("CREATE CONSTRAINT t FOR (n:P) REQUIRE n.v IS :: LIST<ANY>");
    command(UNIQUE);
    command("CREATE (n:P {v: ['1']})");
    command("CREATE (n:P {v: [1]})");
    final String name = index().getName();

    command("DROP CONSTRAINT t");
    assertThat(column("SHOW CONSTRAINTS YIELD name RETURN name AS v")).containsExactly("u");
    assertThat(type().getProperty("v").getType()).isEqualTo(Type.LIST);
    assertThat(index().getName()).isEqualTo(name);
    assertThat(index().getKeyTypes()).containsExactly(Type.LIST);
    assertThatThrownBy(() -> command("CREATE (n:P {v: [1]})")).hasStackTraceContaining("Duplicated key");

    command("DROP CONSTRAINT u");
    assertThat(type().existsProperty("v")).isFalse();
  }

  /** SQL DROP PROPERTY goes on refusing a property an index uses, whatever the keys of the index. */
  @Test
  void sqlDropPropertyIsStillRefused() {
    command(UNIQUE);
    command("CREATE CONSTRAINT t FOR (n:P) REQUIRE n.v IS :: INTEGER");
    assertThatThrownBy(() -> database.command("sql", "DROP PROPERTY P.v").close()).hasStackTraceContaining("index");
    assertThatThrownBy(() -> type().dropProperty("v")).isInstanceOf(SchemaException.class);
    assertThat(type().existsProperty("v")).isTrue();
  }

  /** The values are stored under the caller's open transaction, and the drop sees them. */
  @Test
  void insideATransaction() {
    command("CREATE CONSTRAINT t FOR (n:P) REQUIRE n.v IS :: INTEGER");
    command(UNIQUE);
    database.transaction(() -> {
      command("CREATE (n:P {v: 3})");
      command("DROP CONSTRAINT t");
      command("CREATE (n:P {v: 3.5})");
    });
    assertHeldOnce("3", "3.5");
  }

  /** The async workers hold a batch open: the drop waits for it before it takes the lock they commit under. */
  @Test
  @Timeout(120)
  void whileTheAsyncExecutorHoldsABatch() {
    command("CREATE CONSTRAINT t FOR (n:P) REQUIRE n.v IS :: INTEGER");
    command(UNIQUE);
    database.async().createRecord(database.newVertex("P").set("v", 3), null);
    command("DROP CONSTRAINT t");
    database.async().waitCompletion();
    command("CREATE (n:P {v: 3.5})");
    assertHeldOnce("3", "3.5");
  }

  private TypeIndex index() {
    return type().getAllIndexes(false).iterator().next();
  }

  private void assertHeldOnce(final String... values) {
    for (final String value : values) {
      assertThat(column("MATCH (n:P) WHERE n.v = " + value + " RETURN count(n) AS v")).as("lookup of %s", value).containsExactly(1L);
      assertThatThrownBy(() -> command("CREATE (n:P {v: " + value + "})")).as("duplicate of %s", value)
          .hasStackTraceContaining("Duplicated key");
    }
  }

  private DocumentType type() {
    return database.getSchema().getType("P");
  }

  private void command(final String cypher) {
    database.command("opencypher", cypher).close();
  }

  private List<Object> column(final String cypher) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        values.add(rs.next().getProperty("v"));
    }
    return values;
  }
}
