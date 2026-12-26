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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.index.lsm.LegacyKeyIndexes;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.sql.executor.QueryOperatorEquals;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for a value written to a property: a list a protocol read from untyped text is that text wherever it
 * becomes a STRING, and a value written to an OFFSET_TIME, LOCAL_TIME or DURATION property is converted to the declared
 * kind or refused with an error naming the property.
 */
class PropertyValueCoercionTest {
  /**
   * Regression tests for #12711: a value a protocol read as a list from text whose type the client left unspecified (a Postgres
   * parameter of OID 0 that is a well-formed array literal) is the text it was sent as wherever it becomes a STRING: stored into a
   * STRING property, or compared with a string. Where a list is wanted it stays the list.
   */
  @Nested
  class SourceTextConversion extends TestHelper {

    private static final class ListFromText extends ArrayList<Object> implements SourceText {
      private final String text;

      private ListFromText(final String text, final List<Object> elements) {
        super(elements);
        this.text = text;
      }

      @Override
      public String sourceText() {
        return text;
      }
    }

    // Regression: #12711
    @Test
    void convertedToAStringItIsTheTextItWasReadFrom() {
      final DocumentType type = database.getSchema().createDocumentType("T12711");
      final Property property = type.createProperty("s", Type.STRING);

      final ListFromText value = new ListFromText("{a,b}", List.of("a", "b"));
      assertThat(Type.convert(database, value, String.class, property)).isEqualTo("{a,b}");
      // without a property: the conversion a comparison with a string makes
      assertThat(Type.convert(database, value, String.class)).isEqualTo("{a,b}");
      assertThat(Type.convert(database, new ListFromText("{}", List.of()), String.class, property)).isEqualTo("{}");
      // a plain list keeps its own rendering
      assertThat(Type.convert(database, List.of("a", "b"), String.class, property)).isEqualTo("[a, b]");
    }

    // Regression: #12711
    @Test
    void comparedWithAStringItIsTheTextItWasReadFrom() {
      final ListFromText value = new ListFromText("{a,b}", List.of("a", "b"));
      assertThat(QueryOperatorEquals.equals("{a,b}", value)).isTrue();
      assertThat(QueryOperatorEquals.equals("[a, b]", value)).isFalse();
      // against a list it is still the list it was read as
      assertThat(QueryOperatorEquals.equals(List.of("a", "b"), value)).isTrue();
    }

    // Regression: #12711
    @Test
    void aStringPropertyStoresTheTextAndAnUndeclaredOneTheList() {
      database.getSchema().createDocumentType("T12711").createProperty("s", Type.STRING);

      database.transaction(() -> {
        database.command("sql", "INSERT INTO T12711 SET k = 1, s = ?", new ListFromText("{name}", List.of("name")));
        database.command("sql", "INSERT INTO T12711 SET k = 2, u = ?", new ListFromText("{a,b}", List.of("a", "b")));
      });

      try (final ResultSet rs = database.query("sql", "SELECT k FROM T12711 WHERE s = ?", new ListFromText("{name}", List.of("name")))) {
        assertThat(rs.next().<Integer>getProperty("k")).isEqualTo(1);
        assertThat(rs.hasNext()).isFalse();
      }
      try (final ResultSet rs = database.query("sql", "SELECT s, u, u.type() AS t FROM T12711 ORDER BY k")) {
        assertThat(rs.next().<Object>getProperty("s")).isEqualTo("{name}");
        final Result second = rs.next();
        assertThat(second.<String>getProperty("t")).isEqualTo("LIST");
        assertThat(second.<List<Object>>getProperty("u")).containsExactly("a", "b");
      }
    }

    // Regression: #12711
    /** The comparison answers the same whichever side the parameter stands on. */
    @Test
    void comparedWithAStringOnEitherSide() {
      final ListFromText value = new ListFromText("{a,b}", List.of("a", "b"));
      assertThat(QueryOperatorEquals.equals(value, "{a,b}")).isTrue();
      assertThat(QueryOperatorEquals.equals(value, "[a, b]")).isFalse();
      assertThat(QueryOperatorEquals.equals(value, List.of("a", "b"))).isTrue();

      database.getSchema().createDocumentType("T12711").createProperty("s", Type.STRING);
      database.transaction(() -> database.command("sql", "INSERT INTO T12711 SET k = 1, s = '{a,b}'"));
      assertThat(keys("sql", "SELECT k FROM T12711 WHERE ? = s", value)).containsExactly(1);
      assertThat(keys("sql", "SELECT k FROM T12711 WHERE s <> ?", value)).isEmpty();
      assertThat(keys("sql", "SELECT k FROM T12711 WHERE s IN [?]", value)).containsExactly(1);
    }

    // Regression: #12711
    /** A declared STRING property is looked up under the text, by every index kind that keys it. */
    @Test
    void aDeclaredStringIndexIsLookedUpUnderTheText() {
      final DocumentType type = database.getSchema().createDocumentType("T12711");
      type.createProperty("l", Type.STRING).createIndex(Schema.INDEX_TYPE.LSM_TREE, false);
      type.createProperty("h", Type.STRING).createIndex(Schema.INDEX_TYPE.HASH, false);

      database.transaction(() -> {
        database.command("sql", "INSERT INTO T12711 SET k = 1, l = ?, h = ?", new ListFromText("{a,b}", List.of("a", "b")),
            new ListFromText("{a,b}", List.of("a", "b")));
        database.command("sql", "INSERT INTO T12711 SET k = 2, l = '[a, b]', h = '[a, b]'");
      });

      final ListFromText value = new ListFromText("{a,b}", List.of("a", "b"));
      assertThat(keys("sql", "SELECT k FROM T12711 WHERE l = ?", value)).containsExactly(1);
      assertThat(keys("sql", "SELECT k FROM T12711 WHERE h = ?", value)).containsExactly(1);

      // the entry is the one the stored text has: gone with the record
      database.transaction(() -> database.command("sql", "DELETE FROM T12711 WHERE k = 1"));
      assertThat(database.getSchema().getIndexByName("T12711[l]").countEntries()).isEqualTo(1L);
      assertThat(database.getSchema().getIndexByName("T12711[h]").countEntries()).isEqualTo(1L);
    }

    // Regression: #12711
    /**
     * An index on a property nothing declares is STRING-keyed and keys a list by the text of its elements (issue #11578). A list read
     * from text is that list there: keyed as the list it is stored as, so the entry written from the parameter is the one a delete of
     * the reloaded record removes, and a lookup with the parameter finds the stored list as the scan does.
     */
    @Test
    void anIndexOnAnUndeclaredPropertyKeysItAsTheList() {
      database.transaction(() -> database.command("opencypher", "CREATE (:K12711 {id: 0, u: ['x']})"));
      database.command("opencypher", "CREATE INDEX FOR (n:K12711) ON (n.u)");
      assertThat(database.getSchema().getType("K12711").getPropertyIfExists("u")).as("the property stays undeclared").isNull();

      database.transaction(
          () -> database.command("sql", "CREATE VERTEX K12711 SET id = 1, u = ?", new ListFromText("{a,b}", List.of("a", "b"))));

      final ListFromText value = new ListFromText("{a,b}", List.of("a", "b"));
      // the index seek and the scan agree
      assertThat(cypherKeys("MATCH (n:K12711) WHERE n.u = $p RETURN n.id AS k", value)).containsExactly(1);
      assertThat(keys("sql", "SELECT id AS k FROM K12711 WHERE u = ?", value)).containsExactly(1);
      assertThat(keys("sql", "SELECT id AS k FROM K12711 WHERE u.size() > 0 AND u = ?", value)).containsExactly(1);

      final Index index = database.getSchema().getIndexByName("K12711[u]");
      assertThat(index.countEntries()).isEqualTo(2L);
      database.transaction(() -> database.command("sql", "DELETE FROM K12711 WHERE id = 1"));
      assertThat(index.countEntries()).as("no entry is left behind for the deleted record").isEqualTo(1L);
      assertThat(cypherKeys("MATCH (n:K12711) WHERE n.u = $p RETURN n.id AS k", value)).isEmpty();
    }

    // Regression: #12711
    /**
     * An index an older build wrote is looked up under the text that build gave a list too (issue #12160): the text of its elements,
     * which for a list of strings is the key it has today, so there is no second key to look under.
     */
    @Test
    void anIndexOfAnOlderBuildHasNoOtherKeyForIt() throws IOException {
      database.transaction(() -> database.command("opencypher", "CREATE (:K12711 {id: 1, u: ['a', 'b']})"));
      database.command("opencypher", "CREATE INDEX FOR (n:K12711) ON (n.u)");
      database.close();
      LegacyKeyIndexes.forgetCanonicalKeys(getDatabasePath());
      database = factory.open();

      final ListFromText value = new ListFromText("{a,b}", List.of("a", "b"));
      int checked = 0;
      for (final IndexInternal bucketIndex : ((TypeIndex) database.getSchema().getIndexByName("K12711[u]")).getIndexesOnBuckets()) {
        final LSMTreeIndex index = (LSMTreeIndex) bucketIndex;
        assertThat(index.mayHoldLegacyKeys()).isTrue();
        final Object[] keys = { value };
        assertThat(index.convertLookupKeys(keys)).containsExactly("[a, b]");
        assertThat(index.legacyKeys(keys, index.convertLookupKeys(keys))).isNull();
        ++checked;
      }
      assertThat(checked).isPositive();
      assertThat(cypherKeys("MATCH (n:K12711) WHERE n.u = $p RETURN n.id AS k", value)).containsExactly(1);
    }

    private List<Integer> keys(final String language, final String query, final Object... parameters) {
      try (final ResultSet rs = database.query(language, query, parameters)) {
        return keys(rs);
      }
    }

    private List<Integer> cypherKeys(final String query, final Object parameter) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of("p", parameter))) {
        return keys(rs);
      }
    }

    private static List<Integer> keys(final ResultSet rs) {
      final List<Integer> keys = new ArrayList<>();
      while (rs.hasNext())
        keys.add(rs.next().<Number>getProperty("k").intValue());
      return keys;
    }
  }

  /**
   * Issue #12296: a property declared OFFSET_TIME, LOCAL_TIME or DURATION did not check what was written to it. An unparseable
   * String was stored as null, a number, a boolean, a list or a date was stored as it was, and any other temporal kind failed
   * with a ClassCastException at serialization. A value is now converted to the declared kind or the write is refused with an
   * error naming the property, as DATE, DATETIME and ZONED_DATETIME do. Separately, a localdatetime() with a nanosecond digit
   * outside the range a nanosecond count can hold could not be stored on an undeclared property at all.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class TimeAndDurationPropertyValidation extends TestHelper {

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE MX");
      database.command("sql", "CREATE PROPERTY MX.ot OFFSET_TIME");
      database.command("sql", "CREATE PROPERTY MX.lt LOCAL_TIME");
      database.command("sql", "CREATE PROPERTY MX.du DURATION");
      database.command("sql", "CREATE VERTEX TYPE NN");
      database.command("sql", "CREATE PROPERTY NN.ot OFFSET_TIME (notnull)");
      database.command("sql", "CREATE VERTEX TYPE LD");
    }

    @Nested
    class Refused {
      // Regression: #12296
      @Test
      void anUnparseableStringIsRefusedNotStoredAsNull() {
        assertRefusedSql("ot", "'garbage'");
        assertRefusedSql("lt", "'garbage'");
        assertRefusedSql("du", "'garbage'");
        assertRefusedSql("lt", "'24:00+00:00'");
        assertRefusedSql("ot", "'24:00+00:00'");
      }

      // Regression: #12296
      @Test
      void aNotNullPropertyNamesTheConversionNotTheNull() {
        assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO NN SET ot = 'garbage'")))
            .hasMessageContaining("ot").hasMessageNotContaining("cannot be null");
      }

      // Regression: #12296
      @Test
      void aNumberABooleanAListAndADateAreRefused() {
        for (final String property : new String[] { "ot", "lt", "du" }) {
          assertRefusedCypher(property, "42");
          assertRefusedCypher(property, "3.5");
          assertRefusedCypher(property, "true");
          assertRefusedCypher(property, "[1]");
          assertRefusedCypher(property, "date('2020-01-02')");
          assertRefusedSql(property, "42");
          assertRefusedSql(property, "true");
        }
      }

      // Regression: #12296
      @Test
      void aDurationIntoATimeAndATimeIntoADurationAreRefusedNotAClassCastException() {
        assertRefusedCypher("ot", "duration('P1D')");
        assertRefusedCypher("lt", "duration('P1D')");
        for (final String temporal : new String[] { "localtime('10:00')", "time('10:00+01:00')", "localdatetime('2020-01-02T10:00')",
            "datetime('2020-01-02T10:00+01:00')", "date('2020-01-02')" })
          assertRefusedCypher("du", temporal);
      }

      // Regression: #12296
      @Test
      void nothingIsStoredByARefusedWrite() {
        assertRefusedCypher("ot", "42");
        assertThat(count()).isZero();
      }
    }

    @Nested
    class Converted {
      // Regression: #12296
      @Test
      void stringsParse() {
        assertThat(storeSql("ot", "'10:00+01:00'")).isEqualTo(OffsetTime.of(10, 0, 0, 0, ZoneOffset.ofHours(1)));
        assertThat(storeSql("ot", "'10:00'")).isEqualTo(OffsetTime.of(10, 0, 0, 0, ZoneOffset.UTC));
        assertThat(storeSql("lt", "'10:00'")).isEqualTo(LocalTime.of(10, 0));
        // an offset-bearing time read as the UTC wall clock, as a DATETIME reads an offset-bearing datetime (issue #10489)
        assertThat(storeSql("lt", "'10:00+01:00'")).isEqualTo(LocalTime.of(9, 0));
        assertThat(storeSql("du", "'P1DT2H'")).isEqualTo(CypherDuration.parse("P1DT2H"));
      }

      // Regression: #12296
      @Test
      void theTemporalOfTheDeclaredKindIsKept() {
        assertThat(storeCypher("ot", "time('10:00+01:00')")).isEqualTo(OffsetTime.of(10, 0, 0, 0, ZoneOffset.ofHours(1)));
        assertThat(storeCypher("lt", "localtime('10:00')")).isEqualTo(LocalTime.of(10, 0));
        assertThat(storeCypher("du", "duration('P1D')")).isEqualTo(CypherDuration.parse("P1D"));
      }

      // Regression: #12296
      @Test
      void anotherTimeOfDayIsConverted() {
        // a local time is at UTC, as the same text without an offset is
        assertThat(storeCypher("ot", "localtime('10:00')")).isEqualTo(OffsetTime.of(10, 0, 0, 0, ZoneOffset.UTC));
        assertThat(storeCypher("lt", "time('10:00+01:00')")).isEqualTo(LocalTime.of(9, 0));
      }

      // Regression: #12296
      @Test
      void aDatetimeKeepsItsTimeOfDay() {
        assertThat(storeCypher("ot", "datetime('2020-01-02T10:00+01:00')")).isEqualTo(OffsetTime.of(10, 0, 0, 0, ZoneOffset.ofHours(1)));
        assertThat(storeCypher("ot", "localdatetime('2020-01-02T10:00')")).isEqualTo(OffsetTime.of(10, 0, 0, 0, ZoneOffset.UTC));
        assertThat(storeCypher("lt", "localdatetime('2020-01-02T10:00:00.123456789')")).isEqualTo(LocalTime.of(10, 0, 0, 123456789));
        assertThat(storeCypher("lt", "datetime('2020-01-02T10:00+01:00')")).isEqualTo(LocalTime.of(9, 0));
      }

      // Regression: #12296
      @Test
      void javaDurationAndPeriodAreDurations() {
        database.transaction(() -> {
          final Document doc = database.newVertex("MX").set("du", Duration.ofSeconds(90, 5)).save();
          assertThat(doc.get("du")).isEqualTo(new CypherDuration(0, 0, 90, 5));
          final Document period = database.newVertex("MX").set("du", Period.of(1, 2, 3)).save();
          assertThat(period.get("du")).isEqualTo(new CypherDuration(14, 3, 0, 0));
        });
      }

      // Regression: #12296
      @Test
      void theStoredValueReadsBackAfterAReload() {
        final Object stored = storeCypher("ot", "datetime('2020-01-02T10:00+01:00')");
        reopenDatabase();
        try (final ResultSet rs = database.query("sql", "SELECT ot FROM MX")) {
          assertThat((Object) rs.next().getProperty("ot")).isEqualTo(stored);
        }
      }
    }

    @Nested
    class UndeclaredLocalDateTime {
      // Regression: #12296
      @Test
      void aNanosecondValueOutsideTheNanosRangeIsStoredExactly() {
        for (final String text : new String[] { "2300-01-01T00:00:00.000000001", "9999-12-31T23:59:59.999999999",
            "1600-01-01T00:00:00.000000001" }) {
          database.transaction(() -> database.command("opencypher", "MATCH (n:LD) DELETE n"));
          database.transaction(() -> database.command("opencypher", "CREATE (n:LD {v: localdatetime('" + text + "')})"));
          assertThat(readUndeclared()).isEqualTo(LocalDateTime.parse(text));
        }
      }

      // Regression: #12296
      @Test
      void itReadsBackAfterAReloadAndKeepsItsKind() {
        database.transaction(() -> database.command("opencypher", "CREATE (n:LD {v: localdatetime('9999-12-31T23:59:59.999999999')})"));
        reopenDatabase();
        assertThat(readUndeclared()).isEqualTo(LocalDateTime.parse("9999-12-31T23:59:59.999999999"));
        try (final ResultSet rs = database.query("opencypher", "MATCH (n:LD) RETURN n.v < localdatetime('9999-12-31T23:59:59.999999999') AS lt, "
            + "n.v = localdatetime('9999-12-31T23:59:59.999999999') AS eq")) {
          final Result row = rs.next();
          assertThat((Boolean) row.getProperty("lt")).isFalse();
          assertThat((Boolean) row.getProperty("eq")).isTrue();
        }
      }

      // Regression: #12296
      @Test
      void itComparesWithTheOtherDatetimeKinds() {
        database.transaction(() -> {
          database.command("opencypher", "CREATE (n:LD {v: localdatetime('9999-12-31T23:59:59.999999999')})");
          database.command("opencypher", "CREATE (n:LD {v: localdatetime('2020-01-01T00:00:00.000000001')})");
        });
        try (final ResultSet rs = database.query("opencypher",
            "MATCH (n:LD) WHERE n.v > localdatetime('2262-04-12T00:00:00') RETURN count(n) AS c")) {
          assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
        }
        try (final ResultSet rs = database.query("opencypher", "MATCH (n:LD) RETURN n.v AS v ORDER BY n.v DESC")) {
          assertThat(rs.next().getProperty("v").toString()).isEqualTo("9999-12-31T23:59:59.999999999");
        }
        try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM LD WHERE v > '2262-04-12T00:00:00'")) {
          assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
        }
        try (final ResultSet rs = database.query("sql", "SELECT v FROM LD ORDER BY v DESC")) {
          assertThat((Object) rs.next().getProperty("v")).isEqualTo(LocalDateTime.parse("9999-12-31T23:59:59.999999999"));
        }
      }

      // Regression: #12296
      @Test
      void aValueInsideTheNanosRangeIsStoredAsBefore() {
        database.transaction(() -> database.command("opencypher", "CREATE (n:LD {v: localdatetime('2020-01-01T00:00:00.000000001')})"));
        assertThat(readUndeclared()).isEqualTo(LocalDateTime.parse("2020-01-01T00:00:00.000000001"));
      }

      private Object readUndeclared() {
        try (final ResultSet rs = database.query("sql", "SELECT v FROM LD")) {
          final Object v = rs.next().getProperty("v");
          return v instanceof LocalDateTime ? v : v == null ? null : LocalDateTime.parse(v.toString());
        }
      }
    }

    private void assertRefusedSql(final String property, final String value) {
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO MX SET " + property + " = " + value)))
          .as("%s = %s", property, value).isInstanceOf(IllegalArgumentException.class).hasMessageContaining(property);
    }

    private void assertRefusedCypher(final String property, final String value) {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CREATE (n:MX {" + property + ": " + value + "})")))
          .as("%s: %s", property, value).hasMessageContaining(property);
    }

    private Object storeSql(final String property, final String value) {
      database.transaction(() -> database.command("sql", "DELETE FROM MX"));
      database.transaction(() -> database.command("sql", "INSERT INTO MX SET " + property + " = " + value));
      return read(property);
    }

    private Object storeCypher(final String property, final String value) {
      database.transaction(() -> database.command("sql", "DELETE FROM MX"));
      database.transaction(() -> database.command("opencypher", "CREATE (n:MX {" + property + ": " + value + "})"));
      return read(property);
    }

    private Object read(final String property) {
      try (final ResultSet rs = database.query("sql", "SELECT " + property + " FROM MX")) {
        return rs.next().getProperty(property);
      }
    }

    private long count() {
      try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM MX")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }
}
