/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests, one nested class per reported case.
 */
class SqlExistingRecordsDdlTest {
  /**
   * Regression for #7143.
   * <p>
   * Regression test for issue #7143 (second item): {@code CREATE ... IF NOT EXISTS} answered one row the first
   * time and ZERO rows on a retry, so a client that checks the row count to confirm success read the retry as a
   * failure - which is exactly what the guard exists to prevent. {@code CREATE INDEX}, {@code CREATE TRIGGER}
   * and {@code CREATE GRAPH ANALYTICAL VIEW} already answered one row carrying a {@code created} flag; every
   * guarded CREATE now follows that convention.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CreateIfNotExistsRowShape extends TestHelper {

    @Test
    void everyGuardedCreateAnswersOneRowWithACreatedFlagOnBothCalls() {
      assertCreatedThenIdempotent("create document type Doc1 if not exists", "typeName", "Doc1");
      assertCreatedThenIdempotent("create vertex type Vert1 if not exists", "typeName", "Vert1");
      assertCreatedThenIdempotent("create edge type Edge1 if not exists", "typeName", "Edge1");
      assertCreatedThenIdempotent("create bucket Bucket1 if not exists", "bucketName", "Bucket1");
      assertCreatedThenIdempotent("create property Doc1.name if not exists string", "propertyName", "name");
      assertCreatedThenIdempotent(
          "create timeseries type Series1 if not exists timestamp ts tags (sensor string) fields (value double)",
          "typeName", "Series1");
      assertCreatedThenIdempotent("create index if not exists on Doc1 (name) unique", "name", "Doc1[name]");
    }

    /**
     * Runs {@code statement} twice and asserts both calls answer exactly one row naming the same object, the
     * first with {@code created=true} and the second with {@code created=false}.
     */
    private void assertCreatedThenIdempotent(final String statement, final String nameProperty,
        final String expectedName) {
      final Result first = single(statement);
      assertThat(first.<Boolean>getProperty("created")).as("%s (first call)", statement).isTrue();
      assertThat(first.<Object>getProperty(nameProperty)).as("%s (first call)", statement).isEqualTo(expectedName);

      final Result second = single(statement);
      assertThat(second.<Boolean>getProperty("created")).as("%s (retry)", statement).isFalse();
      assertThat(second.<Object>getProperty(nameProperty)).as("%s (retry)", statement).isEqualTo(expectedName);
      assertThat(second.<Object>getProperty("operation")).as("%s (retry)", statement)
          .isEqualTo(first.getProperty("operation"));
    }

    private Result single(final String statement) {
      try (final ResultSet rs = database.command("sql", statement)) {
        final List<Result> rows = rs.stream().toList();
        assertThat(rows).as("row count of: %s", statement).hasSize(1);
        return rows.getFirst();
      }
    }
  }

  /**
   * Regression for #8943.
   * <p>
   * Regression test for issue #8943: {@code ALTER PROPERTY ... MANDATORY/NOTNULL true} did not look at the records already
   * written, so a record without the property stayed legal, stayed out of the index, and the planner (which trusts the
   * constraint to mean "the index holds every record") silently dropped it from an index-ordered {@code ORDER BY}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class AlterPropertyExistingRecords extends TestHelper {

    private void load() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.v INTEGER");
      database.command("sql", "CREATE INDEX ON T (v) NOTUNIQUE");
      database.transaction(() -> {
        for (int i = 0; i < 4; i++)
          database.newDocument("T").set("id", i).set("v", i).save();
        database.newDocument("T").set("id", 4).save();
      });
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("sql", query)) {
        long n = 0;
        while (rs.hasNext()) {
          rs.next();
          n++;
        }
        return n;
      }
    }

    @Test
    void mandatoryIsRefusedWhenARecordLacksTheProperty() {
      load();
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.v MANDATORY true"))
          .isInstanceOf(ValidationException.class).hasMessageContaining("T.v").hasMessageContaining("mandatory");
      assertThat(database.getSchema().getType("T").getProperty("v").isMandatory()).isFalse();
    }

    @Test
    void notNullIsRefusedWhenARecordHoldsAnExplicitNull() {
      database.command("sql", "CREATE DOCUMENT TYPE N");
      database.command("sql", "CREATE PROPERTY N.v INTEGER");
      database.transaction(() -> database.newDocument("N").set("v", (Object) null).save());
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY N.v NOTNULL true"))
          .isInstanceOf(ValidationException.class).hasMessageContaining("cannot be null");
      assertThat(database.getSchema().getType("N").getProperty("v").isNotNull()).isFalse();
    }

    @Test
    void orderByStillReturnsEveryRecordAfterTheRefusedAlter() {
      load();
      // NOTNULL alone only rejects an explicit null, so it is accepted; MANDATORY is the one refused
      database.command("sql", "ALTER PROPERTY T.v NOTNULL true");
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.v MANDATORY true"))
          .isInstanceOf(ValidationException.class);
      assertThat(count("SELECT id FROM T")).isEqualTo(5);
      assertThat(count("SELECT FROM T ORDER BY v")).isEqualTo(5);
    }

    @Test
    void alterIsAcceptedWhenEveryRecordConforms() {
      load();
      database.transaction(() -> database.command("sql", "UPDATE T SET v = 99 WHERE v IS NULL"));
      database.command("sql", "ALTER PROPERTY T.v NOTNULL true");
      database.command("sql", "ALTER PROPERTY T.v MANDATORY true");
      assertThat(database.getSchema().getType("T").getProperty("v").isMandatory()).isTrue();
      assertThat(count("SELECT FROM T ORDER BY v")).isEqualTo(5);
    }

    @Test
    void turningTheConstraintOffIsNeverRefused() {
      load();
      database.command("sql", "ALTER PROPERTY T.v MANDATORY false");
      database.command("sql", "ALTER PROPERTY T.v NOTNULL false");
      assertThat(database.getSchema().getType("T").getProperty("v").isMandatory()).isFalse();
      assertThat(database.getSchema().getType("T").getProperty("v").isNotNull()).isFalse();
    }

    @Test
    void reapplyingAConstraintThatIsAlreadySetDoesNotRescan() {
      database.command("sql", "CREATE DOCUMENT TYPE R");
      database.command("sql", "CREATE PROPERTY R.v INTEGER");
      database.command("sql", "ALTER PROPERTY R.v MANDATORY true");
      // a record written while the constraint is on cannot violate it; the repeat must simply succeed
      database.transaction(() -> database.newDocument("R").set("v", 1).save());
      database.command("sql", "ALTER PROPERTY R.v MANDATORY true");
      assertThat(database.getSchema().getType("R").getProperty("v").isMandatory()).isTrue();
    }

    @Test
    void theRefusalIsRaisedInsideADdlScriptToo() {
      load();
      assertThatThrownBy(() -> database.command("sqlscript",
          "CREATE DOCUMENT TYPE Other;\nALTER PROPERTY T.v MANDATORY true;"))
          .isInstanceOf(ValidationException.class);
      assertThat(database.getSchema().getType("T").getProperty("v").isMandatory()).isFalse();
    }

    @Test
    void aSubtypeRecordIsChecked() {
      database.command("sql", "CREATE DOCUMENT TYPE P");
      database.command("sql", "CREATE PROPERTY P.v INTEGER");
      database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
      database.transaction(() -> database.newDocument("C").set("other", 1).save());
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY P.v MANDATORY true"))
          .isInstanceOf(ValidationException.class).hasMessageContaining("#").hasMessageContaining("is mandatory");
    }
  }

  /**
   * Regression for #9112.
   * <p>
   * Regression test for #9112 (merged #9016, #9017): CREATE PROPERTY, ALTER PROPERTY MIN/MAX/REGEXP and the openCypher
   * existence constraints did not look at the records already stored, so a record that violated the new declaration stayed
   * in the database (unable to take any update, or silently missing from an index-ordered read).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ExistingRecordsConstraints extends TestHelper {

    private void insert(final String type, final String setClause) {
      database.transaction(() -> database.command("sql", "INSERT INTO " + type + " SET " + setClause).close());
    }

    private boolean hasProperty(final String type, final String property) {
      return database.getSchema().getType(type).existsProperty(property);
    }

    @Test
    void createPropertyRefusesStringOverInteger() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "v = 'abc'");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.v INTEGER")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("T.v").hasMessageContaining("abc");
      assertThat(hasProperty("T", "v")).isFalse();
    }

    @Test
    void createPropertyRefusesBooleanOverInteger() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "v = true");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.v INTEGER")).isInstanceOf(ValidationException.class);
      assertThat(hasProperty("T", "v")).isFalse();
    }

    @Test
    void createPropertyRefusesUnreadableDate() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "v = 'not a date'");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.v DATETIME")).isInstanceOf(
          ValidationException.class);
      assertThat(hasProperty("T", "v")).isFalse();
    }

    @Test
    void createPropertyAcceptsConvertibleValues() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      // a DOUBLE that fits an INTEGER reads as the same number to a scan and to an index. A text '12' does not: it is refused (#14795)
      insert("T", "v = 12.0");
      insert("T", "v = 7");
      insert("T", "id = 1");
      database.command("sql", "CREATE PROPERTY T.v INTEGER");
      assertThat(hasProperty("T", "v")).isTrue();
      database.command("sql", "CREATE INDEX ON T (v) NOTUNIQUE");
    }

    @Test
    void createPropertyOverSubtypeRecords() {
      database.command("sql", "CREATE DOCUMENT TYPE P");
      database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
      insert("C", "v = 'abc'");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY P.v INTEGER")).isInstanceOf(
          ValidationException.class);
      assertThat(hasProperty("P", "v")).isFalse();
    }

    @Test
    void createPropertyRefusesMandatoryNotNullOverRecordWithoutValue() {
      database.command("sql", "CREATE DOCUMENT TYPE C");
      insert("C", "id = 1, v = 10");
      insert("C", "id = 2");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY C.v INTEGER (mandatory true, notnull true)")).isInstanceOf(
          ValidationException.class).hasMessageContaining("C.v");
      assertThat(hasProperty("C", "v")).isFalse();
    }

    @Test
    void createPropertyRefusesNotNullOverNull() {
      database.command("sql", "CREATE DOCUMENT TYPE N");
      insert("N", "id = 1, v = null");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY N.v INTEGER (notnull true)")).isInstanceOf(
          ValidationException.class);
      assertThat(hasProperty("N", "v")).isFalse();
    }

    @Test
    void createPropertyRefusesMinMaxRegexpViolations() {
      database.command("sql", "CREATE DOCUMENT TYPE M");
      insert("M", "id = 1, a = 5, b = 25, c = 'ABC'");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY M.a INTEGER (min 10)")).isInstanceOf(
          ValidationException.class);
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY M.b INTEGER (max 20)")).isInstanceOf(
          ValidationException.class);
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY M.c STRING (regexp '[a-z]+')")).isInstanceOf(
          ValidationException.class);
      assertThat(hasProperty("M", "a") || hasProperty("M", "b") || hasProperty("M", "c")).isFalse();
    }

    @Test
    void createPropertyOverEmptyTypeAndConformingRecords() {
      database.command("sql", "CREATE DOCUMENT TYPE E");
      database.command("sql", "CREATE PROPERTY E.v INTEGER (mandatory true, notnull true, min 1, max 9)");
      insert("E", "v = 3");
      database.command("sql", "CREATE DOCUMENT TYPE F");
      insert("F", "v = 3, s = 'abc'");
      database.command("sql", "CREATE PROPERTY F.v INTEGER (mandatory true, notnull true, min 1, max 9)");
      database.command("sql", "CREATE PROPERTY F.s STRING (regexp '[a-z]+')");
      assertThat(hasProperty("F", "s")).isTrue();
    }

    @Test
    void alterPropertyMinMaxRegexpAreRefusedOverViolatingRecords() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.a INTEGER");
      database.command("sql", "CREATE PROPERTY T.b INTEGER");
      database.command("sql", "CREATE PROPERTY T.c STRING");
      insert("T", "a = 5, b = 25, c = 'ABC'");
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.a MIN 10")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("T.a");
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.b MAX 20")).isInstanceOf(ValidationException.class);
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.c REGEXP '[a-z]+'")).isInstanceOf(
          ValidationException.class);
      assertThat(database.getSchema().getType("T").getProperty("a").getMin()).isNull();
      assertThat(database.getSchema().getType("T").getProperty("b").getMax()).isNull();
      assertThat(database.getSchema().getType("T").getProperty("c").getRegexp()).isNull();
      // the same bounds are fine when the records conform
      database.command("sql", "ALTER PROPERTY T.a MIN 1");
      database.command("sql", "ALTER PROPERTY T.b MAX 30");
      database.command("sql", "ALTER PROPERTY T.c REGEXP '[A-Z]+'");
      // and clearing a bound never needs a scan
      database.command("sql", "ALTER PROPERTY T.a MIN null");
    }

    @Test
    void cypherNotNullConstraintIsRefusedOverNodeWithoutProperty() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1, name: 'a'}), (:P {id: 2})"));
      assertThatThrownBy(
          () -> database.command("opencypher", "CREATE CONSTRAINT FOR (n:P) REQUIRE n.name IS NOT NULL")).isInstanceOf(
          CommandExecutionException.class).hasMessageContaining("name");
      assertThat(database.getSchema().getType("P").existsProperty("name") && database.getSchema().getType("P").getProperty("name")
          .isMandatory()).isFalse();
      // the node can still be updated
      database.transaction(() -> database.command("opencypher", "MATCH (n:P {id: 2}) SET n.note = 'x'"));
    }

    @Test
    void cypherNodeKeyConstraintIsRefusedOverNodeWithoutProperty() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Q {id: 1, name: 'a'}), (:Q {id: 2})"));
      assertThatThrownBy(() -> database.command("opencypher", "CREATE CONSTRAINT FOR (n:Q) REQUIRE n.name IS NODE KEY")).isInstanceOf(
          CommandExecutionException.class).hasMessageContaining("name");
      assertThat(database.getSchema().getType("Q").getIndexesByProperties("name")).isNullOrEmpty();
      database.transaction(() -> database.command("opencypher", "MATCH (n:Q {id: 2}) SET n.note = 'x'"));
    }

    @Test
    void cypherConstraintsOverConformingNodesStillWork() {
      database.transaction(() -> database.command("opencypher", "CREATE (:R {id: 1, name: 'a'}), (:R {id: 2, name: 'b'})"));
      database.command("opencypher", "CREATE CONSTRAINT FOR (n:R) REQUIRE n.name IS NOT NULL");
      assertThat(database.getSchema().getType("R").getProperty("name").isMandatory()).isTrue();
    }

    @Test
    void refusedCreatePropertyCanBeRetriedAfterFixingTheData() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "v = 'abc'");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.v INTEGER")).isInstanceOf(ValidationException.class);
      assertThat(hasProperty("T", "v")).isFalse();
      database.transaction(() -> database.command("sql", "UPDATE T SET v = 5").close());
      database.command("sql", "CREATE PROPERTY T.v INTEGER");
      assertThat(hasProperty("T", "v")).isTrue();
    }

    @Test
    void clearingABoundNeedsNoScan() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.a INTEGER (min 1)");
      insert("T", "a = 5");
      assertThat(database.command("sql", "ALTER PROPERTY T.a MIN null").hasNext()).isTrue();
    }

    @Test
    void invalidRegexpIsRefusedEvenOverAnEmptyType() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.s STRING");
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.s REGEXP '[a-'")).isInstanceOf(
          CommandExecutionException.class).hasMessageContaining("Invalid regular expression");
    }

    @Test
    void createPlainStringPropertyOverExistingRecords() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "s = 'abc'");
      database.command("sql", "CREATE PROPERTY T.s STRING");
      assertThat(hasProperty("T", "s")).isTrue();
    }

    /** Issue #10204: an index on a STRING property compares stored numbers as text, so a stored number is refused too. */
    @Test
    void createPlainStringPropertyOverStoredNumbersIsRefused() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "s = 5");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.s STRING")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("STRING");
      assertThat(hasProperty("T", "s")).isFalse();
    }

    /**
     * Issue #14795, the mirror of #10204: a text that reads as the declared type stays a text, so an index on the property (keyed
     * by the converted value) disagreed with a scan (comparing the text): {@code n > 9} answered [] by a scan and [2, 3] by the
     * index. The declaration is refused until the values are converted.
     */
    @Test
    void createNumericPropertyOverStoredTextsIsRefused() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "id = 1, n = '5'");
      insert("T", "id = 2, n = '50'");
      insert("T", "id = 3, n = '100'");
      insert("T", "id = 4, n = 7");

      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.n INTEGER")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("Cannot create property 'T.n'").hasMessageContaining("String").hasMessageContaining("convert('INTEGER')");
      assertThat(hasProperty("T", "n")).isFalse();

      // CONVERTED FIRST, THE DECLARATION IS ACCEPTED AND THE INDEX AGREES WITH A SCAN
      database.transaction(() -> database.command("sql", "UPDATE T SET n = n.convert('INTEGER')").close());
      database.command("sql", "CREATE PROPERTY T.n INTEGER");
      final List<Integer> scanned = ids("SELECT id FROM T WHERE n > 9 ORDER BY n");
      database.command("sql", "CREATE INDEX ON T (n) NOTUNIQUE");
      assertThat(scanned).containsExactly(2, 3);
      assertThat(ids("SELECT id FROM T WHERE n > 9 ORDER BY n")).containsExactly(2, 3);
      assertThat(ids("SELECT id FROM T ORDER BY n")).containsExactly(1, 4, 2, 3);
    }

    @Test
    void everyScalarTypeOverAReadableTextIsRefused() {
      final String[][] cases = { { "LONG", "'5'" }, { "DOUBLE", "'5.0'" }, { "DECIMAL", "'5.5'" }, { "DATE", "'2024-01-02'" },
          { "DATETIME", "'2024-01-02 10:00:00'" }, { "BOOLEAN", "'true'" }, { "BOOLEAN", "1" } };
      for (int i = 0; i < cases.length; i++) {
        final String typeName = "S" + i;
        database.command("sql", "CREATE DOCUMENT TYPE " + typeName);
        insert(typeName, "n = " + cases[i][1]);
        final String declaration = "CREATE PROPERTY " + typeName + ".n " + cases[i][0];
        assertThatThrownBy(() -> database.command("sql", declaration)).as(declaration).isInstanceOf(ValidationException.class)
            .hasMessageContaining("is declared as " + cases[i][0]);
        assertThat(hasProperty(typeName, "n")).isFalse();
      }
    }

    /** A value a scan and an index read alike is still accepted: a narrower number, a number that fits, an epoch under DATETIME. */
    @Test
    void storedValuesOfACompatibleClassAreAccepted() {
      final String[][] cases = { { "LONG", "5" }, { "DOUBLE", "5" }, { "FLOAT", "5" }, { "DECIMAL", "5" }, { "INTEGER", "5.0" },
          { "DOUBLE", "5.5" },
          { "DATETIME", "1700000000000" }, { "DATE", "date('2024-01-02', 'yyyy-MM-dd')" }, { "BOOLEAN", "true" },
          { "STRING", "'5'" } };
      for (int i = 0; i < cases.length; i++) {
        final String typeName = "A" + i;
        database.command("sql", "CREATE DOCUMENT TYPE " + typeName);
        insert(typeName, "n = " + cases[i][1]);
        database.command("sql", "CREATE PROPERTY " + typeName + ".n " + cases[i][0]);
        assertThat(hasProperty(typeName, "n")).as(cases[i][0] + " over " + cases[i][1]).isTrue();
      }
    }

    /** A record holding {@code value} as {@code n} in a new vertex type, written through the API to keep the class of the value. */
    private void storeUndeclared(final String typeName, final Object value) {
      database.command("sql", "CREATE VERTEX TYPE " + typeName);
      database.transaction(() -> database.newVertex(typeName).set("id", 1).set("n", value).save());
    }

    private long matches(final String language, final String query, final Object value) {
      try (final ResultSet rs = database.query(language, query, Map.of("v", value))) {
        return rs.stream().count();
      }
    }

    // Regression: #15826
    @Test
    void createPropertyOverANumberAnIndexComparesUnlikeAScanIsRefused() {
      final Object[][] cases = { { Type.DECIMAL, 0.1f }, { Type.DECIMAL, 0.3d }, { Type.DOUBLE, 0.1f }, { Type.DOUBLE, new BigDecimal("0.3") },
          { Type.FLOAT, 0.1d }, { Type.FLOAT, new BigDecimal("0.1") }, { Type.DOUBLE, 9007199254740993L }, { Type.DOUBLE, 1L << 60 },
          { Type.DOUBLE, Long.MAX_VALUE }, { Type.FLOAT, 16777217 } };
      for (int i = 0; i < cases.length; i++) {
        final String typeName = "R" + i;
        final Object stored = cases[i][1];
        storeUndeclared(typeName, stored);
        final String declaration = "CREATE PROPERTY " + typeName + ".n " + cases[i][0];
        assertThatThrownBy(() -> database.command("sql", declaration)).as(declaration + " over " + stored)
            .isInstanceOf(ValidationException.class).hasMessageContaining("Cannot create property '" + typeName + ".n'")
            .hasMessageContaining("a stored value is a " + stored.getClass().getSimpleName())
            .hasMessageContaining("convert('" + cases[i][0] + "')");
        assertThat(hasProperty(typeName, "n")).isFalse();
      }
    }

    // Regression: #15826
    @Test
    void createPropertyOverANumberOfTheDeclaredTypeOrAnIntegerItHoldsIsAccepted() {
      final Object[][] cases = { { Type.DECIMAL, new BigDecimal("0.3") }, { Type.DECIMAL, 5 }, { Type.DECIMAL, 9007199254740993L },
          { Type.DOUBLE, 0.3d }, { Type.DOUBLE, 5L }, { Type.DOUBLE, -9007199254740992L }, { Type.DOUBLE, (short) 5 }, { Type.FLOAT, 0.1f },
          { Type.FLOAT, (byte) 5 }, { Type.FLOAT, 16777216 }, { Type.FLOAT, 16777218 } };
      for (int i = 0; i < cases.length; i++) {
        final String typeName = "K" + i;
        final Object stored = cases[i][1];
        storeUndeclared(typeName, stored);
        database.command("sql", "CREATE PROPERTY " + typeName + ".n " + cases[i][0]);
        database.command("sql", "CREATE INDEX ON " + typeName + " (n) NOTUNIQUE");
        assertThat(matches("sql", "SELECT FROM " + typeName + " WHERE n = :v", stored)).as(cases[i][0] + " over " + stored).isEqualTo(1);
      }
    }

    /** The command the refusal suggests rewrites the stored value, and the index then answers as a scan does. */
    // Regression: #15826
    @Test
    void onceConvertedAnIndexOverStoredFloatsAndDoublesAgreesWithAScan() {
      final Object[][] cases = { { 0.1f, "0.1", (double) 0.1f }, { 0.3d, "0.3", new BigDecimal("0.30000000000000001") } };
      for (int i = 0; i < cases.length; i++) {
        final String typeName = "C" + i;
        final Object bound = cases[i][2];
        storeUndeclared(typeName, cases[i][0]);
        assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY " + typeName + ".n DECIMAL")).isInstanceOf(
            ValidationException.class);

        database.transaction(() -> database.command("sql", "UPDATE " + typeName + " SET n = n.convert('DECIMAL')").close());
        try (final ResultSet rs = database.query("sql", "SELECT n FROM " + typeName)) {
          assertThat(rs.next().<Object>getProperty("n")).isEqualTo(new BigDecimal((String) cases[i][1]));
        }
        database.command("sql", "CREATE PROPERTY " + typeName + ".n DECIMAL");

        final String[][] queries = { { "sql", "SELECT FROM " + typeName + " WHERE n = :v" },
            { "sql", "SELECT FROM " + typeName + " WHERE n >= :v" }, { "sql", "SELECT FROM " + typeName + " WHERE n < :v" },
            { "opencypher", "MATCH (x:" + typeName + ") WHERE x.n = $v RETURN x" },
            { "opencypher", "MATCH (x:" + typeName + " {n: $v}) RETURN x" },
            { "opencypher", "UNWIND [$v] AS b MATCH (x:" + typeName + ") WHERE x.n = b RETURN x" } };
        final long[] scanned = new long[queries.length];
        for (int q = 0; q < queries.length; q++)
          scanned[q] = matches(queries[q][0], queries[q][1], bound);
        database.command("sql", "CREATE INDEX ON " + typeName + " (n) NOTUNIQUE");
        for (int q = 0; q < queries.length; q++)
          assertThat(matches(queries[q][0], queries[q][1], bound)).as(queries[q][1] + " with " + bound).isEqualTo(scanned[q]);
        // the value itself is found
        assertThat(matches("sql", queries[0][1], new BigDecimal((String) cases[i][1]))).isEqualTo(1);
      }
    }

    /** A database that already declares DECIMAL over a stored DOUBLE is repaired by the same command, its index included. */
    // Regression: #15826
    @Test
    void convertingUnderADeclarationAlreadyInPlaceRepairsTheIndexedValue() {
      storeUndeclared("T", 0.3d);
      // declared through the API, which does not scan the stored records
      database.getSchema().getType("T").createProperty("n", Type.DECIMAL);
      database.command("sql", "CREATE INDEX ON T (n) NOTUNIQUE");

      database.transaction(() -> database.command("sql", "UPDATE T SET n = n.convert('DECIMAL')").close());

      try (final ResultSet rs = database.query("sql", "SELECT n FROM T")) {
        assertThat(rs.next().<Object>getProperty("n")).isEqualTo(new BigDecimal("0.3"));
      }
      assertThat(matches("sql", "SELECT FROM T WHERE n = :v", new BigDecimal("0.3"))).isEqualTo(1);
      assertThat(matches("sql", "SELECT FROM T WHERE n = :v", 0.3d)).isEqualTo(1);
      // an exact decimal equals only itself once the value is one, with the index as without it
      assertThat(matches("sql", "SELECT FROM T WHERE n = :v", new BigDecimal("0.30000000000000001"))).isZero();
    }

    // Regression: #15826
    @Test
    void renamingOrLinkingADecimalOverAStoredDoubleIsRefused() {
      storeUndeclared("T", 0.3d);
      database.command("sql", "CREATE PROPERTY T.a DECIMAL");
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.a NAME n")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("Cannot rename property 'T.a' to 'n'").hasMessageContaining("Double");
      assertThat(hasProperty("T", "n")).isFalse();

      database.command("sql", "CREATE VERTEX TYPE S");
      database.command("sql", "CREATE PROPERTY S.n DECIMAL");
      assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T SUPERTYPE +S")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("Double").hasMessageContaining("convert('DECIMAL')");
      assertThat(database.getSchema().getType("T").getSuperTypes()).isEmpty();
    }

    /** ALTER PROPERTY does not re-check the declared type, and still holds such a value to the bound it declares. */
    // Regression: #15826
    @Test
    void alterPropertyBoundsOverStoredNumbersOfAnotherClassAreUnchanged() {
      final Object[][] cases = { { Type.DECIMAL, 50.5d }, { Type.DOUBLE, 9007199254740993L } };
      for (int i = 0; i < cases.length; i++) {
        final String typeName = "B" + i;
        storeUndeclared(typeName, cases[i][1]);
        // declared through the API, which does not scan the stored records
        database.getSchema().getType(typeName).createProperty("n", (Type) cases[i][0]);
        database.command("sql", "ALTER PROPERTY " + typeName + ".n MIN 1");
        assertThat(database.getSchema().getType(typeName).getProperty("n").getMin()).isEqualTo("1");
        assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY " + typeName + ".n MAX 10")).isInstanceOf(
            ValidationException.class).hasMessageContaining("MAX 10").hasMessageNotContaining("convert(");
      }
    }

    /** The same rule holds where a type inherits the declaration from a new super type. */
    @Test
    void linkingASuperTypeOverStoredTextsIsRefused() {
      database.command("sql", "CREATE DOCUMENT TYPE S");
      database.command("sql", "CREATE PROPERTY S.n INTEGER");
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "n = '5'");
      assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T SUPERTYPE +S")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("INTEGER");
      assertThat(database.getSchema().getType("T").getSuperTypes()).isEmpty();
    }

    /** A rename moves the declaration onto the values stored under the new name: texts there are refused the same way. */
    @Test
    void renamingOntoStoredTextsIsRefused() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.a INTEGER");
      insert("T", "a = 1, b = '5'");
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.a NAME b")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("Cannot rename property 'T.a' to 'b'").hasMessageContaining("String")
          .hasMessageContaining("convert('INTEGER')");
      assertThat(hasProperty("T", "a")).isTrue();
      assertThat(hasProperty("T", "b")).isFalse();

      database.transaction(() -> database.command("sql", "UPDATE T SET b = b.convert('INTEGER')").close());
      database.command("sql", "ALTER PROPERTY T.a NAME b");
      assertThat(hasProperty("T", "b")).isTrue();
    }

    /** The stored value is capped in the message, as the STRING refusal does: a multi-MB text is not copied into the exception. */
    @Test
    void theRefusalCapsALongStoredText() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      final String digits = "1".repeat(50) + "." + "0".repeat(10_000);
      database.transaction(() -> database.command("sql", "INSERT INTO T SET n = ?", digits).close());
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.n DOUBLE")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("String").hasMessageContaining("...").hasMessageNotContaining("0".repeat(200));
      assertThat(hasProperty("T", "n")).isFalse();
    }

    /**
     * ALTER PROPERTY ... MIN / MAX / REGEXP does not re-check the declared type, so texts a property kept from before its
     * declaration are not refused for their class there: they are held to the bound by the value they read as, as before #14795.
     */
    @Test
    void alterPropertyBoundsOverStoredTextsAreUnchanged() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "n = '5'");
      insert("T", "n = '50'");
      // declared through the API, which does not scan the stored records: the shape a database written before #14795 can hold
      database.getSchema().getType("T").createProperty("n", Type.INTEGER);

      database.command("sql", "ALTER PROPERTY T.n MAX 60");
      assertThat(database.getSchema().getType("T").getProperty("n").getMax()).isEqualTo("60");
      database.command("sql", "ALTER PROPERTY T.n MIN 1");
      assertThat(database.getSchema().getType("T").getProperty("n").getMin()).isEqualTo("1");
      database.command("sql", "ALTER PROPERTY T.n REGEXP '[0-9]+'");
      assertThat(database.getSchema().getType("T").getProperty("n").getRegexp()).isEqualTo("[0-9]+");

      // a bound the value it reads as violates is still refused, naming the bound and not the class of the value
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.n MAX 10")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("MAX 10").hasMessageNotContaining("convert(");
      assertThat(database.getSchema().getType("T").getProperty("n").getMax()).isEqualTo("60");
    }

    private List<Integer> ids(final String sql) {
      final List<Integer> result = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql)) {
        while (rs.hasNext())
          result.add(rs.next().<Integer>getProperty("id"));
      }
      return result;
    }

    @Test
    void createPropertyIfNotExistsOverExistingDataIsANoOp() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.v INTEGER");
      insert("T", "v = 1");
      database.command("sql", "CREATE PROPERTY T.v IF NOT EXISTS STRING");
      assertThat(database.getSchema().getType("T").getProperty("v").getType().name()).isEqualTo("INTEGER");
    }

    @Test
    void alterPropertyOnAParentTypeSeesViolatingSubtypeRecords() {
      database.command("sql", "CREATE DOCUMENT TYPE P");
      database.command("sql", "CREATE PROPERTY P.v INTEGER");
      database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
      insert("C", "v = 5");
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY P.v MIN 10")).isInstanceOf(ValidationException.class);
      assertThat(database.getSchema().getType("P").getProperty("v").getMin()).isNull();
    }

    @Test
    void createPropertyRefusesALossyNarrowing() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "v = 3000000000");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.v INTEGER")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("3000000000");
      assertThat(hasProperty("T", "v")).isFalse();
      database.command("sql", "CREATE PROPERTY T.v LONG");
    }

    @Test
    void malformedBoundIsRefusedOverAnEmptyType() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.a INTEGER");
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.a MAX 'abc'")).isInstanceOf(CommandExecutionException.class);
      assertThat(database.getSchema().getType("T").getProperty("a").getMax()).isNull();
    }

    @Test
    void cypherCompositeNodeKeyIsRefusedWhenOnlyTheSecondPropertyIsMissing() {
      database.transaction(() -> database.command("opencypher", "CREATE (:K {a: 1, b: 2}), (:K {a: 3})"));
      assertThatThrownBy(
          () -> database.command("opencypher", "CREATE CONSTRAINT FOR (n:K) REQUIRE (n.a, n.b) IS NODE KEY")).isInstanceOf(
          CommandExecutionException.class).hasMessageContaining("b");
    }

    @Test
    void aFailingAttributeLeavesNoPropertyBehind() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "v = 5");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.v INTEGER (mandatory true, min 10)")).isInstanceOf(
          ValidationException.class);
      assertThat(hasProperty("T", "v")).isFalse();
    }

    @Test
    void createPropertyRefusesNaNOverAnIntegralType() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.transaction(() -> database.newDocument("T").set("v", Double.NaN).save());
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.v INTEGER")).isInstanceOf(ValidationException.class);
      assertThat(hasProperty("T", "v")).isFalse();
    }

    @Test
    void createPropertyOverBooleanAcceptsBooleanValues() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "v = true");
      insert("T", "v = false");
      // a stored 1 is refused: an index keys it as true while a scan finds it for no boolean (#14795)
      database.command("sql", "CREATE PROPERTY T.v BOOLEAN");
      assertThat(hasProperty("T", "v")).isTrue();
    }

    @Test
    void createPropertyRefusesAnOverflowingStringOverInteger() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "v = '3000000000'");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.v INTEGER")).isInstanceOf(ValidationException.class);
      assertThat(hasProperty("T", "v")).isFalse();
    }

    @Test
    void createListOfIntegerIsRefusedOverANestedListElement() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.transaction(() -> database.command("sql", "INSERT INTO T SET l = [[1, 2], 3]").close());
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.l LIST OF INTEGER")).isInstanceOf(
          ValidationException.class);
      assertThat(hasProperty("T", "l")).isFalse();
    }

    @Test
    void createListOfLongAcceptsStoredIntegers() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.transaction(() -> database.command("sql", "INSERT INTO T SET l = [1, 2, 3]").close());
      database.command("sql", "CREATE PROPERTY T.l LIST OF LONG");
      assertThat(hasProperty("T", "l")).isTrue();
      // the save of a record that only touches another property hands the stored integers over unconverted (#12932)
      database.transaction(() -> database.command("sql", "UPDATE T SET z = 1").close());
    }

    @Test
    void nonNumericLengthBoundOnAStringIsRefusedOverAnEmptyType() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.s STRING");
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.s MAX 'abc'")).isInstanceOf(
          CommandExecutionException.class);
      assertThat(database.getSchema().getType("T").getProperty("s").getMax()).isNull();
    }

    @Test
    void preparedCreatePropertyKeepsItsTypeNameAfterARefusal() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      insert("T", "v = 'abc'");
      for (int i = 0; i < 2; i++)
        assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.v INTEGER")).isInstanceOf(
            ValidationException.class).hasMessageContaining("T.v");
    }
  }

  /**
   * Issue #12932: {@code CREATE PROPERTY} with a LIST, MAP, EMBEDDED or LINK declaration (with or without {@code OF}) did not check
   * the values records already hold, yet the save path refuses a stored value of the wrong shape on every later write of the
   * record, even one that only touches another property. The invariant held here, for every declaration and stored value:
   * either {@code CREATE PROPERTY} refuses, or a later {@code UPDATE} of another property of that record succeeds. And a refusal
   * is only for a value the save path refuses too, checked by declaring the same property through the Java API, which does not
   * scan, and updating the record.
   */
  @Nested
  class CreatePropertyStoredCollection extends TestHelper {
    private static final String[] DECLARATIONS = { "LIST", "MAP", "EMBEDDED", "EMBEDDED OF Addr", "LIST OF INTEGER",
        "LIST OF STRING", "LIST OF LONG", "LIST OF DOUBLE", "MAP OF INTEGER", "MAP OF LONG", "LINK", "LINK OF Addr",
        "LIST OF Addr" };

    private String[] storedValues;
    private String   addrLink;
    private String   otherLink;
    private int      typeCounter;

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE DOCUMENT TYPE Addr");
      database.command("sql", "CREATE DOCUMENT TYPE Other");
      database.transaction(() -> {
        addrLink = database.newDocument("Addr").set("x", 1).save().getIdentity().toString();
        otherLink = database.newDocument("Other").set("x", 1).save().getIdentity().toString();
      });
      storedValues = new String[] { "10", "'abc'", "'12'", "[1, 2]", "['a', 'b']", "[1.5, 2.5]", "{'k': 1}", "{'k': 'v'}", "true",
          "1.5", "{'@type': 'Addr', 'x': 1}", "{'@type': 'Other', 'x': 1}", addrLink, otherLink, "[" + addrLink + "]",
          "[" + otherLink + "]" };
    }

    // Regression: #12932
    @Test
    void createPropertyRefusesExactlyWhatEverySaveWouldRefuse() {
      final List<String> violations = new ArrayList<>();
      for (final String declaration : DECLARATIONS)
        for (final String stored : storedValues) {
          final String typeName = newTypeWithRecord(stored);
          String refusal = null;
          try {
            database.command("sql", "CREATE PROPERTY " + typeName + ".p " + declaration);
          } catch (final RuntimeException e) {
            refusal = e.getMessage();
          }

          final String combination = declaration + " over " + stored;
          if (refusal == null) {
            final String updateFailure = updateOtherProperty(typeName);
            if (updateFailure != null)
              violations.add(combination + ": CREATE PROPERTY accepted, then every save refused: " + updateFailure);
          } else {
            if (!refusal.contains("but a stored value cannot be read as such"))
              violations.add(combination + ": refused with an unexpected message: " + refusal);
            if (saveAcceptsUnderDeclaration(stored, declaration))
              violations.add(combination + ": CREATE PROPERTY refused a value the save path accepts: " + refusal);
          }
        }
      assertThat(violations).isEmpty();
    }

    // Regression: #12932
    @Test
    void conformingStoredShapesAreStillAccepted() {
      assertAccepted("[1, 2]", "LIST");
      assertAccepted("['a', 'b']", "LIST");
      assertAccepted("{'k': 1}", "MAP");
      assertAccepted("{'@type': 'Addr', 'x': 1}", "EMBEDDED");
      assertAccepted("{'@type': 'Addr', 'x': 1}", "EMBEDDED OF Addr");
      assertAccepted("[1, 2]", "LIST OF INTEGER");
      assertAccepted("['a', 'b']", "LIST OF STRING");
      assertAccepted("{'k': 1}", "MAP OF INTEGER");
      // integers written before the declaration widen to LONG or DOUBLE without loss: accepted, and the record still saves
      assertAccepted("[1, 2, 3]", "LIST OF LONG");
      assertAccepted("[1, 2]", "LIST OF DOUBLE");
      assertAccepted("{'a': 1}", "MAP OF LONG");
      assertAccepted(addrLink, "LINK");
      assertAccepted(addrLink, "LINK OF Addr");
      assertAccepted("[" + addrLink + "]", "LIST OF Addr");
      // a plain LINK has never refused a scalar on save, so neither does the declaration
      assertAccepted("10", "LINK");
    }

    // Regression: #12932
    @Test
    void linkDeclarationsRefuseWhatEverySaveWouldRefuse() {
      // the save path used to cast the stored value to a link blindly: a ClassCastException on every later write of the record
      assertRefused("10", "LINK OF Addr", "is declared as LINK OF Addr but a stored value cannot be read as such: 10");
      assertRefused("'abc'", "LINK OF Addr", "is declared as LINK OF Addr but a stored value cannot be read as such: abc");
      assertRefused(otherLink, "LINK OF Addr", "is declared as LINK OF Addr but a stored value cannot be read as such: " + otherLink);
      assertRefused("{'@type': 'Addr', 'x': 1}", "LINK", "is declared as LINK but a stored value cannot be read as such");
      assertRefused("[" + otherLink + "]", "LIST OF Addr", "is declared as LIST OF Addr but a stored value cannot be read as such");
    }

    // Regression: #12932
    @Test
    void saveOfANonLinkUnderLinkOfIsAValidationErrorNotAClassCastException() {
      final String typeName = newTypeWithRecord("10");
      database.getSchema().getType(typeName).createProperty("p", Type.LINK, "Addr");
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE " + typeName + " SET z = 1")))
          .isInstanceOf(ValidationException.class)
          .hasMessageContaining("has been declared as LINK of 'Addr' but a value that is not a link is used");
    }

    // Regression: #12932
    /**
     * A fresh write never reaches the validator's LINK arm with a non-link: the write path's conversion refuses it first. The arm
     * only ever sees a non-link stored before the declaration, which is what the test above covers.
     */
    @Test
    void freshWriteOfANonLinkUnderLinkOfIsRefusedAsASchemaError() {
      database.command("sql", "CREATE DOCUMENT TYPE Holder");
      database.command("sql", "CREATE PROPERTY Holder.p LINK OF Addr");

      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO Holder SET p = 10")))
          .isNotInstanceOf(ClassCastException.class)
          .hasMessageContaining("to 'LINK' found in property 'p'");
      assertThatThrownBy(() -> database.transaction(() -> database.newDocument("Holder").set("p", "abc").save()))
          .isNotInstanceOf(ClassCastException.class)
          .hasMessageContaining("property 'p'");
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO Holder SET p = " + otherLink)))
          .isInstanceOf(ValidationException.class)
          .hasMessageContaining("has been declared as LINK of 'Addr' but a link to type 'Other' is used");

      database.transaction(() -> database.command("sql", "INSERT INTO Holder SET p = " + addrLink));
      assertThat(database.countType("Holder", false)).isEqualTo(1L);
    }

    // Regression: #12932
    /**
     * The save path accepts, without converting it, a narrower number in a numeric LIST OF that holds it without loss, so the
     * element keeps its stored Java type. The index on the list's items converts its keys to the declared type, so a lookup by
     * item still finds the record, through the index and through a scan alike.
     */
    @Test
    void widenedElementsSaveUnconvertedAndAreStillFoundByItem() {
      final String typeName = newTypeWithRecord("[1, 2, 3]");
      database.command("sql", "CREATE PROPERTY " + typeName + ".p LIST OF LONG");
      assertThat(updateOtherProperty(typeName)).isNull();

      final List<Object> stored = database.query("sql", "SELECT p FROM " + typeName).next().getProperty("p");
      assertThat(stored).containsExactly(1, 2, 3);

      assertThat(database.query("sql", "SELECT FROM " + typeName + " WHERE p CONTAINS 2").stream().count()).isEqualTo(1L);
      database.command("sql", "CREATE INDEX ON " + typeName + " (p BY ITEM) NOTUNIQUE");
      assertThat(database.query("sql", "SELECT FROM " + typeName + " WHERE p CONTAINS 2").stream().count()).isEqualTo(1L);
      assertThat(database.query("sql", "SELECT FROM " + typeName + " WHERE p CONTAINS 4").stream().count()).isEqualTo(0L);
      // a fraction is not a lossless widening of a LONG: the save path refuses it (covered by the table test as well)
      assertRefused("[1.5, 2.5]", "LIST OF LONG", "is declared as LIST OF LONG but a stored value cannot be read as such");
    }

    // Regression: #12932
    @Test
    void nonConformingStoredShapesAreRefusedWithTheScalarMessage() {
      assertRefused("[1, 2]", "MAP", "is declared as MAP but a stored value cannot be read as such: [1, 2]");
      assertRefused("10", "LIST", "is declared as LIST but a stored value cannot be read as such: 10");
      assertRefused("'abc'", "EMBEDDED", "is declared as EMBEDDED but a stored value cannot be read as such: abc");
      assertRefused("[1, 2]", "LIST OF STRING", "is declared as LIST OF STRING but a stored value cannot be read as such: [1, 2]");
      assertRefused("10", "LIST OF INTEGER", "is declared as LIST OF INTEGER but a stored value cannot be read as such: 10");
      assertRefused("{'@type': 'Other', 'x': 1}", "EMBEDDED OF Addr",
          "is declared as EMBEDDED OF Addr but a stored value cannot be read as such");
      // no lossless widening: a string or a fraction is not an INTEGER
      assertRefused("['a', 'b']", "LIST OF INTEGER", "is declared as LIST OF INTEGER but a stored value cannot be read as such");
      assertRefused("[1.5, 2.5]", "LIST OF INTEGER", "is declared as LIST OF INTEGER but a stored value cannot be read as such");
      assertRefused("[1.5, 2.5]", "LIST OF LONG", "is declared as LIST OF LONG but a stored value cannot be read as such");
    }

    private void assertAccepted(final String stored, final String declaration) {
      final String typeName = newTypeWithRecord(stored);
      database.command("sql", "CREATE PROPERTY " + typeName + ".p " + declaration);
      assertThat(database.getSchema().getType(typeName).existsProperty("p")).isTrue();
      assertThat(updateOtherProperty(typeName)).as("%s over %s", declaration, stored).isNull();
    }

    private void assertRefused(final String stored, final String declaration, final String message) {
      final String typeName = newTypeWithRecord(stored);
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY " + typeName + ".p " + declaration))
          .hasMessageContaining(message);
      // the refused declaration is not left behind
      assertThat(database.getSchema().getType(typeName).existsProperty("p")).isFalse();
      assertThat(updateOtherProperty(typeName)).isNull();
    }

    /** Declares the property through the Java API, which does not scan the stored records, and tries to save the record. */
    private boolean saveAcceptsUnderDeclaration(final String stored, final String declaration) {
      final String typeName = newTypeWithRecord(stored);
      final DocumentType type = database.getSchema().getType(typeName);
      final int of = declaration.indexOf(" OF ");
      if (of < 0)
        type.createProperty("p", Type.valueOf(declaration));
      else
        type.createProperty("p", Type.valueOf(declaration.substring(0, of)), declaration.substring(of + 4));
      return updateOtherProperty(typeName) == null;
    }

    private String newTypeWithRecord(final String stored) {
      final String typeName = "T" + typeCounter++;
      database.command("sql", "CREATE DOCUMENT TYPE " + typeName);
      database.transaction(() -> database.command("sql", "INSERT INTO " + typeName + " SET p = " + stored));
      return typeName;
    }

    /** @return null when the record took the update, otherwise why it was refused */
    private String updateOtherProperty(final String typeName) {
      try {
        database.transaction(() -> database.command("sql", "UPDATE " + typeName + " SET z = 1"));
        return null;
      } catch (final RuntimeException e) {
        return e.getMessage();
      }
    }
  }
}
