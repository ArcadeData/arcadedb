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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeIndexBuilder;
import com.arcadedb.serializer.BinaryComparator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.IntPredicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16338: past 2^53 SQL compared a LONG with the shortest decimal of a DOUBLE, not with the number it holds: the double 2^60 was not
 * equal to 1152921504606846976 and was equal to 1152921504606847000. Every operator, the grouping and the indexes read the number now.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class SQLLargeNumberComparisonTest extends TestHelper {
  private static final long     TWO_60      = 1L << 60;
  /** The number the shortest decimal of the double 2^60 spells: another number. */
  private static final long     TWO_60_TEXT = 1152921504606847000L;
  private static final Number[] NUMBERS     = { TWO_60, (double) TWO_60, TWO_60_TEXT, TWO_60 - 1, TWO_60 + 1, TWO_60 + 256, (double) (TWO_60 + 256),
      Long.MIN_VALUE, (double) Long.MIN_VALUE, Long.MIN_VALUE + 1, Long.MAX_VALUE, 0x1p63, 1L << 53, 0x1p53, (1L << 53) + 1, 0x1p54 + 4,
      (1L << 54) + 4, -TWO_60, -(double) TWO_60, 3L, 3.5d, 1e300 };

  private static final Map<String, IntPredicate> OPERATORS = Map.of("=", c -> c == 0, "<>", c -> c != 0, "<", c -> c < 0, "<=", c -> c <= 0, ">",
      c -> c > 0, ">=", c -> c >= 0);

  @Test
  void theStatementsOfTheReport() {
    database.getSchema().createDocumentType("T2");
    insert("T2", 0, 0x1p60);
    insert("T2", 1, -0x1p63);
    assertThat(ids("SELECT FROM T2 WHERE k = 1152921504606846976", Map.of())).containsExactly(0);
    assertThat(ids("SELECT FROM T2 WHERE k = 1152921504606847000", Map.of())).isEmpty();
    assertThat(ids("SELECT FROM T2 WHERE k = -9223372036854775808", Map.of())).containsExactly(1);
    assertThat(ids("SELECT FROM T2 WHERE k IN [1152921504606846976, 1]", Map.of())).containsExactly(0);
    assertThat(ids("SELECT FROM T2 WHERE k NOT IN [1152921504606847000, 1]", Map.of())).containsExactly(0, 1);
    assertThat(ids("SELECT FROM T2 WHERE k BETWEEN 1152921504606846976 AND 1152921504606846976", Map.of())).containsExactly(0);
    assertThat(ids("SELECT FROM T2 WHERE k > 1152921504606846976", Map.of())).isEmpty();
  }

  @Test
  void everyOperatorComparesTheNumbersThemselves() {
    database.getSchema().createDocumentType("N");
    for (int i = 0; i < NUMBERS.length; i++)
      insert("N", i, NUMBERS[i]);

    for (final Number bound : NUMBERS) {
      for (final Map.Entry<String, IntPredicate> operator : OPERATORS.entrySet())
        assertThat(ids("SELECT FROM N WHERE k " + operator.getKey() + " :v", Map.of("v", bound))).as("k %s %s", operator.getKey(), bound)
            .containsExactlyElementsOf(expected(bound, operator.getValue()));
      assertThat(ids("SELECT FROM N WHERE k IN :v", Map.of("v", List.of(bound, 7)))).as("k IN %s", bound)
          .containsExactlyElementsOf(expected(bound, c -> c == 0));
      assertThat(ids("SELECT FROM N WHERE k BETWEEN :v AND :v", Map.of("v", bound))).as("k BETWEEN %s", bound)
          .containsExactlyElementsOf(expected(bound, c -> c == 0));
    }
  }

  @Test
  void anIndexChangesNoAnswer() {
    for (final Type type : new Type[] { Type.LONG, Type.DOUBLE, Type.FLOAT, Type.DECIMAL, null }) {
      final String name = "I" + (type == null ? "Undeclared" : type.name());
      for (final String typeName : new String[] { name, name + "Scan" }) {
        final DocumentType created = database.getSchema().createDocumentType(typeName);
        if (type != null)
          created.createProperty("k", type);
        for (int i = 0; i < NUMBERS.length; i++)
          if ((type != Type.LONG || NUMBERS[i] instanceof Long) && (type != Type.FLOAT || NUMBERS[i].doubleValue() != 1e300))
            insert(typeName, i, NUMBERS[i]);
      }
      if (type != null)
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, name, "k");
      else
        undeclaredIndex(name, Schema.INDEX_TYPE.LSM_TREE, false);

      final List<Number> bounds = new ArrayList<>(List.of(NUMBERS));
      bounds.add(new BigDecimal(TWO_60));
      bounds.add(new BigDecimal(TWO_60_TEXT));
      bounds.add(new BigDecimal("1152921504606846990"));
      bounds.add(new BigDecimal("1.152921504606847E18"));
      if (type != null) // a Float equals every double that narrows to it, which a key of text cannot find
        bounds.add((float) TWO_60);
      for (final Number bound : bounds)
        for (final String condition : new String[] { "k = :v", "k < :v", "k <= :v", "k > :v", "k >= :v", "k IN :list", "k BETWEEN :v AND :v" }) {
          final Map<String, Object> params = Map.of("v", bound, "list", List.of(bound, 7));
          assertThat(ids("SELECT FROM " + name + " WHERE " + condition, params)).as("%s: %s with %s (%s)", name, condition, bound,
              bound.getClass().getSimpleName()).isEqualTo(ids("SELECT FROM " + name + "Scan WHERE " + condition, params));
        }
    }
  }

  /** The comparison of a record with the number looked up is no read of the application: its listeners run once for each row. */
  @Test
  void theReadEventsFireOncePerRow() {
    database.getSchema().createDocumentType("E");
    insert("E", 0, 0x1p60);
    insert("E", 1, TWO_60_TEXT);
    undeclaredIndex("E", Schema.INDEX_TYPE.LSM_TREE, false);
    final List<Integer> read = new ArrayList<>();
    final AfterRecordReadListener listener = record -> {
      read.add(record.asDocument().getInteger("id"));
      return record;
    };
    database.getSchema().getType("E").getEvents().registerListener(listener);
    try {
      assertThat(ids("SELECT FROM E WHERE k = :v", Map.of("v", TWO_60))).containsExactly(0);
    } finally {
      database.getSchema().getType("E").getEvents().unregisterListener(listener);
    }
    assertThat(read).containsExactly(0);
  }

  /** Two items with one text are not equal to the same records: neither takes the place of the other. */
  @Test
  void anItemMoreInTheListLosesNoRecord() {
    database.getSchema().createDocumentType("L");
    insert("L", 0, 0x1p60);
    insert("L", 1, TWO_60_TEXT);
    undeclaredIndex("L", Schema.INDEX_TYPE.LSM_TREE, false);
    final BigDecimal decimal = new BigDecimal(TWO_60_TEXT);
    assertThat(ids("SELECT FROM L WHERE k IN :v", Map.of("v", List.of(decimal)))).containsExactly(0, 1);
    assertThat(ids("SELECT FROM L WHERE k IN :v", Map.of("v", List.of(TWO_60_TEXT, decimal)))).containsExactly(0, 1);
    assertThat(ids("SELECT FROM L WHERE k IN :v", Map.of("v", List.of(decimal, TWO_60_TEXT)))).containsExactly(0, 1);
  }

  /** A declared column beside the undeclared one is compared by the index, with the bound of its own type. */
  @Test
  void aDeclaredColumnBesideAnUndeclaredOneIsLeftToTheIndex() {
    for (final Type declared : new Type[] { Type.DECIMAL, Type.DOUBLE, Type.FLOAT, Type.LONG }) {
      for (final String name : new String[] { "C" + declared, "C" + declared + "Scan" }) {
        database.getSchema().createDocumentType(name).createProperty("d", declared);
        for (int i = 0; i < NUMBERS.length; i++)
          if ((declared != Type.LONG || NUMBERS[i] instanceof Long) && (declared != Type.FLOAT || NUMBERS[i].doubleValue() != 1e300)) {
            final int id = i;
            database.transaction(() -> database.newDocument(name).set("id", id).set("k", TWO_60).set("d", NUMBERS[id]).save());
          }
      }
      final TypeIndexBuilder builder = database.getSchema().buildTypeIndex("C" + declared, new String[] { "k", "d" });
      builder.withDefaultKeyTypesForUndeclaredProperties(new Type[] { Type.STRING, Type.STRING });
      builder.withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).create();
      final List<Number> bounds = new ArrayList<>(List.of(NUMBERS));
      bounds.add((float) TWO_60);
      bounds.add(new BigDecimal(TWO_60_TEXT));
      for (final Number bound : bounds)
        for (final String operator : new String[] { "=", "<=", ">" }) {
          final Map<String, Object> params = Map.of("k", (double) TWO_60, "d", bound);
          assertThat(ids("SELECT FROM C" + declared + " WHERE k = :k AND d " + operator + " :d", params)).as("%s %s %s (%s)", declared, operator,
              bound, bound.getClass().getSimpleName()).isEqualTo(ids("SELECT FROM C" + declared + "Scan WHERE k = :k AND d " + operator + " :d", params));
        }
    }
  }

  /** The entries of the items of a list are held to the bounds of the seek that finds them, under each text of the number. */
  @Test
  void anItemIsFoundUnderBothTextsBesideAWidenedColumn() {
    for (final String name : new String[] { "I", "IScan" }) {
      database.getSchema().createDocumentType(name).createProperty("d", Type.DECIMAL);
      database.transaction(() -> {
        int id = 0;
        for (final Number item : new Number[] { TWO_60, (double) TWO_60, TWO_60_TEXT, 5 })
          for (final String d : new String[] { "1.5", "1.50000000000000001", "2.5" })
            database.newDocument(name).set("id", id++).set("k", List.of(item, 7)).set("d", new BigDecimal(d)).save();
      });
    }
    final TypeIndexBuilder builder = database.getSchema().buildTypeIndex("I", new String[] { "k by item", "d" });
    builder.withDefaultKeyTypesForUndeclaredProperties(new Type[] { Type.STRING, Type.STRING });
    builder.withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).create();
    for (final Number item : new Number[] { TWO_60, (double) TWO_60, TWO_60_TEXT })
      for (final String operator : new String[] { "=", ">=" }) {
        final Map<String, Object> params = Map.of("k", item, "d", 1.5d);
        final String where = " WHERE k CONTAINS :k AND d " + operator + " :d";
        try (final ResultSet plan = database.query("sql", "EXPLAIN SELECT FROM I" + where, params)) {
          assertThat(plan.getExecutionPlan().get().prettyPrint(0, 2)).contains("FETCH FROM INDEX");
        }
        assertThat(ids("SELECT FROM I" + where, params)).as("%s %s", item, operator).isNotEmpty()
            .isEqualTo(ids("SELECT FROM IScan" + where, params));
      }
  }

  /**
   * An entry whose record is not on the page the transaction holds is read again by the step that loads the records, and what comes back is
   * still compared with the number.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aRecordMissingFromAPinnedPageIsReadAgain(final boolean widened) throws InterruptedException {
    database.getSchema().buildDocumentType().withName("R").withTotalBuckets(1).create().createProperty("d", Type.DECIMAL);
    final TypeIndexBuilder builder = database.getSchema().buildTypeIndex("R", new String[] { "k", "d" });
    builder.withDefaultKeyTypesForUndeclaredProperties(new Type[] { Type.STRING, Type.STRING });
    builder.withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).create();
    database.transaction(() -> database.newDocument("R").set("id", 0).set("k", 1).set("d", BigDecimal.ONE).save());
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      // the page of the bucket is held from here on, the ones of the index are not
      assertThat(ids("SELECT FROM R", Map.of())).containsExactly(0);
      final Thread writer = new Thread(() -> database.transaction(() -> {
        database.newDocument("R").set("id", 1).set("k", (double) TWO_60).set("d", BigDecimal.ONE).save();
        database.newDocument("R").set("id", 2).set("k", TWO_60_TEXT).set("d", BigDecimal.ONE).save();
      }));
      writer.start();
      writer.join();
      assertThat(ids("SELECT FROM R WHERE k = :k AND d = :d", Map.of("k", TWO_60, "d", widened ? (Object) 1d : BigDecimal.ONE)))
          .containsExactly(1);
    } finally {
      database.rollback();
    }
  }

  /** The conversion of a key is shared by the writes: the entries of an existing index stay where they are. */
  @Test
  void theKeyOfAFloatIsTheOneItHasAlwaysHad() {
    assertThat(Type.convertIndexKeyOrNull(database, 0x1p60f, Long.class)).isEqualTo(TWO_60);
    assertThat(Type.convertIndexKeyOrNull(database, 33554448f, Integer.class)).isEqualTo(33554448);

    // an entry an earlier version wrote for a FLOAT is under the integer its bits hold: found and removed with the same FLOAT
    database.getSchema().buildDocumentType().withName("F").withTotalBuckets(1).create().createProperty("k", Type.LONG);
    final IndexInternal index = ((TypeIndex) database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "F", "k"))
        .getIndexesOnBuckets()[0];
    final Object[] stored = { TWO_60 };
    final Object[] sought = { 0x1p60f };
    database.transaction(() -> database.newDocument("F").set("k", TWO_60).save());
    assertThat(entries(index, sought)).isEqualTo(1);
    database.transaction(() -> index.remove(sought));
    assertThat(entries(index, stored)).isZero();
    database.transaction(() -> index.put(sought, new RID[] { new RID(index.getAssociatedBucketId(), 0) }));
    assertThat(entries(index, stored)).isEqualTo(1);
  }

  /** The same grid in openCypher, whose lookups read a FLOAT as they compare it. */
  @Test
  void anIndexChangesNoAnswerInOpenCypher() {
    for (final String name : new String[] { "V", "VScan" }) {
      database.getSchema().createVertexType(name).createProperty("k", Type.LONG);
      database.transaction(() -> {
        int id = 0;
        for (final long k : new long[] { TWO_60, TWO_60_TEXT, 1152921500000000000L, 33554448L, 33554450L })
          database.newVertex(name).set("id", id++).set("k", k).save();
      });
    }
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "V", "k");
    for (final Number bound : new Number[] { TWO_60, 0x1p60, 0x1p60f, 33554448f, 33554450d })
      for (final String operator : new String[] { "=", "<", "<=", ">", ">=" })
        assertThat(cypherIds("V", operator, bound)).as("k %s %s (%s)", operator, bound, bound.getClass().getSimpleName())
            .isEqualTo(cypherIds("VScan", operator, bound));
  }

  private List<Integer> cypherIds(final String label, final String operator, final Number bound) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:" + label + ") WHERE n.k " + operator + " $v RETURN n.id AS id ORDER BY id",
        Map.of("v", bound))) {
      return rs.stream().map(r -> r.<Number>getProperty("id").intValue()).toList();
    }
  }

  @Test
  void equalNumbersAreOneGroup() {
    database.getSchema().createDocumentType("G");
    insert("G", 0, TWO_60);
    insert("G", 1, (double) TWO_60);
    insert("G", 2, TWO_60_TEXT);
    insert("G", 3, new BigDecimal(TWO_60));
    assertThat(count("SELECT DISTINCT k FROM G")).isEqualTo(2);
    assertThat(count("SELECT k, count(*) FROM G GROUP BY k")).isEqualTo(2);
    try (final ResultSet rs = database.query("sql", "SELECT count(DISTINCT k) AS c FROM G")) {
      assertThat(((Number) rs.next().getProperty("c")).intValue()).isEqualTo(2);
    }
  }

  /** A sort needs one order over every pair of a column that mixes the classes. */
  @Test
  void theOrderOfMixedNumbersIsTransitive() {
    final List<Number> numbers = new ArrayList<>(List.of(NUMBERS));
    for (final String decimal : new String[] { "1152921504606846975.5", "1152921504606846980", "1152921504606846990", "1152921504606847000",
        "1152921504606847010", "-9223372036854775808", "-9223372036854776000", "9007199254740992.5", "3.5", "1E23" })
      numbers.add(new BigDecimal(decimal));
    numbers.add((float) TWO_60);
    numbers.add(3.5f);
    numbers.add(new BigDecimal("1e23").toBigInteger());
    for (final Number a : numbers)
      for (final Number b : numbers) {
        final int ab = Integer.signum(BinaryComparator.compareNumbers(a, b));
        assertThat(Integer.signum(BinaryComparator.compareNumbers(b, a))).as("%s against %s", a, b).isEqualTo(-ab);
        for (final Number c : numbers)
          if (ab <= 0 && BinaryComparator.compareNumbers(b, c) <= 0)
            assertThat(BinaryComparator.compareNumbers(a, c)).as("%s <= %s <= %s", a, b, c).isLessThanOrEqualTo(0);
      }
  }

  /** A DECIMAL keeps being equal to the DOUBLE it is the text of, however many digits it is written with. */
  @Test
  void aDecimalAgainstADoubleIsUnchanged() {
    for (final String decimal : new String[] { "1152921504606847000", "1.152921504606847E18", "1152921504606846976" }) {
      assertThat(Type.numbersEqual(0x1p60, new BigDecimal(decimal))).as(decimal).isTrue();
      assertThat(Type.numbersEqual(new BigDecimal(decimal), 0x1p60)).as(decimal).isTrue();
    }
    assertThat(Type.numbersEqual(0x1p60, new BigDecimal("1152921504606846990"))).isFalse();
    assertThat(Type.numbersEqual(0.1d, new BigDecimal("0.1"))).isTrue();
    assertThat(Type.numbersEqual(1e23, new BigDecimal("1e23"))).isTrue();
  }

  static void undeclaredIndex(final Database database, final String type, final Schema.INDEX_TYPE indexType,
      final boolean unique) {
    final TypeIndexBuilder builder = database.getSchema().buildTypeIndex(type, new String[] { "k" });
    builder.withDefaultKeyTypesForUndeclaredProperties(new Type[] { Type.STRING });
    builder.withType(indexType).withUnique(unique).create();
  }

  private void undeclaredIndex(final String type, final Schema.INDEX_TYPE indexType, final boolean unique) {
    undeclaredIndex(database, type, indexType, unique);
  }

  private static List<Integer> expected(final Number bound, final IntPredicate operator) {
    final List<Integer> ids = new ArrayList<>();
    for (int i = 0; i < NUMBERS.length; i++)
      if (operator.test(exact(NUMBERS[i]).compareTo(exact(bound))))
        ids.add(i);
    return ids;
  }

  private static BigDecimal exact(final Number number) {
    return number instanceof Double d ? new BigDecimal(d) : BigDecimal.valueOf(number.longValue());
  }

  private void insert(final String type, final int id, final Number value) {
    database.transaction(() -> database.newDocument(type).set("id", id).set("k", value).save());
  }

  private List<Integer> ids(final String query, final Map<String, Object> params) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query, params)) {
      while (rs.hasNext())
        ids.add(rs.next().getProperty("id"));
    }
    ids.sort(null);
    return ids;
  }

  private static int entries(final IndexInternal index, final Object[] key) {
    int entries = 0;
    try (final IndexCursor cursor = index.get(key)) {
      for (; cursor.hasNext(); cursor.next())
        ++entries;
    }
    return entries;
  }

  private int count(final String query) {
    int count = 0;
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        rs.next();
        ++count;
      }
    }
    return count;
  }
}
