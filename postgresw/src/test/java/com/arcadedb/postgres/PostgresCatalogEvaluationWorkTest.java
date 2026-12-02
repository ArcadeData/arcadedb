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
package com.arcadedb.postgres;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The work budget of a catalog statement counts what evaluating its expressions costs, not only the rows they are evaluated
 * against: a condition or a projection that is wide is paid for each time it is evaluated, so a wide one over many rows is refused
 * like a narrow one over too many.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostgresCatalogEvaluationWorkTest {
  private static final String DATABASE_PATH = "./target/databases/PostgresCatalogEvaluationWorkTest";
  private static final String USER          = "root";

  /** Elements of a list that holds no value to find: every one of them is read by every evaluation. */
  private static final int WIDE_LIST   = 8_000;
  /** Rows enough that a list of {@link #WIDE_LIST} elements read for each of them is far over what a statement may spend. */
  private static final int MANY_ROWS   = 30_000;
  /** Conjuncts of a condition that holds, so that every one of them is evaluated for each row. */
  private static final int CONJUNCTS   = 2_500;
  /** Columns of the type the one-row-per-entity statements read. */
  private static final int COLUMNS     = 1_000;
  /** A list long enough that reading it for each of {@link #COLUMNS} rows is over what a statement may spend. */
  private static final int LONGER_LIST = 200_000;

  private Database database;

  @BeforeEach
  void createDatabase() {
    final DatabaseFactory factory = new DatabaseFactory(DATABASE_PATH);
    if (factory.exists())
      factory.open().drop();

    database = factory.create();
    database.transaction(() -> {
      database.getSchema().createDocumentType("Person");
      database.getSchema().createDocumentType("Note");
    });
  }

  @AfterEach
  void dropDatabase() {
    if (database != null && database.isOpen())
      database.drop();
  }

  private static String list(final int elements) {
    return "0, ".repeat(elements - 1) + "0";
  }

  private static String conjuncts(final int count) {
    return "g.n > 0 and ".repeat(count - 1) + "g.n > 0";
  }

  private void assertRefused(final String statement) {
    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    assertThatThrownBy(() -> PostgresCatalog.resolve(statement, database, USER)).as(statement.substring(0, Math.min(80, statement.length())))
        .isInstanceOf(PostgresCatalog.WorkLimitExceeded.class);
    stopwatch.assertGaveUpWithin(30_000, "the work of a wide statement over many rows, charged as it is spent");
  }

  // ---------------------------------------------------------------- conditions of a join

  @Test
  void aWideConditionOfAJoinIsChargedForEveryRowItIsEvaluatedFor() {
    assertRefused("select g.n from pg_database d, generate_series(1, " + MANY_ROWS + ") as g(n) where g.n in (" + list(WIDE_LIST) + ")");
  }

  @Test
  void aConditionOfManyConjunctsIsChargedForEveryRowItIsEvaluatedFor() {
    assertRefused("select g.n from pg_database d, generate_series(1, 10000) as g(n) where " + conjuncts(CONJUNCTS));
  }

  @Test
  void aWideConditionOfAnInnerJoinIsChargedForEveryRowItIsEvaluatedFor() {
    assertRefused("select g.n from pg_database d join generate_series(1, " + MANY_ROWS + ") as g(n) on g.n in (" + list(WIDE_LIST) + ")");
  }

  @Test
  void aWideConditionOfAnOuterJoinIsChargedForEveryRowItIsEvaluatedFor() {
    assertRefused("select d.datname, g.n from pg_database d left join generate_series(1, " + MANY_ROWS + ") as g(n) on g.n in ("
        + list(WIDE_LIST) + ")");
  }

  @Test
  void aWideConditionOfASelfJoinOfACatalogRelationIsChargedForEveryRowItIsEvaluatedFor() {
    // the rows of the second entry are the ones the first is paired with, a cross product of a relation with itself
    database.transaction(() -> {
      for (int i = 0; i < 80; i++)
        database.getSchema().createDocumentType("Item" + i);
    });
    assertRefused("select a.relname from pg_class a, pg_class b where a.relname in (" + list(60_000) + ") or b.relname = 'none'");
  }

  // ---------------------------------------------------------------- what is projected

  @Test
  void aWideProjectionIsChargedForEveryRowItIsEvaluatedFor() {
    assertRefused("select g.n in (" + list(WIDE_LIST) + ") as found from pg_database d, generate_series(1, " + MANY_ROWS + ") as g(n)");
  }

  @Test
  void aWideGroupKeyIsChargedForEveryRowItIsEvaluatedFor() {
    assertRefused("select count(*) as total from pg_database d, generate_series(1, " + MANY_ROWS + ") as g(n) group by g.n in ("
        + list(WIDE_LIST) + ")");
  }

  @Test
  void aWideAggregatedExpressionIsChargedForEveryRowItIsEvaluatedFor() {
    assertRefused("select count(g.n in (" + list(WIDE_LIST) + ")) as total from pg_database d, generate_series(1, " + MANY_ROWS
        + ") as g(n)");
    assertRefused("select string_agg('a', case when g.n in (" + list(WIDE_LIST) + ") then ',' else ';' end) as joined from "
        + "pg_database d, generate_series(1, " + MANY_ROWS + ") as g(n)");
  }

  @Test
  void aWideWindowKeyIsChargedForEveryRowItIsEvaluatedFor() {
    assertRefused("select row_number() over (order by g.n in (" + list(WIDE_LIST) + ")) as r from pg_database d, generate_series(1, "
        + MANY_ROWS + ") as g(n)");
  }

  // ---------------------------------------------------------------- one row per entity

  @Test
  void aWideConditionOverTheRowsOfARelationIsChargedForEveryRow() {
    createColumns();
    assertRefused("select attname from pg_attribute where attname in (" + list(LONGER_LIST) + ")");
  }

  @Test
  void aWideProjectionOverTheRowsOfARelationIsChargedForEveryRow() {
    createColumns();
    assertRefused("select attname in (" + list(LONGER_LIST) + ") as found from pg_attribute");
  }

  @Test
  void aWideConditionOfAnOuterJoinOverTheRowsOfARelationIsChargedForEveryRow() {
    createColumns();
    assertRefused("select a.attname, c.relname from pg_attribute a left join pg_class c on a.attname in (" + list(LONGER_LIST) + ")");
  }

  private void createColumns() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType("Wide");
      for (int i = 0; i < COLUMNS; i++)
        type.createProperty("c" + i, Type.STRING);
    });
  }

  // ---------------------------------------------------------------- what is still answered

  @Test
  void aConditionOfTheUsualSizeIsAnsweredOverManyRows() {
    final PostgresCatalog.Answer answer = PostgresCatalog.resolve("select g.n from pg_database d, generate_series(1, 100000) as g(n) "
        + "where g.n in (1, 2, 3, 4, 5, 6, 7, 8, 9, 10) and g.n > 0 and d.datname is not null", database, USER);

    assertThat(answer).isNotNull().isNotSameAs(PostgresCatalog.DECLINED);
    assertThat(answer.rows).hasSize(10);
  }

  @Test
  void aWideConditionOverFewRowsIsAnswered() {
    final PostgresCatalog.Answer answer = PostgresCatalog.resolve("select g.n from pg_database d, generate_series(1, 20) as g(n) "
        + "where g.n in (" + list(WIDE_LIST) + ", 5, 6)", database, USER);

    assertThat(answer).isNotNull().isNotSameAs(PostgresCatalog.DECLINED);
    assertThat(answer.rows).hasSize(2);
  }

  @Test
  void theKeysOfAWindowAreChargedWhereTheyAreEvaluatedAndNotAgainWhereTheNumberIsRead() {
    // a key that costs 3.1 million units over these rows is evaluated once for each of them; had the number read back for every row
    // charged the key a second time, the statement would spend 6.2 million of the 5 million it may
    final String key = "g.n in (" + list(50_000) + ")";
    final String rows = " from pg_database d, generate_series(1, 1000) as g(n)";

    for (final String statement : List.of( //
        "select row_number() over (partition by " + key + ") as r" + rows, //
        "select row_number() over (order by " + key + ") as r" + rows)) {
      final PostgresCatalog.Answer answer = PostgresCatalog.resolve(statement, database, USER);
      assertThat(answer).as(statement.substring(0, 60)).isNotNull().isNotSameAs(PostgresCatalog.DECLINED);
      assertThat(answer.rows).hasSize(1000);
    }
  }

  @Test
  void theStatementsOfACatalogClientAreAnswered() {
    for (final String statement : List.of(
        "select c.relname, n.nspname from pg_class c join pg_namespace n on c.relnamespace = n.oid where c.relkind in ('r', 'v') "
            + "and n.nspname !~ '^pg_' and c.relname like 'P%' order by c.relname",
        "select c.oid, i.indexrelid from pg_class c left join pg_index i on c.oid = i.indrelid where c.relname ~ '^(Person|Note)$'",
        "select a.attname, a.attnum, case when a.attnotnull then 'NO' else 'YES' end as nullable from pg_attribute a "
            + "where a.attnum > 0 and not a.attisdropped order by a.attnum")) {
      final PostgresCatalog.Answer answer = PostgresCatalog.resolve(statement, database, USER);
      assertThat(answer).as(statement).isNotNull().isNotSameAs(PostgresCatalog.DECLINED);
    }
  }

  // ---------------------------------------------------------------- the size of the values an expression builds

  /** A text of 50,000 characters whose lower and upper case differ, so that changing either builds another text. */
  private static final String LONG_TEXT = "'" + "Xx".repeat(25_000) + "'";

  private static String grownBy(final int levels) {
    String expression = "'s'";
    for (int level = 0; level < levels; level++)
      expression = "replace(" + expression + ", 's', 'ssssssss')";
    return expression;
  }

  private static String fromEntries(final int entries) {
    final StringBuilder from = new StringBuilder("pg_database d0");
    for (int i = 1; i < entries; i++)
      from.append(", pg_database d").append(i);
    return from.toString();
  }

  @Test
  void aTextThatGrowsAtEveryLevelOfNestedCallsIsChargedForItsLengthBeforeItIsBuilt() {
    // eight times as long at each level: nine of them are 134 million characters, from a statement of a few hundred
    assertRefused("select length(" + grownBy(9) + ") as n from pg_database");
    assertRefused("select length(" + grownBy(12) + ") as n from pg_database");
  }

  @Test
  void aTextBuiltForEveryRowIsChargedForItsLength() {
    for (final String expression : List.of(LONG_TEXT + " || 'y'", "concat(" + LONG_TEXT + ", 'y')", "lower(" + LONG_TEXT + ")",
        "upper(" + LONG_TEXT + ")", "replace(" + LONG_TEXT + ", 'X', 'y')", "substring(" + LONG_TEXT + ", 2)"))
      assertRefused("select " + expression + " as v from pg_database d, generate_series(1, 1000) as g(n)");
  }

  @Test
  void aTextAnAggregateJoinsIsChargedForItsLengthAsItIsJoined() {
    assertRefused("select string_agg(" + LONG_TEXT + ", ',') as v from pg_database d, generate_series(1, 1000) as g(n)");
    assertRefused("select array_to_string(array(select " + LONG_TEXT + " from generate_series(1, 1000) as g(n)), ',') as v "
        + "from pg_database");
  }

  @Test
  void theValuesOfAnAggregateAreChargedOneByOneBeforeTheyAreJoined() {
    final List<Long> charged = new ArrayList<>();
    final PostgresCatalogExpression.Resolver resolver = new PostgresCatalogExpression.Resolver() {
      @Override
      public Object column(final String qualifier, final String name) {
        return PostgresCatalogExpression.UNKNOWN;
      }

      @Override
      public Object function(final String name, final List<Object> arguments) {
        return PostgresCatalogExpression.UNKNOWN;
      }

      @Override
      public void building(final long characters) {
        charged.add(characters);
      }
    };

    // the delimiter of a value is the one before it, so the first value has none
    final PostgresCatalogJoin.Budget unlimited = units -> {
    };
    final Object joined = PostgresCatalogRowSets.aggregateOf("string_agg", List.of("ab", "cde", "f"), List.of(",", ";", "-"),
        unlimited, resolver);

    assertThat(joined).isEqualTo("ab;cde-f");
    assertThat(charged).containsExactly(2L, 4L, 2L);
  }

  @Test
  void theTextOfTheUsualSizeIsAnswered() {
    PostgresCatalog.Answer answer = PostgresCatalog.resolve("select length(" + grownBy(6) + ") as n from pg_database", database, USER);
    assertThat(answer).isNotNull().isNotSameAs(PostgresCatalog.DECLINED);
    assertThat(answer.rows.get(0).get("n")).isEqualTo(262_144L);

    answer = PostgresCatalog.resolve("select upper(relname) || '-' || lower(relname) as v, replace(relname, 'o', '0') as w, "
        + "concat(relname, ':', relkind) as x from pg_class where relname like 'P%' or relname like 'N%' order by relname", database,
        USER);
    assertThat(answer).isNotNull().isNotSameAs(PostgresCatalog.DECLINED);
    assertThat(answer.rows).hasSize(2);
    assertThat(answer.rows.get(0).get("v")).isEqualTo("NOTE-note");
    assertThat(answer.rows.get(0).get("w")).isEqualTo("N0te");
    assertThat(answer.rows.get(0).get("x")).isEqualTo("Note:r");

    answer = PostgresCatalog.resolve("select string_agg(relname, ',') as names, array_to_string(array(select relname from pg_class "
        + "where relkind = 'r'), ';') as listed from pg_class where relkind = 'r'", database, USER);
    assertThat(answer).isNotNull().isNotSameAs(PostgresCatalog.DECLINED);
    assertThat(answer.rows).hasSize(1);
    assertThat(answer.rows.get(0).get("names")).isEqualTo("Note,Person");
    assertThat(answer.rows.get(0).get("listed")).isEqualTo("Note;Person");
  }

  @Test
  void aFromListOfMoreEntriesThanAStatementMayJoinIsRefused() {
    assertRefused("select count(*) as c from " + fromEntries(65));
    assertRefused("select count(*) as c from " + fromEntries(5_000));
  }

  @Test
  void aFromListOfTheMostEntriesAStatementMayJoinIsAnswered() {
    for (final int entries : new int[] { 3, 8, 64 }) {
      final PostgresCatalog.Answer answer = PostgresCatalog.resolve("select count(*) as c from " + fromEntries(entries), database, USER);
      assertThat(answer).as("%d entries", entries).isNotNull().isNotSameAs(PostgresCatalog.DECLINED);
      assertThat(answer.rows.get(0).get("c")).as("%d entries", entries).isEqualTo(1L);
    }
  }

  @Test
  void aBindingIsChargedForTheEntriesItHolds() {
    // 50,000 bindings, each holding a row and a flag for each of 61 entries: far more than the one unit a binding of two costs
    assertRefused("select count(*) as c from generate_series(1, 50000) as g(n), " + fromEntries(60));
  }

  @Test
  void manyBindingsOfAFewEntriesAreAnswered() {
    final PostgresCatalog.Answer answer = PostgresCatalog.resolve(
        "select count(*) as c from generate_series(1, 100000) as g(n), pg_database d", database, USER);
    assertThat(answer).isNotNull().isNotSameAs(PostgresCatalog.DECLINED);
    assertThat(answer.rows.get(0).get("c")).isEqualTo(100_000L);
  }

  // ---------------------------------------------------------------- the size of an expression

  @Test
  void theSizeOfAnExpressionIsTheNumberOfNodesItIsParsedInto() {
    assertThat(nodesOf("1")).isEqualTo(1);
    assertThat(nodesOf("relname")).isEqualTo(1);
    assertThat(nodesOf("relname = 'x'")).isEqualTo(3);
    assertThat(nodesOf("(relname = 'x')")).isEqualTo(3);
    assertThat(nodesOf("relname = 'x' and relkind in ('r', 'v', 'm')")).isEqualTo(3 + 1 + 1 + 3 + 1);
    assertThat(nodesOf("not relname is null")).isEqualTo(3);
    assertThat(nodesOf("-oid")).isEqualTo(2);
    assertThat(nodesOf("lower(relname) || upper(relkind)")).isEqualTo(5);
    assertThat(nodesOf("case relkind when 'r' then 'TABLE' when 'v' then 'VIEW' else 'OTHER' end")).isEqualTo(7);
    assertThat(nodesOf("indkey[0]")).isEqualTo(3);
    assertThat(nodesOf("oid = any (current_schemas(true))")).isEqualTo(4);
    assertThat(nodesOf("exists (select 1 from pg_class)")).isEqualTo(1);
    // reading the number a window call has been given is a lookup: its keys are charged where they are evaluated
    assertThat(nodesOf("row_number() over (partition by relkind order by relname)")).isEqualTo(1);
  }

  @Test
  void aLongTextCountsForItsLengthAsWell() {
    assertThat(nodesOf("'" + "a".repeat(32_000) + "'")).isGreaterThan(1_000);
    assertThat(nodesOf("lower('" + "a".repeat(32_000) + "')")).isGreaterThan(1_000);
    assertThat(nodesOf("'" + "a".repeat(10) + "'")).isEqualTo(1);
  }

  @Test
  void theSizeOfAWideExpressionIsAddedUpAsItIsParsed() {
    assertThat(nodesOf("oid in (" + list(50_000) + ")")).isEqualTo(50_002);
    assertThat(nodesOf("oid in (" + list(50_000) + ") and oid in (" + list(50_000) + ")")).isEqualTo(100_005);
  }

  private static int nodesOf(final String expression) {
    final PostgresCatalogExpression parsed = PostgresCatalogExpression.parse(PostgresCatalogToken.tokenize(expression));
    assertThat(parsed).as("expression did not parse: %s", expression).isNotNull();
    return parsed.nodes();
  }
}
