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
package com.arcadedb.query.sql.antlr;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.grammar.SQLLexer;
import com.arcadedb.query.sql.grammar.SQLParser;
import com.arcadedb.query.sql.parser.DropBucketStatement;
import com.arcadedb.query.sql.parser.Rid;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.query.sql.parser.TruncateBucketStatement;
import com.arcadedb.schema.DocumentType;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for how the SQL parser and its AST builder read a statement: octal literals, function names of more
 * than one dotted part, the rows of INSERT ... VALUES, keywords used as named parameters, and a clause keyword left
 * dangling after a target.
 */
class SqlParsingRegressionTest extends TestHelper {
  /*
   * #12082: a numeric literal with a leading {@code 0} followed by more digits is octal, as sql-syntax.adoc documents and the
   * lexer's {@code OCTAL_LITERAL} rule spells it ({@code 010} is 8, {@code -065} is -53), and it has that value wherever a number
   * is read: in an expression, in a value written to a record, in LIMIT/SKIP, in a range, and when the statement is served from
   * the literal-parameterized statement cache. The positions that name something with a number (a bucket count, a bucket id, the
   * parts of a RID) are not numeric literals: they keep reading decimal digits, and keep refusing hexadecimal and the L suffix.
   */
  // Regression: #12082
  @Test
  void octalLiteralsInExpressions() {
    final Result row = single("SELECT 010 AS a, -065 AS b, 010L AS c, 0 AS z, 07 AS s, 01 AS one, 0x10 AS hex, 10 AS dec");
    assertThat(row.<Object>getProperty("a")).isEqualTo(8);
    assertThat(row.<Object>getProperty("b")).isEqualTo(-53);
    assertThat(row.<Object>getProperty("c")).isEqualTo(8L);
    assertThat(row.<Object>getProperty("z")).isEqualTo(0);
    assertThat(row.<Object>getProperty("s")).isEqualTo(7);
    assertThat(row.<Object>getProperty("one")).isEqualTo(1);
    assertThat(row.<Object>getProperty("hex")).isEqualTo(16);
    assertThat(row.<Object>getProperty("dec")).isEqualTo(10);
  }

  // Regression: #12082
  @Test
  void octalLiteralsAtTheLongBounds() {
    // 21 sevens are 2^63 - 1 in octal, while the same digits read in decimal overflow a long
    final Result row = single(
        "SELECT 0777777777777777777777 AS max, -01000000000000000000000 AS min, -01000000000000000000000L AS minL, 020000000000 AS widened");
    assertThat(row.<Object>getProperty("max")).isEqualTo(Long.MAX_VALUE);
    assertThat(row.<Object>getProperty("min")).isEqualTo(Long.MIN_VALUE);
    assertThat(row.<Object>getProperty("minL")).isEqualTo(Long.MIN_VALUE);
    assertThat(row.<Object>getProperty("widened")).isEqualTo(2147483648L);

    // one more than the magnitude of Long.MIN_VALUE is still an overflow
    assertThatThrownBy(() -> database.query("sql", "SELECT -01000000000000000000001 AS v").close()).hasMessageContaining(
        "Invalid integer");
  }

  // Regression: #12082
  @Test
  void octalLiteralWrittenIntoRecords() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET n = 010, m = -065");
      database.command("sql", "UPDATE T SET k = 011 WHERE n = 010");
    });
    final Result row = single("SELECT n, m, k FROM T");
    assertThat(row.<Object>getProperty("n")).isEqualTo(8);
    assertThat(row.<Object>getProperty("m")).isEqualTo(-53);
    assertThat(row.<Object>getProperty("k")).isEqualTo(9);
  }

  // Regression: #12082
  @Test
  void octalLiteralInLimitSkipAndRanges() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE DOCUMENT TYPE L");
    database.transaction(() -> {
      for (int i = 0; i < 20; i++)
        database.command("sql", "INSERT INTO T SET n = ?", i);
      database.command("sql", "INSERT INTO L SET l = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]");
    });
    assertThat(count("SELECT FROM T LIMIT 010")).isEqualTo(8);
    assertThat(count("SELECT FROM T SKIP 010")).isEqualTo(12);

    // the range written without spaces is one token, with spaces it goes through the expression parser: they agree
    final Result row = single("SELECT l[01..010] AS r, l[01...010] AS e, l[01 .. 010] AS rs, l[01 ... 010] AS es, l[010] AS one FROM L");
    assertThat(row.<List<Integer>>getProperty("r")).containsExactly(1, 2, 3, 4, 5, 6, 7);
    assertThat(row.<List<Integer>>getProperty("e")).containsExactly(1, 2, 3, 4, 5, 6, 7, 8);
    assertThat(row.<List<Integer>>getProperty("rs")).containsExactly(1, 2, 3, 4, 5, 6, 7);
    assertThat(row.<List<Integer>>getProperty("es")).containsExactly(1, 2, 3, 4, 5, 6, 7, 8);
    assertThat(row.<Object>getProperty("one")).isEqualTo(8);

    // hexadecimal and the L suffix were never accepted in the range token, and still are not
    assertThatThrownBy(() -> database.query("sql", "SELECT l[0x1..0x3] AS r FROM L").close()).hasMessageContaining("range token");
    assertThatThrownBy(() -> database.query("sql", "SELECT l[1L..3L] AS r FROM L").close()).hasMessageContaining("range token");

    // a leading 0 followed by an 8 or a 9 never lexed as one number, so it never reached the range token: still a syntax error
    assertThatThrownBy(() -> database.query("sql", "SELECT l[08..10] AS r FROM L").close()).isInstanceOf(CommandSQLParsingException.class);
    assertThatThrownBy(() -> database.query("sql", "SELECT l[1..09] AS r FROM L").close()).isInstanceOf(CommandSQLParsingException.class);
  }

  // Regression: #12082
  @Test
  void bucketCountsBucketIdsAndRidPartsStayDecimal() {
    // a count is not a numeric literal: BUCKETS 010 is ten buckets, as it always was
    database.command("sql", "CREATE DOCUMENT TYPE T BUCKETS 010");
    final DocumentType type = database.getSchema().getType("T");
    assertThat(type.getBuckets(false)).hasSize(10);

    // hexadecimal and the L suffix were never accepted for a count, and still are not
    assertThatThrownBy(() -> database.command("sql", "CREATE DOCUMENT TYPE H BUCKETS 0x10")).isInstanceOf(RuntimeException.class);
    assertThatThrownBy(() -> database.command("sql", "CREATE DOCUMENT TYPE H BUCKETS 10L")).isInstanceOf(RuntimeException.class);
    assertThat(database.getSchema().existsType("H")).isFalse();

    // the new type reads its record from a RID written with a zero-padded position: the parts of a RID are decimal
    final int bucketId = type.getBuckets(false).getFirst().getFileId();
    database.transaction(() -> {
      for (int i = 0; i < 11; i++)
        database.command("sql", "INSERT INTO bucket:" + bucketId + " SET n = ?", i);
    });
    final RID tenth = single("SELECT @rid AS rid FROM #" + bucketId + ":010").getProperty("rid");
    assertThat(tenth).isEqualTo(new RID("#" + bucketId + ":10"));
  }

  // Regression: #12082
  /**
   * The bucket ids a statement names, and the parts of a RID, are addresses and not numeric literals: {@code bucket:010} is the
   * bucket 10, like {@code #10:0}, so one bucket number addresses one bucket whatever its spelling (a script that retargeted a
   * DROP or TRUNCATE BUCKET to another bucket would be a data loss). Checked on the parsed statement, so that it does not depend
   * on which bucket ids a database holds.
   */
  @Test
  void bucketIdsAndRidPartsInStatementsAreParsedAsDecimal() {
    assertThat(((SelectStatement) parseStatement("SELECT FROM bucket:010")).target.item.bucket.bucketNumber).isEqualTo(10);
    assertThat(((DropBucketStatement) parseStatement("DROP BUCKET 010")).id.getValue().intValue()).isEqualTo(10);
    assertThat(((TruncateBucketStatement) parseStatement("TRUNCATE BUCKET 010")).bucketNumber.getValue().intValue()).isEqualTo(10);

    final Rid rid = ((SelectStatement) parseStatement("SELECT FROM #010:010")).target.item.rids.getFirst();
    assertThat(rid.bucket.getValue().intValue()).isEqualTo(10);
    assertThat(rid.position.getValue().intValue()).isEqualTo(10);

    // hexadecimal was never accepted for a bucket id, and still is not
    assertThatThrownBy(() -> parseStatement("DROP BUCKET 0x10")).isInstanceOf(RuntimeException.class);
    assertThatThrownBy(() -> parseStatement("TRUNCATE BUCKET 0x10")).isInstanceOf(RuntimeException.class);
  }

  // Regression: #12082
  @Test
  void negatedLongLiteralFoldsTheMagnitudeOfLongMinValueInItsOwnRadix() {
    assertThat(SQLASTBuilder.parseNegatedLongLiteral("9223372036854775808")).isEqualTo(Long.MIN_VALUE);
    assertThat(SQLASTBuilder.parseNegatedLongLiteral("9223372036854775808L")).isEqualTo(Long.MIN_VALUE);
    assertThat(SQLASTBuilder.parseNegatedLongLiteral("01000000000000000000000")).isEqualTo(Long.MIN_VALUE);
    assertThat(SQLASTBuilder.parseNegatedLongLiteral("01000000000000000000000l")).isEqualTo(Long.MIN_VALUE);
    assertThat(SQLASTBuilder.parseNegatedLongLiteral("010")).isEqualTo(-8L);
    assertThat(SQLASTBuilder.parseNegatedLongLiteral("0")).isEqualTo(0L);

    // anything past the magnitude of Long.MIN_VALUE is an overflow, and a hexadecimal magnitude was never folded
    assertThatThrownBy(() -> SQLASTBuilder.parseNegatedLongLiteral("9223372036854775809")).isInstanceOf(NumberFormatException.class);
    assertThatThrownBy(() -> SQLASTBuilder.parseNegatedLongLiteral("01000000000000000000001")).isInstanceOf(NumberFormatException.class);
    assertThatThrownBy(() -> SQLASTBuilder.parseNegatedLongLiteral("0x8000000000000000")).isInstanceOf(NumberFormatException.class);
  }

  // Regression: #12082
  @Test
  void literalsDifferingOnlyByLeadingZeroDoNotShareACachedValue() {
    assertThat(single("SELECT 10 AS v").<Object>getProperty("v")).isEqualTo(10);
    assertThat(single("SELECT 010 AS v").<Object>getProperty("v")).isEqualTo(8);
    assertThat(single("SELECT 10 AS v").<Object>getProperty("v")).isEqualTo(10);

    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET n = 8");
      database.command("sql", "INSERT INTO T SET n = 10");
      database.command("sql", "INSERT INTO T SET n = -8");
      database.command("sql", "INSERT INTO T SET n = 0");
      database.command("sql", "INSERT INTO T SET big = -9223372036854775808");
    });
    assertThat(single("SELECT n FROM T WHERE n = 10").<Object>getProperty("n")).isEqualTo(10);
    assertThat(single("SELECT n FROM T WHERE n = 010").<Object>getProperty("n")).isEqualTo(8);

    // the extracted value of a negated literal: the sign moves into the value, with or without the L suffix, and so does the
    // Long.MIN_VALUE fold of a magnitude that overflows a long (the same value the parser gives it)
    assertThat(single("SELECT n FROM T WHERE n = -010").<Object>getProperty("n")).isEqualTo(-8);
    assertThat(single("SELECT n FROM T WHERE n = -010L").<Object>getProperty("n")).isEqualTo(-8);
    assertThat(single("SELECT n FROM T WHERE n = -0").<Object>getProperty("n")).isEqualTo(0);
    assertThat(single("SELECT big FROM T WHERE big = -01000000000000000000000").<Object>getProperty("big")).isEqualTo(Long.MIN_VALUE);
    assertThat(single("SELECT big FROM T WHERE big = -01000000000000000000000L").<Object>getProperty("big")).isEqualTo(Long.MIN_VALUE);
  }

  private static Statement parseStatement(final String sql) {
    final SQLParser parser = new SQLParser(new CommonTokenStream(new SQLLexer(CharStreams.fromString(sql))));
    return new SQLASTBuilder().visitParse(parser.parse());
  }

  private Result single(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      final List<Result> rows = rs.stream().toList();
      assertThat(rows).as(sql).hasSize(1);
      return rows.getFirst();
    }
  }

  private int count(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return (int) rs.stream().count();
    }
  }

  /*
   * Issue #12086: a function name with two dots ({@code apoc.text.indexOf}, {@code node.relationship.exists}) was parsed as a
   * property chain plus a method call, because the AST builder rewrote {@code <ns>.<fn>(args)} into a function call only when a
   * single identifier preceded the call. {@code SELECT apoc.text.indexOf('hello', 'l')} answered NULL (property {@code apoc}
   * missing, then the SQL method {@code indexOf} on null) and {@code apoc.map.merge(...)} failed with "Unknown method name".
   */
  private List<Result> run(final String sql) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }

  private Object singleMultipart(final String sql) {
    final List<Result> rows = run(sql);
    assertThat(rows).as(sql).hasSize(1);
    return rows.getFirst().getProperty("v");
  }

  // Regression: #12086
  @Test
  void apocPrefixedFunctionInAnyCase() {
    assertThat(singleMultipart("SELECT text.indexOf('hello', 'l') AS v")).isEqualTo(2L);
    assertThat(singleMultipart("SELECT apoc.text.indexOf('hello', 'l') AS v")).isEqualTo(2L);
    assertThat(singleMultipart("SELECT APOC.TEXT.INDEXOF('hello', 'l') AS v")).isEqualTo(2L);
    assertThat(singleMultipart("SELECT Apoc.Text.IndexOf('hello', 'l') AS v")).isEqualTo(2L);
    assertThat(singleMultipart("SELECT `apoc.text.indexOf`('hello', 'l') AS v")).isEqualTo(2L);
  }

  // Regression: #12086
  @Test
  void apocMapMergeAndTextJoin() {
    assertThat(singleMultipart("SELECT apoc.map.merge({'a': 1}, {'b': 2}) AS v")).isEqualTo(Map.of("a", 1, "b", 2));
    assertThat(singleMultipart("SELECT apoc.text.join(['a', 'b'], ',') AS v")).isEqualTo("a,b");
    // agg.* are list functions, so the apoc form takes a list
    assertThat(((Number) singleMultipart("SELECT apoc.agg.median([1, 2, 3]) AS v")).doubleValue()).isEqualTo(2.0);
  }

  // Regression: #12086
  @Test
  void methodsAfterTheFunctionAreChained() {
    assertThat(singleMultipart("SELECT apoc.text.indexOf('hello', 'l').asString() AS v")).isEqualTo("2");
    assertThat(singleMultipart("SELECT apoc.text.split('a,b,c', ',').size() AS v")).isEqualTo(3);
    assertThat(singleMultipart("SELECT apoc.text.split('a,b,c', ',')[1] AS v")).isEqualTo("b");
  }

  // Regression: #12086
  @Test
  void threePartFunctionNamesOnAVertex() {
    database.getSchema().createVertexType("P");
    database.getSchema().createEdgeType("K");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("P").set("name", "a").save();
      final MutableVertex b = database.newVertex("P").set("name", "b").save();
      a.newEdge("K", b).save();
    });

    assertThat(singleMultipart("SELECT node.relationship.exists(@this, 'K') AS v FROM P WHERE name = 'a'")).isEqualTo(true);
    assertThat(singleMultipart("SELECT NODE.RELATIONSHIP.EXISTS(@this, 'K') AS v FROM P WHERE name = 'a'")).isEqualTo(true);
    assertThat(singleMultipart("SELECT apoc.node.relationship.exists(@this, 'K') AS v FROM P WHERE name = 'a'")).isEqualTo(true);
    assertThat(singleMultipart("SELECT node.relationship.exists(@this, 'Missing') AS v FROM P WHERE name = 'a'")).isEqualTo(false);
    assertThat(singleMultipart("SELECT node.relationship.types(@this) AS v FROM P WHERE name = 'a'")).asInstanceOf(
        InstanceOfAssertFactories.COLLECTION).containsExactly("K");
  }

  // Regression: #12086
  @Test
  void unknownApocFunctionIsAnUnknownFunction() {
    assertThatThrownBy(() -> run("SELECT apoc.text.nosuch('x') AS v")).hasMessageContaining("Unknown function")
        .hasMessageContaining("apoc.text.nosuch");
    assertThatThrownBy(() -> run("SELECT APOC.NOSUCH.fn('x') AS v")).hasMessageContaining("Unknown function");
  }

  // Regression: #12086
  @Test
  void propertyChainsWithMethodsAreUnchanged() {
    database.getSchema().createDocumentType("T");
    database.transaction(() -> {
      final MutableDocument friend = database.newDocument("T").set("name", "bob").save();
      database.newDocument("T").set("name", "alice")//
          .set("address", Map.of("city", "Rome"))//
          .set("a", Map.of("b", Map.of("c", List.of(1, 2, 3))))//
          .set("node", Map.of("relationship", "abc"))//
          .set("friend", friend.getIdentity()).save();
    });

    assertThat(singleMultipart("SELECT address.city.toUpperCase() AS v FROM T WHERE name = 'alice'")).isEqualTo("ROME");
    assertThat(singleMultipart("SELECT a.b.c.size() AS v FROM T WHERE name = 'alice'")).isEqualTo(3);
    assertThat(singleMultipart("SELECT friend.name.toUpperCase() AS v FROM T WHERE name = 'alice'")).isEqualTo("BOB");
    // the first segment is a function namespace but node.relationship.toUpperCase is no function: a property chain
    assertThat(singleMultipart("SELECT node.relationship.toUpperCase() AS v FROM T WHERE name = 'alice'")).isEqualTo("ABC");
    assertThat(singleMultipart("SELECT `node`.relationship.toUpperCase() AS v FROM T WHERE name = 'alice'")).isEqualTo("ABC");

    assertThatThrownBy(() -> run("SELECT a.b.nosuchmethod() AS v FROM T")).hasMessageContaining("Unknown method name: nosuchmethod");
    assertThatThrownBy(() -> run("SELECT node.relationship.nosuch() AS v FROM T")).hasMessageContaining(
        "Unknown method name: nosuch");
  }

  // Regression: #12086
  @Test
  void backTickedPropertyNamedApocIsAProperty() {
    database.getSchema().createDocumentType("Q");
    database.transaction(() -> database.newDocument("Q").set("apoc", Map.of("text", "hello")).save());

    assertThat(singleMultipart("SELECT `apoc`.text.indexOf('l') AS v FROM Q")).isEqualTo(2);
  }

  // Regression: #12086
  /**
   * The price of reading every {@code apoc.<a>.<b>(...)} as a function: a target alias called {@code apoc} is a function
   * prefix too, as an alias named after one of the SQL function namespaces already was. Back-ticks address the record.
   */
  @Test
  void targetAliasNamedApocIsAddressedWithBackTicks() {
    database.getSchema().createDocumentType("R");
    database.transaction(() -> database.newDocument("R").set("name", "x").save());

    assertThat(singleMultipart("SELECT name AS v FROM R `apoc` WHERE `apoc`.name.toUpperCase() = 'X'")).isEqualTo("x");
    assertThat(singleMultipart("SELECT name AS v FROM R r WHERE r.name.toUpperCase() = 'X'")).isEqualTo("x");
    assertThatThrownBy(() -> run("SELECT name AS v FROM R apoc WHERE apoc.name.toUpperCase() = 'X'")).hasMessageContaining(
        "Unknown function").hasMessageContaining("apoc.name.toUpperCase");
  }

  /** An aggregate an application registers under a three-part name. */
  public static class Total extends SQLFunctionAbstract {
    private long total;

    public Total() {
      super("acme12086.stats.total");
    }

    @Override
    public boolean aggregateResults() {
      return true;
    }

    @Override
    public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
        final CommandContext context) {
      total += ((Number) params[0]).longValue();
      return null;
    }

    @Override
    public Object getResult() {
      return total;
    }

    @Override
    public String getSyntax() {
      return "acme12086.stats.total(<n>)";
    }
  }

  // Regression: #12086
  @Test
  void aThreePartAggregateIsAggregatedNotPerRow() {
    database.getSchema().createDocumentType("N");
    database.transaction(() -> {
      for (int i = 1; i <= 3; i++)
        database.newDocument("N").set("n", i).save();
    });

    final DefaultSQLFunctionFactory factory = DefaultSQLFunctionFactory.getInstance();
    factory.register("acme12086.stats.total", Total.class);
    try {
      final DatabaseInternal db = (DatabaseInternal) database;
      final SelectStatement statement = (SelectStatement) db.getStatementCache().get("SELECT acme12086.stats.total(n) AS v FROM N");
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(db);
      assertThat(statement.projection.items.getFirst().isAggregate(context)).isTrue();

      assertThat(singleMultipart("SELECT acme12086.stats.total(n) AS v FROM N")).isEqualTo(6L);
    } finally {
      factory.unregister("acme12086.stats.total");
    }
  }

  /*
   * Issue #12844: the AST builder cut the flat list of VALUES expressions into rows of "number of fields" values, so the
   * parentheses played no part: {@code INSERT INTO V (a) VALUES (1, 2)} inserted two records.
   */
  private void createInsertValuesTypes() {
    database.command("sql", "CREATE VERTEX TYPE V");
  }

  // Regression: #12844
  @Test
  void aRowWithMoreValuesThanFieldsIsRefusedAndInsertsNothing() {
    createInsertValuesTypes();
    for (final String sql : new String[] { "INSERT INTO V (a) VALUES (1, 2)", "INSERT INTO V (a, b) VALUES (1, 2, 3, 4)",
        "INSERT INTO V (a, b) VALUES (10, 20), (30, 40, 50, 60)", "INSERT INTO V (a, b) VALUES (3, 'x', 'y')",
        "CREATE VERTEX V (a) VALUES (7, 8)", "CREATE VERTEX V (a, b) VALUES (7, 8, 9, 10)" })
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", sql).close())).as(sql)
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("VALUES");

    assertThat(countInsertValues()).isZero();
  }

  // Regression: #12844
  /** INSERT and CREATE VERTEX refuse the same mistake with the same message: the row, what it holds, what was expected. */
  @Test
  void theRefusalNamesTheRowAndIsNotWrappedByCreateVertex() {
    createInsertValuesTypes();
    for (final String sql : new String[] { "INSERT INTO V (a, b) VALUES (1, 2), (3, 4, 5)",
        "CREATE VERTEX V (a, b) VALUES (1, 2), (3, 4, 5)" })
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", sql).close())).as(sql)
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("The row 2 of VALUES holds 3 values for 2 fields")
          .hasMessageNotContaining("Failed to build");

    assertThat(countInsertValues()).isZero();
  }

  // Regression: #12844
  @Test
  void aRowWithFewerValuesThanFieldsIsRefused() {
    createInsertValuesTypes();
    for (final String sql : new String[] { "INSERT INTO V (a, b) VALUES (1)", "INSERT INTO V (a, b) VALUES (1, 2), (3)",
        "CREATE VERTEX V (a, b) VALUES (7)" })
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", sql).close())).as(sql)
          .isInstanceOf(CommandSQLParsingException.class);

    assertThat(countInsertValues()).isZero();
  }

  // Regression: #12844
  /** The first identifier of a column list is a column, not the type: the statement names no type at all. */
  @Test
  void aCreateVertexWithoutATypeDoesNotTakeAColumnForTheType() {
    createInsertValuesTypes();
    database.command("sql", "CREATE VERTEX TYPE A");

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "CREATE VERTEX (A, b) VALUES (1, 2)").close()))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("Missing target");

    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM A")) {
      assertThat(rs.next().<Long>getProperty("c")).isZero();
    }
  }

  // Regression: #12844
  @Test
  void wellFormedRowsStillInsertOneRecordEach() {
    createInsertValuesTypes();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO V (a, b) VALUES (1, 'x'), (2, 'y'), (3, (1 + 2))").close();
      database.command("sql", "CREATE VERTEX V (a, b) VALUES (4, 'z'), (5, 'w')").close();
      database.command("sql", "INSERT INTO V (a) VALUES (6)").close();
    });

    assertThat(countInsertValues()).isEqualTo(6);
    try (final ResultSet rs = database.query("sql", "SELECT b FROM V WHERE a = 3")) {
      assertThat((Object) rs.next().getProperty("b")).isEqualTo(3);
    }
  }

  private long countInsertValues() {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM V")) {
      return rs.next().<Long>getProperty("c");
    }
  }

  /*
   * Issue #12140: a named parameter called like a keyword was a syntax error, {@code WHERE k < :before} failed beside a working
   * {@code WHERE k > :after}, and so did 64 other keywords ({@code :select}, {@code :match}, {@code :update}, {@code :let},
   * {@code :not} ...). The position right after the colon can only hold the parameter's name, so every word is one.
   * <p>
   * The census walks the lexer's vocabulary, not a list: a keyword added to the lexer is covered by this test without touching it.
   */
  private void createNamedParameterData() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.transaction(() -> {
      database.newDocument("T").set("k", "a").save();
      database.newDocument("T").set("k", "c").save();
    });
  }

  // Regression: #12140
  @Test
  void everyKeywordOfTheLexerNamesAParameter() {
    createNamedParameterData();
    final List<String> refused = new ArrayList<>();
    int keywords = 0;
    for (int tokenType = 1; tokenType <= SQLLexer.VOCABULARY.getMaxTokenType(); tokenType++) {
      final String symbolic = SQLLexer.VOCABULARY.getSymbolicName(tokenType);
      if (symbolic == null)
        continue;
      final String literal = SQLLexer.VOCABULARY.getLiteralName(tokenType);
      final String word = (literal != null ? literal.replace("'", "") : symbolic.replace("_KW", "")).toLowerCase(Locale.ROOT);
      if (!word.matches("[a-z_]+"))
        continue;
      ++keywords;

      try (final ResultSet rs = database.query("sql", "SELECT k FROM T WHERE k < :" + word, Map.of(word, "b"))) {
        final List<Object> values = new ArrayList<>();
        while (rs.hasNext())
          values.add(rs.next().getProperty("k"));
        if (!values.equals(List.of("a")))
          refused.add(symbolic + " answered " + values);
      } catch (final Exception e) {
        refused.add(symbolic + ": " + e.getMessage());
      }
    }

    assertThat(keywords).as("the census reads the keywords from the lexer").isGreaterThan(200);
    assertThat(refused).as("keywords refused as a parameter name").isEmpty();
  }

  // Regression: #12140
  @Test
  void aKeysetPageBackwardsTakesBeforeAsItsForwardTwinTakesAfter() {
    createNamedParameterData();
    try (final ResultSet rs = database.query("sql", "SELECT k FROM T WHERE k < :before ORDER BY k DESC LIMIT :limit",
        Map.of("before", "z", "limit", 1))) {
      assertThat(rs.next().<String>getProperty("k")).isEqualTo("c");
      assertThat(rs.hasNext()).isFalse();
    }
    try (final ResultSet rs = database.query("sql", "SELECT k FROM T WHERE k > :after ORDER BY k LIMIT :limit",
        Map.of("after", "", "limit", 1))) {
      assertThat(rs.next().<String>getProperty("k")).isEqualTo("a");
      assertThat(rs.hasNext()).isFalse();
    }
  }

  // Regression: #12140
  @Test
  void aKeywordNameIsBoundAsWrittenAndFromKeepsItsLowerCase() {
    createNamedParameterData();
    try (final ResultSet rs = database.query("sql", "SELECT :SELECT AS upper, :select AS lower, :FROM AS f",
        Map.of("SELECT", 1, "select", 2, "from", 3))) {
      final Result row = rs.next();
      assertThat(row.<Integer>getProperty("upper")).isEqualTo(1);
      assertThat(row.<Integer>getProperty("lower")).isEqualTo(2);
      assertThat(row.<Integer>getProperty("f")).isEqualTo(3);
    }
  }

  // Regression: #12140
  @Test
  void keywordParametersWorkInEveryParameterPosition() {
    createNamedParameterData();
    try (final ResultSet rs = database.query("sql", "SELECT k, :not AS n FROM T WHERE k IN :in AND k <> :null SKIP :skip LIMIT :match",
        Map.of("not", true, "in", List.of("a", "c"), "null", "x", "skip", 1, "match", 5))) {
      final Result row = rs.next();
      assertThat(row.<String>getProperty("k")).isEqualTo("c");
      assertThat(row.<Boolean>getProperty("n")).isTrue();
      assertThat(rs.hasNext()).isFalse();
    }
    // a map literal whose values are keyword literals still reads them as the literals
    try (final ResultSet rs = database.query("sql", "SELECT {a: null, b: true, c: :true} AS m", Map.of("true", 7))) {
      final Map<String, Object> map = rs.next().getProperty("m");
      assertThat(map).containsEntry("a", null).containsEntry("b", true).containsEntry("c", 7);
    }
    database.transaction(() -> database.command("sql", "UPDATE T SET k = :update WHERE k = :where", Map.of("update", "b", "where", "c")));
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS n FROM T WHERE k = :let", Map.of("let", "b"))) {
      assertThat(rs.next().<Long>getProperty("n")).isEqualTo(1L);
    }
  }

  /*
   * Issue #13439: a clause keyword left dangling after a target ({@code DELETE FROM person WHERE;}) was read as the bare alias of
   * that target, so the statement ran with no condition and no error, and the DELETE removed every record. Such a keyword is no
   * longer a bare alias: it needs {@code AS} or backticks.
   */
  private static final String DOC    = "Doc13439";

  private static final String VERTEX = "V13439";

  private static final String EDGE   = "E13439";

  private void createDanglingKeywordData() {
    database.command("sql", "CREATE DOCUMENT TYPE " + DOC);
    database.command("sql", "CREATE VERTEX TYPE " + VERTEX);
    database.command("sql", "CREATE EDGE TYPE " + EDGE);
    database.transaction(() -> {
      for (final int age : new int[] { 10, 20, 30 }) {
        database.command("sql", "INSERT INTO " + DOC + " SET age = " + age + ", tags = ['a', 'b'], active = " + (age == 20));
        database.command("sql", "CREATE VERTEX " + VERTEX + " SET age = " + age);
      }
      database.command("sql",
          "CREATE EDGE " + EDGE + " FROM (SELECT FROM " + VERTEX + " WHERE age = 10) TO (SELECT FROM " + VERTEX + " WHERE age > 10)");
    });
  }

  private static Statement parse(final String sql) {
    return new SQLAntlrParser(null).parse(sql);
  }

  private long countDangling(final String type) {
    // countDangling(@rid) scans: the ground truth, not the cached counter of countDangling(*)
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM " + type)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private void assertNothingChanged() {
    assertThat(countDangling(DOC)).isEqualTo(3);
    assertThat(countDangling(VERTEX)).isEqualTo(3);
    assertThat(countDangling(EDGE)).isEqualTo(2);
    try (final ResultSet rs = database.query("sql", "SELECT sum(age) AS s FROM " + DOC)) {
      assertThat(rs.next().<Number>getProperty("s").longValue()).isEqualTo(60);
    }
  }

  private void assertRefused(final String sql, final String keyword) {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", sql).close()))
        .as(sql)
        .isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("'" + keyword + "'")
        .hasMessageContaining("alias");
    assertNothingChanged();
  }

  private void assertRefusedAsReturnItem(final String sql, final String keyword) {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", sql).close()))
        .as(sql)
        .isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("'" + keyword + "'")
        .hasMessageContaining("backticks");
    assertNothingChanged();
  }

  private void assertRefusedAsAliasedReturnItem(final String sql, final String keyword, final String name) {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", sql).close()))
        .as(sql)
        .isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("'" + keyword + "'")
        .hasMessageContaining("'" + name + "'")
        .hasMessageContaining("backticks");
    assertNothingChanged();
  }

  // Regression: #13439
  @ParameterizedTest
  @ValueSource(strings = { "WHERE", "where", "Where", "LIMIT", "SKIP", "OFFSET", "FETCH", "fetch", "WHILE", "RETURNING", "AS", "ORDER", "order", "GROUP" })
  void danglingKeywordAfterTheTargetOfADeleteIsRefused(final String keyword) {
    createDanglingKeywordData();
    assertRefused("DELETE FROM " + DOC + " " + keyword, keyword);
    assertRefused("DELETE FROM " + DOC + " " + keyword + ";", keyword);
    assertRefused("DELETE FROM " + DOC + " " + keyword + " UNSAFE", keyword);
    assertRefused("DELETE FROM (SELECT FROM " + DOC + ") " + keyword, keyword);
    assertRefused("DELETE VERTEX FROM " + VERTEX + " " + keyword, keyword);
  }

  // Regression: #13439
  @Test
  void keywordAliasFollowedByAnotherClauseIsRefused() {
    createDanglingKeywordData();
    // the alias reading also survived whenever what followed the keyword was a clause of its own
    assertRefused("DELETE FROM " + DOC + " WHERE LIMIT 1", "WHERE");
    assertRefused("DELETE FROM " + DOC + " WHERE RETURNING age", "WHERE");
    assertRefused("DELETE FROM " + DOC + " WHERE BATCH 10", "WHERE");
    assertRefused("DELETE VERTEX FROM " + VERTEX + " WHERE LIMIT 1", "WHERE");
  }

  // Regression: #13439
  @ParameterizedTest
  @ValueSource(strings = { "WHERE", "LIMIT", "SKIP", "OFFSET", "FETCH", "WHILE", "RETURNING", "AS", "ORDER", "GROUP" })
  void danglingKeywordAfterTheTargetOfAReadIsRefused(final String keyword) {
    createDanglingKeywordData();
    assertRefused("SELECT FROM " + DOC + " " + keyword, keyword);
    assertRefused("SELECT FROM (SELECT FROM " + DOC + ") " + keyword, keyword);
    assertRefused("TRAVERSE out() FROM " + VERTEX + " " + keyword, keyword);
    assertRefused("SELECT FROM " + DOC + " UNWIND tags " + keyword, keyword);
    assertThatThrownBy(() -> parse("SELECT FROM cypherRID(:id) " + keyword)).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("alias");
  }

  // Regression: #13439
  @ParameterizedTest
  @ValueSource(strings = { "WHERE", "LIMIT", "SKIP", "OFFSET", "FETCH", "WHILE", "RETURNING", "AS", "ORDER", "GROUP" })
  void danglingKeywordAfterAReturnProjectionOfAnUpdateIsRefused(final String keyword) {
    createDanglingKeywordData();
    // UPDATE ... RETURN AFTER age WHERE read WHERE as the alias of the projection and updated every record
    assertRefused("UPDATE " + DOC + " SET age = 1 RETURN AFTER age " + keyword, keyword);
  }

  // Regression: #13439
  @ParameterizedTest
  @ValueSource(strings = { "WHERE", "where", "LIMIT", "SKIP", "OFFSET", "FETCH", "WHILE", "RETURNING", "AS", "ORDER", "GROUP" })
  void danglingKeywordAsTheWholeReturnProjectionOfAnUpdateIsRefused(final String keyword) {
    createDanglingKeywordData();
    // RETURN AFTER takes an optional projection, so with nothing in between the dangling keyword was not even an alias: it was
    // read as the property to return, and the UPDATE ran on every record
    for (final String mode : new String[] { "AFTER", "BEFORE", "COUNT" }) {
      final String sql = "UPDATE " + DOC + " SET age = 1 RETURN " + mode + " " + keyword;
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", sql).close()))
          .as(sql)
          .isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("'" + keyword + "'")
          .hasMessageContaining("backticks");
      assertNothingChanged();
    }
    assertThatThrownBy(() -> parse("UPDATE " + DOC + " SET age = 1 RETURN AFTER age, " + keyword))
        .isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("'" + keyword + "'");
  }

  // Regression: #13439
  @ParameterizedTest
  @ValueSource(strings = { "WHERE", "where", "LIMIT", "SKIP", "OFFSET", "FETCH", "WHILE", "RETURNING", "AS", "ORDER", "GROUP" })
  void danglingKeywordAsTheWholeReturningProjectionIsRefused(final String keyword) {
    createDanglingKeywordData();
    // PostgreSQL's trailing RETURNING takes a projection too, and nothing can follow it: the dangling keyword was read as the
    // property to return, and the DELETE removed every record (the UPDATE changed them all)
    assertRefusedAsReturnItem("DELETE FROM " + DOC + " RETURNING " + keyword, keyword);
    assertRefusedAsReturnItem("DELETE FROM " + DOC + " RETURNING age, " + keyword, keyword);
    assertRefusedAsReturnItem("DELETE FROM " + DOC + " UNSAFE RETURNING " + keyword, keyword);
    assertRefusedAsReturnItem("DELETE VERTEX FROM " + VERTEX + " RETURNING " + keyword, keyword);
    assertRefusedAsReturnItem("UPDATE " + DOC + " SET age = 1 RETURNING " + keyword, keyword);
    assertRefusedAsReturnItem("UPDATE " + DOC + " SET age = 1 WHERE age > 0 RETURNING " + keyword, keyword);
  }

  // Regression: #13439
  @ParameterizedTest
  @ValueSource(strings = { "AFTER", "BEFORE", "COUNT" })
  void whereWhoseConditionIsABarePropertyAfterAnUpdateReturnIsRefused(final String mode) {
    createDanglingKeywordData();
    // "RETURN AFTER WHERE active" offers two parses: the WHERE clause, or the optional projection "WHERE" aliased "active". The
    // second one won, so the clause was dropped and the UPDATE ran on every record
    assertRefusedAsAliasedReturnItem("UPDATE " + DOC + " SET age = 1 RETURN " + mode + " WHERE active", "WHERE", "active");
    assertRefusedAsAliasedReturnItem("UPDATE " + DOC + " SET age = 1 RETURN " + mode + " WHERE active LIMIT 1", "WHERE", "active");
    assertRefusedAsAliasedReturnItem("UPDATE " + DOC + " SET age = 1 RETURN " + mode + " age, WHERE active", "WHERE", "active");
    assertRefusedAsAliasedReturnItem("UPDATE " + DOC + " SET age = 1 RETURN " + mode + " where active", "where", "active");
    assertRefusedAsAliasedReturnItem("UPDATE " + DOC + " SET age = 1 RETURNING WHERE active", "WHERE", "active");
    assertRefusedAsAliasedReturnItem("DELETE FROM " + DOC + " RETURNING WHERE active", "WHERE", "active");
  }

  // Regression: #13439
  @Test
  void comparisonAfterAnUpdateReturnIsStillTheWhereClause() {
    createDanglingKeywordData();
    // a condition that is more than a bare property leaves tokens over for the alias reading, so it was always the clause
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "UPDATE " + DOC + " SET age = age RETURN AFTER WHERE active = true")) {
        assertThat(rs.stream().count()).isEqualTo(1);
      }
      try (final ResultSet rs = database.command("sql", "UPDATE " + DOC + " SET age = age RETURN AFTER WHERE age > 15 LIMIT 1")) {
        assertThat(rs.stream().count()).isEqualTo(1);
      }
      try (final ResultSet rs = database.command("sql", "UPDATE " + DOC + " SET age = age RETURN AFTER age WHERE age = 20")) {
        assertThat(rs.next().<Integer>getProperty("age")).isEqualTo(20);
        assertThat(rs.hasNext()).isFalse();
      }
    });
    assertNothingChanged();
  }

  // Regression: #13439
  @Test
  void keywordNamedPropertyIsStillReturnedByAnUpdateWhenQuotedOrPartOfAnExpression() {
    createDanglingKeywordData();
    database.transaction(() -> database.command("sql", "UPDATE " + DOC + " SET `where` = age"));
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "UPDATE " + DOC + " SET age = age RETURN AFTER `where` WHERE age = 20")) {
        assertThat(rs.next().<Integer>getProperty("where")).isEqualTo(20);
        assertThat(rs.hasNext()).isFalse();
      }
      try (final ResultSet rs = database.command("sql", "UPDATE " + DOC + " SET age = age RETURN AFTER where + 1 AS w WHERE age = 20")) {
        assertThat(rs.next().<Integer>getProperty("w")).isEqualTo(21);
        assertThat(rs.hasNext()).isFalse();
      }
      // with AS the property is unambiguous, whether the alias is a plain name or a keyword
      try (final ResultSet rs = database.command("sql", "UPDATE " + DOC + " SET age = age RETURN AFTER where AS w WHERE age = 20")) {
        assertThat(rs.next().<Integer>getProperty("w")).isEqualTo(20);
        assertThat(rs.hasNext()).isFalse();
      }
      try (final ResultSet rs = database.command("sql", "UPDATE " + DOC + " SET age = age WHERE age = 20 RETURNING `where` AS `limit`")) {
        assertThat(rs.next().<Integer>getProperty("limit")).isEqualTo(20);
        assertThat(rs.hasNext()).isFalse();
      }
    });
    assertNothingChanged();
  }

  // Regression: #13439
  @Test
  void fetchFirstIsStillTheLimitClause() {
    createDanglingKeywordData();
    // FETCH FIRST n ROWS ONLY is a spelling of LIMIT (issue #13772): only a FETCH with nothing valid after it is refused
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + DOC + " FETCH FIRST 2 ROWS ONLY")) {
      assertThat(rs.stream().count()).isEqualTo(2);
    }
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + DOC + " d WHERE d.age > 10 FETCH FIRST ROW ONLY")) {
      assertThat(rs.stream().count()).isEqualTo(1);
    }
    database.transaction(() -> database.command("sql", "DELETE FROM " + DOC + " FETCH FIRST 1 ROW ONLY"));
    assertThat(countDangling(DOC)).isEqualTo(2);
  }

  // Regression: #13439
  @Test
  void updateWithADanglingWhereStaysASyntaxError() {
    createDanglingKeywordData();
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE " + DOC + " SET age = 1 WHERE").close()))
        .isInstanceOf(CommandSQLParsingException.class);
    assertNothingChanged();
  }

  // Regression: #13439
  @ParameterizedTest
  @ValueSource(strings = { "where", "limit", "skip", "offset", "fetch", "while", "returning", "as", "order", "group" })
  void keywordIsStillAnAliasWithAsOrBackticks(final String keyword) {
    createDanglingKeywordData();
    for (final String alias : new String[] { "AS " + keyword, "`" + keyword + "`", "AS `" + keyword + "`" }) {
      final SelectStatement select = (SelectStatement) parse("SELECT FROM " + DOC + " " + alias + " WHERE age = 20");
      assertThat(select.getTarget().getItem().getAlias().getStringValue()).as(alias).isEqualTo(keyword);
      assertThat(select.getWhereClause()).as(alias).isNotNull();

      try (final ResultSet rs = database.query("sql", "SELECT FROM " + DOC + " " + alias + " WHERE " + "`" + keyword + "`.age = 20")) {
        assertThat(rs.stream().count()).as(alias).isEqualTo(1);
      }
      try (final ResultSet rs = database.query("sql", "SELECT FROM (SELECT FROM " + DOC + ") " + alias + " WHERE age = 20")) {
        assertThat(rs.stream().count()).as(alias).isEqualTo(1);
      }
      try (final ResultSet rs = database.query("sql", "SELECT age " + alias + " FROM " + DOC + " WHERE age = 20")) {
        assertThat(rs.next().<Integer>getProperty(keyword)).as(alias).isEqualTo(20);
      }
    }
  }

  // Regression: #13439
  @ParameterizedTest
  @ValueSource(strings = { "where", "limit", "skip", "offset", "fetch", "while", "returning", "as" })
  void keywordIsStillAPropertyName(final String keyword) {
    createDanglingKeywordData();
    database.transaction(() -> database.command("sql", "UPDATE " + DOC + " SET " + keyword + " = age"));
    try (final ResultSet rs = database.query("sql",
        "SELECT " + keyword + " FROM " + DOC + " WHERE " + keyword + " = 20 ORDER BY " + keyword)) {
      assertThat(rs.next().<Integer>getProperty(keyword)).isEqualTo(20);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  // Regression: #13439
  @Test
  void completeClausesAndOrdinaryAliasesAreUntouched() {
    createDanglingKeywordData();
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + DOC + " d WHERE d.age = 20")) {
      assertThat(rs.stream().count()).isEqualTo(1);
    }
    try (final ResultSet rs = database.query("sql", "SELECT age a FROM " + DOC + " ORDER BY age SKIP 1 LIMIT 1")) {
      assertThat(rs.next().<Integer>getProperty("a")).isEqualTo(20);
      assertThat(rs.hasNext()).isFalse();
    }
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM " + DOC + " GROUP BY age")) {
      assertThat(rs.stream().count()).isEqualTo(3);
    }
    try (final ResultSet rs = database.query("sql", "TRAVERSE out() FROM " + VERTEX + " WHILE $depth < 2")) {
      assertThat(rs.stream().count()).isEqualTo(3);
    }
    database.transaction(() -> database.command("sql", "DELETE FROM " + DOC + " WHERE age = 20"));
    assertThat(countDangling(DOC)).isEqualTo(2);
    database.transaction(() -> database.command("sql", "DELETE FROM " + DOC + " d WHERE d.age = 10 RETURNING age"));
    assertThat(countDangling(DOC)).isEqualTo(1);
    database.transaction(() -> database.command("sql", "DELETE FROM " + DOC + " LIMIT 1"));
    assertThat(countDangling(DOC)).isZero();
  }
}
