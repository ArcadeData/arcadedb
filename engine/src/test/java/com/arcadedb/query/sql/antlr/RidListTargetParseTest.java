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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.literal.LiteralParameterizer;
import com.arcadedb.query.literal.LiteralScan;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.grammar.SQLLexer;
import com.arcadedb.query.sql.parser.Rid;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.query.sql.parser.StatementCache;
import com.sun.management.HotSpotDiagnosticMXBean;
import com.sun.management.ThreadMXBean;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A list of RIDs written as the FROM target ({@code FROM [#1:0, #1:1, ...]}) is two literals per RID, so a list of more than 2,048
 * of them is a bulk text (see {@link LiteralParameterizer#MAX_LITERALS}), parsed afresh by every statement and never cached. Every
 * statement of that shape paid the whole parse twice over: the text was lexed once to count its literals, each one compared with
 * the ones before it, and lexed a second time by the parser, 2.1 KB allocated per RID (10 MiB for a list of 5,000). A bulk text is
 * now lexed once, its literals are counted and not recorded, and the parse tree and the statement of a RID are built without a node
 * for each of its two numbers.
 * <p>
 * The cost is measured in bytes the thread allocates, not in time: it does not depend on the load of the machine, which a clock
 * cannot say.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class RidListTargetParseTest extends TestHelper {
  /** Two literals each: more than {@link LiteralParameterizer#MAX_LITERALS} (4096) of them. */
  private static final int RIDS = 5000;

  /** The bound of the issue: a RID literal is a few tokens and a RID, not a parse tree and a statement of their own. */
  private static final long BYTES_PER_RID_BOUND = 1024L;

  // Regression: #13239
  @Test
  void aRidListTargetIsParsedWithinABoundOfBytesPerRid() {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assumeTrue(threads.isThreadAllocatedMemorySupported() && threads.isThreadAllocatedMemoryEnabled(),
        "this JVM does not count the bytes a thread allocates");
    // a heap of more than 32 GB has references of eight bytes, and every object of the parse larger by as many: not the sizes the
    // bound is made of
    assumeTrue(ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class).getVMOption("UseCompressedOops").getValue().equals("true"),
        "this JVM has no compressed references");

    final StatementCache cache = db().getStatementCache();
    final long thread = Thread.currentThread().threadId();
    final int rounds = 8;
    long bytes = 0;
    // two rounds to settle the JIT and the DFA of the lexer and the parser, then the average of distinct lists (a repeated text
    // is answered by the lookup that remembers the last bulk one)
    for (int round = 0; round < rounds + 2; round++) {
      final String sql = "SELECT n FROM [" + ridList(RIDS, round * 7) + "] WHERE n >= 0";
      final long before = threads.getThreadAllocatedBytes(thread);
      cache.getParameterized(sql);
      if (round >= 2)
        bytes += threads.getThreadAllocatedBytes(thread) - before;
    }
    final long perRid = bytes / rounds / RIDS;
    assertThat(perRid).as("bytes allocated to get the statement of a %d-RID list target, per RID", RIDS)
        .isLessThanOrEqualTo(BYTES_PER_RID_BOUND);
  }

  // Regression: #13239
  @Test
  void aBulkTextIsLexedOnceAndItsLiteralsAreCountedNotRecorded() {
    final SQLLiteralParameterizer parameterizer = parameterizer();

    final LiteralScan bulk = parameterizer.scan("SELECT n FROM [" + ridList(RIDS, 0) + "]");
    assertThat(bulk.isBulk()).isTrue();
    assertThat(bulk.size()).as("a bulk text records no literal").isZero();
    assertThat(bulk.getLexed()).as("the tokens the parse reads in place of lexing the text again").isInstanceOf(CommonTokenStream.class);

    // the parse of a bulk text reads the tokens the scan lexed: given the tokens of another text it parses that one, which a parse
    // that lexed the text itself could not
    final String other = "SELECT FROM Other";
    final Statement parsed = parameterizer.parse("SELECT FROM Something", LiteralScan.bulk("SELECT FROM Something", lexed(other)));
    assertThat(((SelectStatement) parsed).getTarget().item.identifier.getStringValue()).isEqualTo("Other");

    // without tokens the text is lexed, as any other
    final Statement fresh = parameterizer.parse("SELECT FROM Something", LiteralScan.bulk("SELECT FROM Something", null));
    assertThat(((SelectStatement) fresh).getTarget().item.identifier.getStringValue()).isEqualTo("Something");
  }

  // Regression: #13239
  @Test
  void theLimitOfTheLiteralsOfAShapeIsWhereATextBecomesBulk() {
    final SQLLiteralParameterizer parameterizer = parameterizer();

    // 2,048 RIDs are 4,096 literals: the limit, still a shape
    final LiteralScan atTheLimit = parameterizer.scan("SELECT n FROM [" + ridList(LiteralParameterizer.MAX_LITERALS / 2, 0) + "]");
    assertThat(atTheLimit.isBulk()).isFalse();
    assertThat(atTheLimit.size()).isEqualTo(LiteralParameterizer.MAX_LITERALS);
    assertThat(atTheLimit.getLexed()).as("a text over the limit in characters keeps its tokens for its parse").isNotNull();

    // one literal more is not
    final LiteralScan over = parameterizer.scan(
        "SELECT n FROM [" + ridList(LiteralParameterizer.MAX_LITERALS / 2, 0) + "] WHERE n = 1");
    assertThat(over.isBulk()).isTrue();

    // a text longer than the limit in characters, with few literals, is a shape as it was: its literals are all recorded
    final String padding = " ".repeat(LiteralParameterizer.MAX_LITERALS);
    final String text = "SELECT n FROM T WHERE a = 11 AND b = -22" + padding + "AND c = 'three' /* " + padding + " */ AND d = 4.5";
    final LiteralScan shape = parameterizer.scan(text);
    assertThat(shape.isBulk()).isFalse();
    assertThat(shape.size()).isEqualTo(4);
    assertThat(text.substring(shape.getStart(0), shape.getEnd(0))).isEqualTo("11");
    assertThat(text.substring(shape.getStart(1), shape.getEnd(1))).isEqualTo("22");
    assertThat(shape.getMinusStart(1)).isEqualTo(text.indexOf("-22"));
    assertThat(text.substring(shape.getStart(2), shape.getEnd(2))).isEqualTo("'three'");
    assertThat(text.substring(shape.getStart(3), shape.getEnd(3))).isEqualTo("4.5");
    assertThat(shape.getLexed()).isNotNull();

    // a text shorter than that cannot be bulk, and is parsed as it always was
    final LiteralScan small = parameterizer.scan("SELECT n FROM T WHERE a = 11");
    assertThat(small.isBulk()).isFalse();
    assertThat(small.size()).isEqualTo(1);
    assertThat(small.getLexed()).isNull();
  }

  // Regression: #13239
  @Test
  void aBulkListIsTheStatementAFreshLexOfItsTextGives() {
    final String[] shapes = {
        "SELECT n FROM [" + ridList(RIDS, 0) + "] WHERE n >= 0",
        // a negative bucket and position, the ones of a record that is not stored
        "SELECT n FROM [#-1:-1, " + ridList(RIDS, 3) + ", #-2:5, #7:-9] WHERE n >= 0",
        // the parts of a RID that do not fit an int
        "SELECT n FROM [" + ridList(RIDS, 0) + ", #4:3000000000, #-3000000000:-3000000000]",
        // the RID without its hash, and the expression form, among the plain ones
        "SELECT n FROM [" + ridList(RIDS, 0) + ", 5:6, {\"@rid\": '#4:5'}, {@rid: :r}]",
        // the list without its brackets
        "SELECT n FROM " + ridList(RIDS, 0) + " WHERE n >= 0",
        // a leading zero is a decimal digit of a record address (issue #12082)
        "SELECT n FROM [#12:010, " + ridList(RIDS, 0) + "]",
        // the list is the target of a DELETE and of an UPDATE as well
        "DELETE FROM [" + ridList(RIDS, 1) + "] WHERE n = 1",
        "UPDATE [" + ridList(RIDS, 2) + "] SET n = 2 WHERE n = 1" };

    final StatementCache cache = db().getStatementCache();
    final SQLAntlrParser parser = new SQLAntlrParser(database);
    for (final String sql : shapes) {
      final Statement viaCache = cache.getParameterized(sql).statement();
      final Statement fresh = parser.parse(sql);

      assertThat(viaCache.toString()).as(sql.substring(0, 60)).isEqualTo(fresh.toString());
      if (viaCache instanceof SelectStatement)
        assertThat(ridsOf(viaCache)).as(sql.substring(0, 60)).isEqualTo(ridsOf(fresh));
      assertThat(viaCache.originalStatementAsString).isEqualTo(sql);
    }

    final List<Rid> rids = ridsOf(cache.getParameterized(shapes[1]).statement());
    assertThat(rids.getFirst().bucket.getValue()).isEqualTo(-1);
    assertThat(rids.getFirst().position.getValue()).isEqualTo(-1);
    assertThat(rids.get(RIDS + 1).bucket.getValue()).isEqualTo(-2);
    assertThat(rids.get(RIDS + 2).position.getValue()).isEqualTo(-9);

    final List<Rid> big = ridsOf(cache.getParameterized(shapes[2]).statement());
    assertThat(big.get(RIDS).position.getValue()).as("a position that is a long").isEqualTo(3_000_000_000L);
    assertThat(big.get(RIDS + 1).bucket.getValue()).isEqualTo(-3_000_000_000L);

    final List<Rid> octal = ridsOf(cache.getParameterized(shapes[5]).statement());
    assertThat(octal.getFirst().position.getValue()).isEqualTo(10);
  }

  // Regression: #13239
  @Test
  void aBulkListThatDoesNotParseGivesTheErrorOfAFreshLex() {
    final SQLAntlrParser parser = new SQLAntlrParser(database);
    final StatementCache cache = db().getStatementCache();
    final String[] broken = {
        // a position that is missing, a RID cut short, a stray token, a list that is not closed
        "SELECT n FROM [" + ridList(RIDS, 0) + ", #12:] WHERE n >= 0",
        "SELECT n FROM [" + ridList(RIDS, 0) + ", #12] WHERE n >= 0",
        "SELECT n FROM [" + ridList(RIDS, 0) + ", ,] WHERE n >= 0",
        "SELECT n FROM [" + ridList(RIDS, 0) + " WHERE n >= 0",
        "SELECT n FROM [" + ridList(RIDS, 0) + "] WHERE ) n >= 0",
        // a character the lexer does not know: the scan has no tokens for it, and the parser reports it with its own message
        "SELECT n FROM [" + ridList(RIDS, 0) + "] WHERE n >= 0 ~~~ \u0001" };

    for (final String sql : broken) {
      final String expected = catchMessage(() -> parser.parse(sql));
      assertThat(expected).as(sql.substring(sql.length() - 30)).isNotNull();
      assertThat(catchMessage(() -> cache.getParameterized(sql))).as(sql.substring(sql.length() - 30)).isEqualTo(expected);
      assertThat(cache.contains(sql)).isFalse();
    }
  }

  // Regression: #13239
  @Test
  void theExpressionDepthLimitStillBoundsABulkText() {
    final String nested = "(".repeat(300) + "n >= 0" + ")".repeat(300);
    final String sql = "SELECT n FROM [" + ridList(RIDS, 0) + "] WHERE " + nested;

    assertThatThrownBy(() -> db().getStatementCache().getParameterized(sql)).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("Expression nesting exceeds the maximum allowed depth of 200");

    // the limit of the database is the one that applies, as it is to a text that is lexed by the parser
    database.getConfiguration().setValue(GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH, 400);
    try {
      db().getStatementCache().clear();
      assertThat(db().getStatementCache().getParameterized(sql).statement()).isInstanceOf(SelectStatement.class);
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH,
          GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH.getDefValue());
      db().getStatementCache().clear();
    }
  }

  // Regression: #13239
  @Test
  void aBulkRidListIsNeverCached() {
    final StatementCache cache = db().getStatementCache();
    final String sql = "SELECT n FROM [" + ridList(RIDS, 0) + "] WHERE n >= 0";

    final Statement first = cache.getParameterized(sql).statement();
    assertThat(cache.getParameterized(sql).statement()).as("the last bulk text is remembered").isSameAs(first);
    assertThat(cache.contains(sql)).isFalse();
    assertThat(cache.getParameterized(sql).parameters()).as("no literal is extracted from a bulk text").isNull();

    // the list of one RID less than the limit is a shape, cached with the others
    final String small = "SELECT n FROM [" + ridList(LiteralParameterizer.MAX_LITERALS / 2 - 1, 0) + "] WHERE n >= 0";
    cache.getParameterized(small);
    assertThat(cache.contains(small)).isTrue();
  }

  // Regression: #13239
  @Test
  void aRidListTargetReadsTheRecordsItNames() {
    final List<RID> all = createItems(3000);
    final List<RID> every3rd = new ArrayList<>();
    for (int i = 0; i < all.size(); i += 3)
      every3rd.add(all.get(i));

    // more than 2,048 RIDs: a bulk text. Every record of the list is read, and only those
    final String list = String.join(",", all.stream().map(RID::toString).toList());
    assertThat(numbers("SELECT n FROM [" + list + "] WHERE n % 3 = 0 ORDER BY n")).hasSize(1000).first().isEqualTo(0);
    assertThat(numbers("SELECT n FROM [" + list + "] ORDER BY n DESC LIMIT 3")).containsExactly(2999, 2998, 2997);
    assertThat(numbers("SELECT n FROM " + list + " WHERE n >= 2990 ORDER BY n")).hasSize(10);

    // a bound parameter after the list
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM [" + list + "] WHERE n >= :min",
        Map.of("min", 1500))) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1500L);
    }

    // the same answer as the list of a third of them
    final String third = String.join(",", every3rd.stream().map(RID::toString).toList());
    assertThat(numbers("SELECT n FROM [" + third + "] ORDER BY n")).hasSize(1000).first().isEqualTo(0);
  }

  // Regression: #13239
  @Test
  void aRidListTargetDeletesAndUpdatesTheRecordsItNames() {
    final List<RID> all = createItems(2500);
    final String list = String.join(",", all.subList(0, 2200).stream().map(RID::toString).toList());

    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "UPDATE [" + list + "] SET m = 1 WHERE n >= 2000")) {
        assertThat(rs.next().<Long>getProperty("count")).isEqualTo(200L);
      }
    });
    assertThat(numbers("SELECT n FROM Item WHERE m = 1")).hasSize(200);

    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "DELETE FROM [" + list + "] WHERE n < 100")) {
        assertThat(rs.next().<Long>getProperty("count")).isEqualTo(100L);
      }
    });
    assertThat(numbers("SELECT n FROM Item")).hasSize(2400);
    assertThat(numbers("SELECT n FROM Item WHERE n < 100")).isEmpty();
  }

  // Regression: #13239
  @Test
  void aFullTextSearchIsConfinedToARidList() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.txt STRING");
      database.command("sql", "CREATE INDEX ON Doc (txt) FULL_TEXT");
    });
    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < 2300; i++)
        rids.add(database.newDocument("Doc").set("txt", i % 2 == 0 ? "alpha word" + i : "beta word" + i).save().getIdentity());
    });

    final String list = String.join(",", rids.subList(0, 2200).stream().map(RID::toString).toList());
    final Set<RID> found = new HashSet<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT @rid AS r FROM [" + list + "] WHERE SEARCH_INDEX('Doc[txt]', 'alpha') = true")) {
      while (rs.hasNext()) {
        final Result result = rs.next();
        found.add(result.<RID>getProperty("r"));
      }
    }

    final Set<RID> expected = new HashSet<>();
    for (int i = 0; i < 2200; i += 2)
      expected.add(rids.get(i));
    assertThat(found).isEqualTo(expected);
  }

  private List<RID> createItems(final int count) {
    database.transaction(() -> database.command("sql", "CREATE DOCUMENT TYPE Item"));
    final List<RID> rids = new ArrayList<>(count);
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        rids.add(database.newDocument("Item").set("n", i).save().getIdentity());
    });
    return rids;
  }

  private List<Integer> numbers(final String sql) {
    final List<Integer> numbers = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        numbers.add(rs.next().<Number>getProperty("n").intValue());
    }
    return numbers;
  }

  private static List<Rid> ridsOf(final Statement statement) {
    return ((SelectStatement) statement).getTarget().item.rids;
  }

  private static String catchMessage(final Runnable parse) {
    try {
      parse.run();
      return null;
    } catch (final CommandSQLParsingException e) {
      return e.getMessage();
    }
  }

  private CommonTokenStream lexed(final String text) {
    final SQLLexer lexer = new SQLLexer(CharStreams.fromString(text));
    final CommonTokenStream tokens = new CommonTokenStream(lexer);
    tokens.fill();
    return tokens;
  }

  private SQLLiteralParameterizer parameterizer() {
    return new SQLLiteralParameterizer(new SQLAntlrParser(database), 16);
  }

  /** {@code count} distinct RIDs of the bucket 12, from the position {@code offset}: {@code #12:0,#12:1,...} */
  private static String ridList(final int count, final int offset) {
    final StringJoiner rids = new StringJoiner(",");
    for (int i = 0; i < count; i++)
      rids.add("#12:" + (offset + i));
    return rids.toString();
  }

  private DatabaseInternal db() {
    return (DatabaseInternal) database;
  }
}
