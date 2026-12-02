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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.index.fulltext.TextTrigramAnalyzer;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.StringMatchExpression;
import com.arcadedb.query.opencypher.executor.operators.NodeTextIndexSearch;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13472, follow-up: a Cypher TEXT index answers {@code CONTAINS}, {@code ENDS WITH} and {@code STARTS WITH} on its
 * property. The search string is split into the trigrams the index holds, the records holding all of them are the candidates,
 * and the predicate is evaluated on each of them, so the answer is the one a label scan gives. Every case compares the label
 * with the TEXT index ({@code Doc}) against an identical label with no index ({@code Plain}).
 */
class Issue13472TextIndexSearchTest extends TestHelper {
  private static final String[] VALUES = { "Hello World", "hello there", "say hello", "abcXbcd", "abcd", "aaaa", "xyz",
      "ab", "", "Hello 😀 World", "café au lait", "HELLO" };

  @Override
  protected void beginTest() {
    command("CREATE TEXT INDEX doc_body FOR (n:Doc) ON (n.body)");
    database.transaction(() -> {
      for (final String label : new String[] { "Doc", "Plain" }) {
        for (int i = 0; i < VALUES.length; i++)
          command("CREATE (:" + label + " {id: " + i + ", body: '" + VALUES[i] + "'})");
        // values that are not strings: CONTAINS answers null for them, so no row
        command("CREATE (:" + label + " {id: 100, body: 42})");
        command("CREATE (:" + label + " {id: 101})");
      }
    });
  }

  @Test
  void containsIsAnsweredByTheTextIndex() {
    assertThat(plan("MATCH (n:Doc) WHERE n.body CONTAINS 'llo' RETURN n.id")).contains("NodeTextIndexSearch");
    assertSameAsScan("n.body CONTAINS 'llo'");
    assertSameAsScan("n.body CONTAINS 'Hello'");
    assertSameAsScan("n.body CONTAINS 'o W'");
  }

  @Test
  void endsWithIsAnsweredByTheTextIndex() {
    assertThat(plan("MATCH (n:Doc) WHERE n.body ENDS WITH 'llo' RETURN n.id")).contains("NodeTextIndexSearch");
    assertSameAsScan("n.body ENDS WITH 'llo'");
    assertSameAsScan("n.body ENDS WITH 'World'");
  }

  @Test
  void startsWithIsAnsweredByTheTextIndexWhenNoRangeIndexHoldsTheProperty() {
    assertThat(plan("MATCH (n:Doc) WHERE n.body STARTS WITH 'Hel' RETURN n.id")).contains("NodeTextIndexSearch");
    assertSameAsScan("n.body STARTS WITH 'Hel'");
    assertSameAsScan("n.body STARTS WITH 'hello'");

    // a RANGE index answers a prefix in key order, and is preferred
    command("CREATE INDEX doc_body_range FOR (n:Doc) ON (n.body)");
    assertThat(plan("MATCH (n:Doc) WHERE n.body STARTS WITH 'Hel' RETURN n.id")).contains("NodeIndexRangeScan");
    assertSameAsScan("n.body STARTS WITH 'Hel'");
    // ...and the TEXT index still answers CONTAINS next to it
    assertThat(plan("MATCH (n:Doc) WHERE n.body CONTAINS 'llo' RETURN n.id")).contains("NodeTextIndexSearch");
    assertSameAsScan("n.body CONTAINS 'llo'");
  }

  @Test
  void aCandidateHoldingEveryTrigramButNotTheStringIsDropped() {
    // 'abcXbcd' holds 'abc' and 'bcd', the two trigrams of 'abcd', and does not contain it
    assertThat(ids("Doc", "n.body CONTAINS 'abcd'")).containsExactly(4);
    assertSameAsScan("n.body CONTAINS 'abcd'");
    // a repeated trigram: 'aaaa' holds 'aaa' twice
    assertSameAsScan("n.body CONTAINS 'aaaa'");
    assertSameAsScan("n.body CONTAINS 'aaaaa'");
  }

  @Test
  void theSearchIsCaseSensitiveAsCypherIs() {
    assertThat(ids("Doc", "n.body CONTAINS 'hello'")).containsExactlyInAnyOrder(1, 2);
    assertSameAsScan("n.body CONTAINS 'HELLO'");
  }

  @Test
  void aPatternShorterThanATrigramIsAnsweredLikeTheScan() {
    assertSameAsScan("n.body CONTAINS 'lo'");
    assertSameAsScan("n.body CONTAINS 'b'");
    assertSameAsScan("n.body CONTAINS ''");
    assertSameAsScan("n.body ENDS WITH 'd'");
  }

  @Test
  void nonAsciiPatterns() {
    assertSameAsScan("n.body CONTAINS '😀 W'");
    assertSameAsScan("n.body CONTAINS 'o 😀'");
    assertSameAsScan("n.body CONTAINS 'café'");
    assertSameAsScan("n.body ENDS WITH 'é au lait'");
  }

  @Test
  void aParameterPattern() {
    assertThat(plan("MATCH (n:Doc) WHERE n.body CONTAINS $s RETURN n.id")).contains("NodeTextIndexSearch");
    for (final Object pattern : new Object[] { "llo", "Hello", "lo", "", "abcd", 42, null }) {
      final Map<String, Object> parameters = Collections.singletonMap("s", pattern);
      assertThat(ids("Doc", "n.body CONTAINS $s", parameters)).as("pattern %s", pattern)
          .containsExactlyInAnyOrderElementsOf(ids("Plain", "n.body CONTAINS $s", parameters));
    }
  }

  @Test
  void anEqualityOnAnIndexedPropertyIsPreferred() {
    command("CREATE INDEX doc_id FOR (n:Doc) ON (n.id)");
    assertThat(plan("MATCH (n:Doc) WHERE n.id = 0 AND n.body CONTAINS 'llo' RETURN n.id")).contains("NodeIndexSeek")
        .doesNotContain("NodeTextIndexSearch");
    assertThat(ids("Doc", "n.id = 0 AND n.body CONTAINS 'llo'")).containsExactly(0);
  }

  @Test
  void otherPredicatesOfTheWhereStillApply() {
    assertSameAsScan("n.body CONTAINS 'llo' AND n.id > 1");
    assertSameAsScan("n.body CONTAINS 'llo' AND NOT n.body STARTS WITH 'say'");
  }

  @Test
  void anIndexOfASuperTypeAnswersOnlyTheRecordsOfTheLabel() {
    command("CREATE TEXT INDEX base_body FOR (n:Base) ON (n.body)");
    database.command("sql", "CREATE VERTEX TYPE Child EXTENDS Base");
    database.command("sql", "CREATE VERTEX TYPE Sibling EXTENDS Base");
    database.transaction(() -> {
      command("CREATE (:Base {id: 1, body: 'hello base'})");
      command("CREATE (:Child {id: 2, body: 'hello child'})");
      command("CREATE (:Sibling {id: 3, body: 'hello sibling'})");
      // enough records that the search costs less than the scan of the label
      for (int i = 0; i < 50; i++)
        command("CREATE (:Child {id: " + (1000 + i) + ", body: 'other " + i + "'})");
    });
    assertThat(plan("MATCH (n:Child) WHERE n.body CONTAINS 'hello' RETURN n.id")).contains("NodeTextIndexSearch");
    assertThat(ids("Child", "n.body CONTAINS 'hello'")).containsExactly(2);
    assertThat(ids("Base", "n.body CONTAINS 'hello'")).containsExactlyInAnyOrder(1, 2, 3);
  }

  @Test
  void writesOfTheTransactionAreFound() {
    database.transaction(() -> {
      command("CREATE (:Doc {id: 200, body: 'fresh hello'})");
      command("MATCH (n:Doc {id: 0}) SET n.body = 'changed'");
      command("MATCH (n:Doc {id: 1}) DELETE n");
      assertThat(ids("Doc", "n.body CONTAINS 'hello'")).containsExactlyInAnyOrder(2, 200);
    });
    assertThat(ids("Doc", "n.body CONTAINS 'hello'")).containsExactlyInAnyOrder(2, 200);
  }

  @Test
  void theAnchorOfAnExpansion() {
    database.transaction(() -> {
      command("MATCH (a:Doc {id: 0}), (b:Plain {id: 1}) CREATE (a)-[:R]->(b)");
      command("MATCH (a:Doc {id: 2}), (b:Plain {id: 3}) CREATE (a)-[:R]->(b)");
    });
    final List<Integer> found = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (n:Doc)-[:R]->(m:Plain) WHERE n.body CONTAINS 'llo' RETURN m.id AS id")) {
      while (rs.hasNext())
        found.add(rs.next().<Number>getProperty("id").intValue());
    }
    assertThat(found).containsExactlyInAnyOrder(1, 3);
  }

  /**
   * A literal with many trigrams costs a lookup each: on a label small enough, that is more than reading the label, which is then
   * scanned.
   */
  @Test
  void aSearchCostingMoreThanTheScanIsNotPlanned() {
    assertThat(plan("MATCH (n:Doc) WHERE n.body CONTAINS 'abcdefghijklmnopqrstuvwxyz' RETURN n.id")).doesNotContain(
        "NodeTextIndexSearch");
    assertSameAsScan("n.body CONTAINS 'abcdefghijklmnopqrstuvwxyz'");
  }

  /**
   * A pattern ending in half a surrogate pair is a prefix of the value as Cypher compares strings, by chars, but holds no trigram of
   * it: the index splits by code points. Such a pattern is answered by the scan.
   */
  @Test
  void aPatternWithAnUnpairedSurrogateIsAnsweredLikeTheScan() {
    database.transaction(() -> {
      command("CREATE (:Doc {id: 300, body: 'ab😀'})");
      command("CREATE (:Plain {id: 300, body: 'ab😀'})");
    });
    for (final String pattern : new String[] { "ab\uD83D", "\uDE00", "b\uD83D", "\uDE00x" }) {
      final Map<String, Object> parameters = Map.of("s", unescape(pattern));
      for (final String operator : new String[] { "CONTAINS", "STARTS WITH", "ENDS WITH" })
        assertThat(ids("Doc", "n.body " + operator + " $s", parameters)).as("%s %s", operator, pattern)
            .containsExactlyInAnyOrderElementsOf(ids("Plain", "n.body " + operator + " $s", parameters));
    }
    // the scan finds it: the index must not drop it
    assertThat(ids("Doc", "n.body STARTS WITH $s", Map.of("s", unescape("ab\\uD83D")))).contains(300);
  }

  /** The candidates the search holds are elements of the operation, bounded by its cap. */
  @Test
  void theCandidatesAreBoundedByTheElementCap() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 3L);
    try {
      // four values hold 'llo'
      assertThatThrownBy(() -> ids("Doc", "n.body CONTAINS 'llo'")).isInstanceOf(HeapLimitExceededException.class)
          .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey());
      // a search holding no more candidates than the cap runs
      assertThat(ids("Doc", "n.body CONTAINS 'xyz'")).containsExactly(6);
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP,
          GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getDefValue());
    }
  }

  /** The operator refuses an index the schema no longer offers rather than answering no row. */
  @Test
  void anIndexNoLongerOfferedIsRefused() {
    final NodeTextIndexSearch search = new NodeTextIndexSearch("n", "Doc", "body", StringMatchExpression.MatchType.CONTAINS,
        new LiteralExpression("llo", "'llo'"), "no_such_index", 1.0, 1L);
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    assertThatThrownBy(() -> search.execute(context, 10).hasNext()).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("no_such_index");
  }

  /** A candidate deleted after the search collected it is no longer an answer, and the search goes on. */
  @Test
  void aCandidateDeletedWhileTheSearchRunsIsSkipped() {
    database.transaction(() -> {
      for (int i = 0; i < 300; i++)
        command("CREATE (:Doc {id: " + (5000 + i) + ", body: 'needle " + i + "'})");
    });
    final List<Integer> read = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Doc) WHERE n.body CONTAINS 'needle' RETURN n.id AS id")) {
      read.add(rs.next().<Number>getProperty("id").intValue());
      database.transaction(() -> command("MATCH (n:Doc) WHERE n.body CONTAINS 'needle' AND n.id <> " + read.getFirst() + " DELETE n"));
      while (rs.hasNext())
        read.add(rs.next().<Number>getProperty("id").intValue());
    }
    assertThat(read).hasSizeLessThan(300).contains(read.getFirst());
  }

  @Test
  void theTrigramsOfAPattern() {
    assertThat(TextTrigramAnalyzer.distinctTrigrams("Hello")).containsExactly("Hel", "ell", "llo");
    assertThat(TextTrigramAnalyzer.distinctTrigrams("aaaa")).containsExactly("aaa");
    assertThat(TextTrigramAnalyzer.distinctTrigrams("ab")).isEmpty();
    assertThat(TextTrigramAnalyzer.distinctTrigrams("")).isEmpty();
    // by code points: an emoji is one character of a trigram
    assertThat(TextTrigramAnalyzer.distinctTrigrams("a😀bc")).containsExactly("a😀b", "😀bc");
  }

  private static String unescape(final String escaped) {
    final StringBuilder sb = new StringBuilder();
    for (int i = 0; i < escaped.length(); i++)
      if (escaped.startsWith("\\u", i)) {
        sb.append((char) Integer.parseInt(escaped.substring(i + 2, i + 6), 16));
        i += 5;
      } else
        sb.append(escaped.charAt(i));
    return sb.toString();
  }

  /** Random values and patterns over a small alphabet, so that trigrams collide often. */
  @Test
  void randomValuesAnswerAsTheScan() {
    final Random random = new Random(13472);
    final String alphabet = "abcAB ";
    database.transaction(() -> {
      for (int i = 0; i < 300; i++) {
        final String value = randomString(random, alphabet, random.nextInt(12));
        command("CREATE (:Doc {id: " + (1000 + i) + ", body: '" + value + "'})");
        command("CREATE (:Plain {id: " + (1000 + i) + ", body: '" + value + "'})");
      }
    });
    for (int i = 0; i < 60; i++) {
      final String pattern = randomString(random, alphabet, 1 + random.nextInt(6));
      for (final String operator : new String[] { "CONTAINS", "ENDS WITH", "STARTS WITH" })
        assertSameAsScan("n.body " + operator + " '" + pattern + "'");
    }
  }

  private static String randomString(final Random random, final String alphabet, final int length) {
    final StringBuilder sb = new StringBuilder(length);
    for (int i = 0; i < length; i++)
      sb.append(alphabet.charAt(random.nextInt(alphabet.length())));
    return sb.toString();
  }

  private void assertSameAsScan(final String where) {
    assertThat(ids("Doc", where)).as(where).containsExactlyInAnyOrderElementsOf(ids("Plain", where));
  }

  private List<Integer> ids(final String label, final String where) {
    return ids(label, where, Map.of());
  }

  private List<Integer> ids(final String label, final String where, final Map<String, Object> parameters) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:" + label + ") WHERE " + where + " RETURN n.id AS id",
        parameters)) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    return ids;
  }

  private String plan(final String query) {
    final StringBuilder plan = new StringBuilder();
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      while (rs.hasNext())
        plan.append(rs.next().toJSON());
    }
    return plan.toString();
  }

  private void command(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        rs.next();
    }
  }
}
