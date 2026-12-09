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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.index.Index;
import com.arcadedb.index.fulltext.TextTrigramAnalyzer;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.StringMatchExpression;
import com.arcadedb.query.opencypher.executor.operators.NodeTextIndexSearch;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Cypher TEXT indexes: CREATE TEXT INDEX builds a FULL_TEXT index with the case-sensitive trigram analyzer, listed as TEXT and
 * kept apart from a RANGE index on the same property, and CONTAINS / STARTS WITH / ENDS WITH answered through it as a label scan
 * answers them. The refusal of a search to a user who may not read the label is in CypherIndexSeekAclTest.
 *
 * The nested classes keep their own fixtures: the search one creates a TEXT index that the listing assertions of the DDL one
 * would see.
 */
class CypherTextIndexTest {
  /**
   * Issue #13472: {@code CREATE TEXT INDEX} built a RANGE index, or nothing at all when the property already had one, and
   * {@code SHOW INDEXES} reported it as {@code RANGE}. A TEXT index is now a FULL_TEXT index whose analyzer splits the value into
   * case-sensitive trigrams, the structure of Neo4j's text-2.0 provider, listed as {@code TEXT} and kept apart from a RANGE index
   * on the same property.
   */
  @Nested
  class TextIndexDdl extends TestHelper {

    // Regression: #13472
    @Test
    void createTextIndexIsListedAsATextIndex() {
      final QueryStatistics created = stats("CREATE TEXT INDEX tix IF NOT EXISTS FOR (n:TX) ON (n.body)");
      assertThat(created.getIndexesAdded()).isEqualTo(1);

      final Index index = database.getSchema().getIndexByName("tix");
      assertThat(index.getType()).isEqualTo(Schema.INDEX_TYPE.FULL_TEXT);
      assertThat(TextTrigramAnalyzer.isTextIndex(index)).isTrue();

      final Map<String, String> types = indexTypes();
      assertThat(types).containsEntry("tix", "TEXT");
      try (final ResultSet rs = database.query("opencypher", "SHOW INDEXES YIELD name, indexProvider WHERE name = 'tix'")) {
        assertThat(rs.next().<String>getProperty("indexProvider")).isEqualTo("text-2.0");
      }
    }

    // Regression: #13472
    @Test
    void aTextIndexSitsNextToARangeIndexOnTheSameProperty() {
      command("CREATE INDEX IF NOT EXISTS FOR (n:TX2) ON (n.body)");
      final QueryStatistics created = stats("CREATE TEXT INDEX tix2 IF NOT EXISTS FOR (n:TX2) ON (n.body)");
      assertThat(created.getIndexesAdded()).isEqualTo(1);

      final Map<String, String> types = indexTypes();
      assertThat(types).containsEntry("tix2", "TEXT");
      assertThat(types).containsEntry("TX2[body]", "RANGE");

      // the other order too: a RANGE index next to a TEXT index
      command("CREATE TEXT INDEX tix3 FOR (n:TX3) ON (n.body)");
      assertThat(stats("CREATE INDEX rix3 IF NOT EXISTS FOR (n:TX3) ON (n.body)").getIndexesAdded()).isEqualTo(1);
      assertThat(indexTypes()).containsEntry("tix3", "TEXT").containsEntry("rix3", "RANGE");
    }

    // Regression: #13472
    @Test
    void showIndexesFiltersTextApartFromRange() {
      command("CREATE INDEX rix FOR (n:TX) ON (n.body)");
      command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.body)");

      // what Cartography does: drop only the RANGE indexes it created, keep the TEXT ones
      final List<String> range = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "SHOW INDEXES YIELD name, type WHERE type = 'RANGE' RETURN name")) {
        while (rs.hasNext())
          range.add(rs.next().getProperty("name"));
      }
      assertThat(range).containsExactly("rix");

      final List<String> text = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "SHOW TEXT INDEXES YIELD name")) {
        while (rs.hasNext())
          text.add(rs.next().getProperty("name"));
      }
      assertThat(text).containsExactly("tix");
    }

    // Regression: #13472
    @Test
    void ifNotExistsOverAnEquivalentTextIndexCreatesNothing() {
      command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.body)");
      assertThat(stats("CREATE TEXT INDEX tix IF NOT EXISTS FOR (n:TX) ON (n.body)").getIndexesAdded()).isZero();
      assertThat(stats("CREATE TEXT INDEX other IF NOT EXISTS FOR (n:TX) ON (n.body)").getIndexesAdded()).isZero();
      assertThat(database.getSchema().existsIndex("other")).isFalse();
      assertThatThrownBy(() -> command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.body)")).isInstanceOf(RuntimeException.class);
    }

    // Regression: #13472
    @Test
    void aTextIndexIsOnOneProperty() {
      assertThatThrownBy(() -> command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.a, n.b)")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("one property");
      assertThat(database.getSchema().existsIndex("tix")).isFalse();
    }

    // Regression: #13472
    @Test
    void aTextIndexOnARelationshipType() {
      command("CREATE TEXT INDEX rtix FOR ()-[r:KNOWS]-() ON (r.note)");
      assertThat(TextTrigramAnalyzer.isTextIndex(database.getSchema().getIndexByName("rtix"))).isTrue();
      try (final ResultSet rs = database.query("opencypher", "SHOW INDEXES YIELD name, type, entityType WHERE name = 'rtix'")) {
        final Result row = rs.next();
        assertThat(row.<String>getProperty("type")).isEqualTo("TEXT");
        assertThat(row.<String>getProperty("entityType")).isEqualTo("RELATIONSHIP");
      }
    }

    // Regression: #13472
    @Test
    void theCreateStatementShowIndexesListsBuildsTheSameTextIndex() {
      command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.body)");
      final String statement;
      try (final ResultSet rs = database.query("opencypher", "SHOW INDEXES YIELD name, createStatement WHERE name = 'tix'")) {
        statement = rs.next().getProperty("createStatement");
      }
      assertThat(statement).isEqualTo("CREATE TEXT INDEX `tix` FOR (n:`TX`) ON (n.`body`)");

      command("DROP INDEX tix");
      command(statement);
      assertThat(indexTypes()).containsEntry("tix", "TEXT");
    }

    // Regression: #13472
    @Test
    void theTextIndexSurvivesAReopen() {
      command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.body)");
      reopenDatabase();
      assertThat(indexTypes()).containsEntry("tix", "TEXT");
    }

    // Regression: #13472
    @Test
    void queriesOnTheIndexedPropertyAnswerAsWithoutTheIndex() {
      command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.body)");
      command("CREATE (:TX {body: 'Hello World'}), (:TX {body: 'hello there'}), (:TX {body: 42})");

      assertThat(count("MATCH (n:TX) WHERE n.body CONTAINS 'llo' RETURN count(n) AS c")).isEqualTo(2L);
      assertThat(count("MATCH (n:TX) WHERE n.body STARTS WITH 'Hel' RETURN count(n) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (n:TX) WHERE n.body ENDS WITH 'World' RETURN count(n) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (n:TX) WHERE n.body = 'hello there' RETURN count(n) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (n:TX) WHERE n.body = 42 RETURN count(n) AS c")).isEqualTo(1L);
    }

    // Regression: #13472
    @Test
    void theFulltextProceduresRefuseATextIndex() {
      command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.body)");
      command("CREATE (:TX {body: 'Hello World'})");
      assertThatThrownBy(() -> command("CALL db.index.fulltext.queryNodes('tix', 'Hel') YIELD node RETURN node"))
          .hasMessageContaining("TEXT index");
    }

    // Regression: #13472
    /**
     * A FULL_TEXT index on several properties that names the trigram analyzer is no TEXT index, which is on one property: it is
     * listed as FULLTEXT, with a statement that builds it again, and the full-text procedures read it.
     */
    @Test
    void aCompositeFullTextIndexWithTheTrigramAnalyzerIsNoTextIndex() {
      command("CREATE FULLTEXT INDEX ft FOR (n:TX) ON EACH [n.a, n.b] OPTIONS {indexConfig: {`fulltext.analyzer`: '"
          + TextTrigramAnalyzer.class.getName() + "'}}");
      assertThat(TextTrigramAnalyzer.isTextIndex(database.getSchema().getIndexByName("ft"))).isFalse();
      assertThat(indexTypes()).containsEntry("ft", "FULLTEXT");

      final String statement;
      try (final ResultSet rs = database.query("opencypher", "SHOW INDEXES YIELD name, createStatement WHERE name = 'ft'")) {
        statement = rs.next().getProperty("createStatement");
      }
      assertThat(statement).startsWith("CREATE FULLTEXT INDEX");
      command("DROP INDEX ft");
      command(statement);
      assertThat(indexTypes()).containsEntry("ft", "FULLTEXT");

      command("CREATE (:TX {a: 'Hello', b: 'World'})");
      command("CALL db.index.fulltext.queryNodes('ft', 'ell') YIELD node RETURN node");
    }

    // Regression: #13472
    @Test
    void theAnalyzerSplitsTheValueIntoCaseSensitiveTrigrams() throws IOException {
      assertThat(tokens("Hello")).containsExactly("Hel", "ell", "llo");
      assertThat(tokens("a b")).containsExactly("a b");
      assertThat(tokens("ab")).isEmpty();
    }

    private static List<String> tokens(final String text) throws IOException {
      final List<String> tokens = new ArrayList<>();
      try (final TextTrigramAnalyzer analyzer = new TextTrigramAnalyzer();
          final TokenStream stream = analyzer.tokenStream("f", text)) {
        final CharTermAttribute term = stream.addAttribute(CharTermAttribute.class);
        stream.reset();
        while (stream.incrementToken())
          tokens.add(term.toString());
        stream.end();
      }
      return tokens;
    }

    private Map<String, String> indexTypes() {
      final Map<String, String> types = new LinkedHashMap<>();
      try (final ResultSet rs = database.query("opencypher", "SHOW INDEXES YIELD name, type")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          types.put(row.getProperty("name"), row.getProperty("type"));
        }
      }
      return types;
    }

    private long count(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        return rs.next().<Long>getProperty("c");
      }
    }

    private void command(final String cypher) {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext())
          rs.next();
      }
    }

    private QueryStatistics stats(final String cypher) {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext())
          rs.next();
        return rs.getStatistics().orElseThrow();
      }
    }
  }

  /**
   * Issue #13472, follow-up: a Cypher TEXT index answers {@code CONTAINS}, {@code ENDS WITH} and {@code STARTS WITH} on its
   * property. The search string is split into the trigrams the index holds, the records holding all of them are the candidates,
   * and the predicate is evaluated on each of them, so the answer is the one a label scan gives. Every case compares the label
   * with the TEXT index ({@code Doc}) against an identical label with no index ({@code Plain}).
   */
  @Nested
  class TextIndexSearch extends TestHelper {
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

    // Regression: #13472
    @Test
    void containsIsAnsweredByTheTextIndex() {
      assertThat(plan("MATCH (n:Doc) WHERE n.body CONTAINS 'llo' RETURN n.id")).contains("NodeTextIndexSearch");
      assertSameAsScan("n.body CONTAINS 'llo'");
      assertSameAsScan("n.body CONTAINS 'Hello'");
      assertSameAsScan("n.body CONTAINS 'o W'");
    }

    // Regression: #13472
    @Test
    void endsWithIsAnsweredByTheTextIndex() {
      assertThat(plan("MATCH (n:Doc) WHERE n.body ENDS WITH 'llo' RETURN n.id")).contains("NodeTextIndexSearch");
      assertSameAsScan("n.body ENDS WITH 'llo'");
      assertSameAsScan("n.body ENDS WITH 'World'");
    }

    // Regression: #13472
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

    // Regression: #13472
    @Test
    void aCandidateHoldingEveryTrigramButNotTheStringIsDropped() {
      // 'abcXbcd' holds 'abc' and 'bcd', the two trigrams of 'abcd', and does not contain it
      assertThat(ids("Doc", "n.body CONTAINS 'abcd'")).containsExactly(4);
      assertSameAsScan("n.body CONTAINS 'abcd'");
      // a repeated trigram: 'aaaa' holds 'aaa' twice
      assertSameAsScan("n.body CONTAINS 'aaaa'");
      assertSameAsScan("n.body CONTAINS 'aaaaa'");
    }

    // Regression: #13472
    @Test
    void theSearchIsCaseSensitiveAsCypherIs() {
      assertThat(ids("Doc", "n.body CONTAINS 'hello'")).containsExactlyInAnyOrder(1, 2);
      assertSameAsScan("n.body CONTAINS 'HELLO'");
    }

    // Regression: #13472
    @Test
    void aPatternShorterThanATrigramIsAnsweredLikeTheScan() {
      assertSameAsScan("n.body CONTAINS 'lo'");
      assertSameAsScan("n.body CONTAINS 'b'");
      assertSameAsScan("n.body CONTAINS ''");
      assertSameAsScan("n.body ENDS WITH 'd'");
    }

    // Regression: #13472
    @Test
    void nonAsciiPatterns() {
      assertSameAsScan("n.body CONTAINS '😀 W'");
      assertSameAsScan("n.body CONTAINS 'o 😀'");
      assertSameAsScan("n.body CONTAINS 'café'");
      assertSameAsScan("n.body ENDS WITH 'é au lait'");
    }

    // Regression: #13472
    @Test
    void aParameterPattern() {
      assertThat(plan("MATCH (n:Doc) WHERE n.body CONTAINS $s RETURN n.id")).contains("NodeTextIndexSearch");
      for (final Object pattern : new Object[] { "llo", "Hello", "lo", "", "abcd", 42, null }) {
        final Map<String, Object> parameters = Collections.singletonMap("s", pattern);
        assertThat(ids("Doc", "n.body CONTAINS $s", parameters)).as("pattern %s", pattern)
            .containsExactlyInAnyOrderElementsOf(ids("Plain", "n.body CONTAINS $s", parameters));
      }
    }

    // Regression: #13472
    @Test
    void anEqualityOnAnIndexedPropertyIsPreferred() {
      command("CREATE INDEX doc_id FOR (n:Doc) ON (n.id)");
      assertThat(plan("MATCH (n:Doc) WHERE n.id = 0 AND n.body CONTAINS 'llo' RETURN n.id")).contains("NodeIndexSeek")
          .doesNotContain("NodeTextIndexSearch");
      assertThat(ids("Doc", "n.id = 0 AND n.body CONTAINS 'llo'")).containsExactly(0);
    }

    // Regression: #13472
    @Test
    void otherPredicatesOfTheWhereStillApply() {
      assertSameAsScan("n.body CONTAINS 'llo' AND n.id > 1");
      assertSameAsScan("n.body CONTAINS 'llo' AND NOT n.body STARTS WITH 'say'");
    }

    // Regression: #13472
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

    // Regression: #13472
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

    // Regression: #13472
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

    // Regression: #13472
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

    // Regression: #13472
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

    // Regression: #13472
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

    // Regression: #13472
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

    // Regression: #13472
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

    // Regression: #13472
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

    // Regression: #13472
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
}
