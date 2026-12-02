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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.index.Index;
import com.arcadedb.index.fulltext.TextTrigramAnalyzer;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;

import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13472: {@code CREATE TEXT INDEX} built a RANGE index, or nothing at all when the property already had one, and
 * {@code SHOW INDEXES} reported it as {@code RANGE}. A TEXT index is now a FULL_TEXT index whose analyzer splits the value into
 * case-sensitive trigrams, the structure of Neo4j's text-2.0 provider, listed as {@code TEXT} and kept apart from a RANGE index
 * on the same property.
 */
class Issue13472CypherTextIndexTest extends TestHelper {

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

  @Test
  void ifNotExistsOverAnEquivalentTextIndexCreatesNothing() {
    command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.body)");
    assertThat(stats("CREATE TEXT INDEX tix IF NOT EXISTS FOR (n:TX) ON (n.body)").getIndexesAdded()).isZero();
    assertThat(stats("CREATE TEXT INDEX other IF NOT EXISTS FOR (n:TX) ON (n.body)").getIndexesAdded()).isZero();
    assertThat(database.getSchema().existsIndex("other")).isFalse();
    assertThatThrownBy(() -> command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.body)")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void aTextIndexIsOnOneProperty() {
    assertThatThrownBy(() -> command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.a, n.b)")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("one property");
    assertThat(database.getSchema().existsIndex("tix")).isFalse();
  }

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

  @Test
  void theTextIndexSurvivesAReopen() {
    command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.body)");
    reopenDatabase();
    assertThat(indexTypes()).containsEntry("tix", "TEXT");
  }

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

  @Test
  void theFulltextProceduresRefuseATextIndex() {
    command("CREATE TEXT INDEX tix FOR (n:TX) ON (n.body)");
    command("CREATE (:TX {body: 'Hello World'})");
    assertThatThrownBy(() -> command("CALL db.index.fulltext.queryNodes('tix', 'Hel') YIELD node RETURN node"))
        .hasMessageContaining("TEXT index");
  }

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
