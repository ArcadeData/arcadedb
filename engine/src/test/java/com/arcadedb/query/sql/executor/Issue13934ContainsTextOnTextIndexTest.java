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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.index.fulltext.TextTrigramAnalyzer;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13934: a Cypher {@code TEXT} index is a FULL_TEXT index over case-sensitive trigrams, and the SQL planner handed it every
 * {@code CONTAINSTEXT} on its property with no recheck. The pattern then became an OR of its trigrams, so {@code 'abcd'} matched
 * {@code 'abcX'} and {@code 'Xbcd'}, and a pattern of one or two characters, which has no trigram, matched nothing. Adding the
 * index for Cypher changed the answers of SQL statements that did not name it. A TEXT index is no full-text index for SQL: the
 * condition is answered as it is without one, by the same type unindexed.
 * <p>
 * The functions that choose a full-text index by the fields ({@code SEARCH_FIELDS}, {@code SEARCH_FIELDS_MORE}) picked it the same
 * way, ahead of a word index on the same property when its name sorted first.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13934ContainsTextOnTextIndexTest extends TestHelper {
  private static final String[] VALUES = { "abcX", "Xbcd", "abcd", "ABCD", "zzabcdzz", "hello world", "bc", "a" };

  private static final String[] PATTERNS = { "a", "b", "d", "X", "bc", "ab", "zz", "abc", "bcd", "BCD", "abcd", "ABCD", "abcX", "Xbcd",
      "zzabcdzz", "hello", "o w", "world", "xyz", "abcde" };

  @Test
  void containsTextAnswersTheSameRowsWithAndWithoutATextIndex() {
    createTwins();
    database.command("opencypher", "CREATE TEXT INDEX doc_body FOR (n:Doc) ON (n.body)");
    assertThat(TextTrigramAnalyzer.isTextIndex(database.getSchema().getIndexByName("doc_body"))).isTrue();

    final List<String> differences = new ArrayList<>();
    for (final String pattern : PATTERNS) {
      final List<Integer> indexed = ids("SELECT id FROM Doc WHERE body CONTAINSTEXT ? ORDER BY id", pattern);
      final List<Integer> scanned = ids("SELECT id FROM Plain WHERE body CONTAINSTEXT ? ORDER BY id", pattern);
      if (!indexed.equals(scanned))
        differences.add("'" + pattern + "': Doc=" + indexed + " Plain=" + scanned);
    }
    assertThat(differences).as("patterns whose answer changes with a TEXT index").isEmpty();

    // the cases of the issue, spelled out: substring semantics, case-sensitive
    assertThat(ids("SELECT id FROM Doc WHERE body CONTAINSTEXT 'abcd' ORDER BY id")).containsExactly(2, 4);
    assertThat(ids("SELECT id FROM Doc WHERE body CONTAINSTEXT 'bc' ORDER BY id")).containsExactly(0, 1, 2, 4, 6);
    assertThat(ids("SELECT id FROM Doc WHERE body CONTAINSTEXT 'ABCD' ORDER BY id")).containsExactly(3);
  }

  @Test
  void containsTextIsNotFetchedFromATextIndex() {
    createTwins();
    database.command("opencypher", "CREATE TEXT INDEX doc_body FOR (n:Doc) ON (n.body)");

    final String plan = explain("SELECT id FROM Doc WHERE body CONTAINSTEXT 'abcd'");
    assertThat(plan).doesNotContain("FETCH FROM INDEX");
    // the scan checks the condition on every record
    assertThat(plan).contains("SCAN WITH FILTER").contains("body CONTAINSTEXT 'abcd'");
  }

  /** A key index on another condition answers that one, and the CONTAINSTEXT is left to the filter rather than to the TEXT index. */
  @Test
  void aKeyIndexOnAnotherConditionLeavesContainsTextToTheFilter() {
    createTwins();
    createKeyIndexOnId();
    database.command("opencypher", "CREATE TEXT INDEX doc_body FOR (n:Doc) ON (n.body)");

    final String plan = explain("SELECT id FROM Doc WHERE body CONTAINSTEXT 'abcd' AND id < 3");
    assertThat(plan).doesNotContain("FETCH FROM INDEX doc_body").contains("FETCH FROM INDEX Doc[id]");
    assertThat(ids("SELECT id FROM Doc WHERE body CONTAINSTEXT 'abcd' AND id < 3 ORDER BY id")).containsExactly(2);
    assertThat(ids("SELECT id FROM Doc WHERE body CONTAINSTEXT 'bc' AND id < 3 ORDER BY id")).containsExactly(0, 1, 2);
  }

  /**
   * A word FULL_TEXT index over the property and another one keeps answering CONTAINSTEXT with its token semantics next to a TEXT
   * index on the property alone, which used to win as the index whose key the condition fully matches.
   */
  @Test
  void aWordFullTextIndexNextToATextIndexStillAnswersContainsText() {
    createTwins();
    database.command("opencypher", "CREATE TEXT INDEX doc_body FOR (n:Doc) ON (n.body)");
    database.command("opencypher", "CREATE FULLTEXT INDEX doc_words FOR (n:Doc) ON EACH [n.body, n.title]");

    final String plan = explain("SELECT id FROM Doc WHERE body CONTAINSTEXT 'abcd'");
    assertThat(plan).contains("FETCH FROM INDEX doc_words").doesNotContain("doc_body");
    // tokens, lower-cased: the word 'abcd' is in rows 2 and 3, not inside 'zzabcdzz'
    assertThat(ids("SELECT id FROM Doc WHERE body CONTAINSTEXT 'abcd' ORDER BY id")).containsExactly(2, 3);
  }

  @Test
  void searchFieldsDoesNotChooseATextIndex() {
    createTwins();
    // a key index on another property is no full-text index either: the choice passes over it as over the TEXT index
    createKeyIndexOnId();
    database.command("opencypher", "CREATE TEXT INDEX doc_body FOR (n:Doc) ON (n.body)");

    // a TEXT index is no full-text index: the type has none for the field, as without the TEXT index
    assertThatThrownBy(() -> ids("SELECT id FROM Doc WHERE SEARCH_FIELDS(['body'], 'abcd') = true ORDER BY id"))
        .hasMessageContaining("No full-text index found");
    assertThatThrownBy(() -> ids("SELECT id FROM Plain WHERE SEARCH_FIELDS(['body'], 'abcd') = true ORDER BY id"))
        .hasMessageContaining("No full-text index found");

    // next to a word index over the property and another one, the word index answers, though the TEXT index has fewer properties
    database.command("opencypher", "CREATE FULLTEXT INDEX doc_words FOR (n:Doc) ON EACH [n.body, n.title]");
    assertThat(ids("SELECT id FROM Doc WHERE SEARCH_FIELDS(['body'], 'abcd') = true ORDER BY id")).containsExactly(2, 3);
  }

  @Test
  void searchFieldsMoreDoesNotChooseATextIndex() {
    createTwins();
    // a key index on another property is no full-text index either: the choice passes over it as over the TEXT index
    createKeyIndexOnId();
    database.command("opencypher", "CREATE TEXT INDEX doc_body FOR (n:Doc) ON (n.body)");
    final RID source;
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM Doc WHERE id = 2")) {
      source = rs.next().getProperty("rid");
    }

    assertThatThrownBy(() -> ids("SELECT id FROM Doc WHERE SEARCH_FIELDS_MORE(['body'], [" + source + "]) = true"))
        .hasMessageContaining("No full-text index found");

    // next to a word index, the word index answers: the source holds the one word 'abcd', which only row 3 shares
    database.command("opencypher", "CREATE FULLTEXT INDEX doc_words FOR (n:Doc) ON EACH [n.body, n.title]");
    final List<Integer> similar = ids("SELECT id FROM Doc WHERE SEARCH_FIELDS_MORE(['body'], [" + source
        + "], {'minTermFreq': 1, 'minDocFreq': 1}) = true ORDER BY id");
    assertThat(similar).containsExactly(3);
  }

  private void createTwins() {
    database.command("sql", "CREATE VERTEX TYPE Doc");
    database.command("sql", "CREATE VERTEX TYPE Plain");
    database.transaction(() -> {
      for (int i = 0; i < VALUES.length; i++) {
        database.newVertex("Doc").set("id", i).set("body", VALUES[i]).save();
        database.newVertex("Plain").set("id", i).set("body", VALUES[i]).save();
      }
    });
  }

  private void createKeyIndexOnId() {
    database.command("sql", "CREATE PROPERTY Doc.id INTEGER");
    database.command("sql", "CREATE INDEX ON Doc (id) UNIQUE");
  }

  private List<Integer> ids(final String sql, final Object... args) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, args)) {
      while (rs.hasNext())
        ids.add(rs.next().<Integer>getProperty("id"));
    }
    return ids;
  }

  private String explain(final String sql) {
    try (final ResultSet rs = database.query("sql", "EXPLAIN " + sql)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
