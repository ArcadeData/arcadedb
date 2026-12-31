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
package com.arcadedb.index.fulltext;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database.TRANSACTION_ISOLATION_LEVEL;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.index.IndexException;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.facet.FacetBucket;
import com.arcadedb.query.facet.FacetResult;
import com.arcadedb.query.sql.executor.ResultSet;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenFilter;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.core.WhitespaceTokenizer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntPredicate;
import java.util.logging.Level;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16049: another transaction commits while the answer of a CONTAINSTEXT search is read. The records that still match, as the
 * full-text index matches, stay in the answer, and a record that does not match is not answered. Issue #16074: the same for the
 * answer of SEARCH_INDEX() and SEARCH_FIELDS(), whose query has the whole Lucene syntax. Issue #16121: the same for the answer of
 * SEARCH_INDEX_MORE() and SEARCH_FIELDS_MORE(), whose terms are selected from the source records.
 */
class FullTextSearchOverlapTest extends TestHelper {
  private static final int    NOTES    = 1_000;
  // on the last page of the bucket, which the search did not read yet when the commits come
  private static final int    REPLACED = 998;
  private static final String PADDING  = "x".repeat(200);
  private static final String ENGLISH  = " METADATA {\"analyzer\": \"org.apache.lucene.analysis.en.EnglishAnalyzer\"}";
  private static final String BM25     = " METADATA {\"similarity\": \"BM25\"}";
  private static final String CLASSIC  = " METADATA {\"similarity\": \"CLASSIC\"}";

  /** A search, the values of the notes that match it, and the values of a note that does not. */
  private record Search(String name, String index, String where, Map<String, Object> match, Map<String, Object> other) {
    @Override
    public String toString() {
      return name;
    }
  }

  private static final List<Search> SEARCHES = List.of(
      new Search("same case", "(body) FULL_TEXT", "body CONTAINSTEXT 'java'", body("java"), body("cobol")),
      new Search("other case", "(body) FULL_TEXT", "body CONTAINSTEXT 'java'", body("Java"), body("cobol")),
      new Search("whole words", "(body) FULL_TEXT", "body CONTAINSTEXT 'java'", body("java"), body("javascript")),
      new Search("BM25", "(body) FULL_TEXT" + BM25, "body CONTAINSTEXT 'java'", body("Java"), body("cobol")),
      new Search("CLASSIC", "(body) FULL_TEXT" + CLASSIC, "body CONTAINSTEXT 'java'", body("Java"), body("cobol")),
      new Search("qualifier", "(body) FULL_TEXT", "body CONTAINSTEXT 'body:java'", body("java"), body("cobol")),
      new Search("stemming", "(body) FULL_TEXT" + ENGLISH, "body CONTAINSTEXT 'runs'", body("running"), body("cobol")),
      // the analyzer keeps the case, and the index folds it
      new Search("COLLATE CI", "(body COLLATE CI) FULL_TEXT METADATA {\"analyzer\": \"org.apache.lucene.analysis.core.WhitespaceAnalyzer\"}",
          "body CONTAINSTEXT 'java'", body("Java"), body("cobol")),
      new Search("one of several words", "(body) FULL_TEXT", "body CONTAINSTEXT 'python java'", body("java"), body("cobol")),
      // CONTAINSTEXT has no query syntax: these are the two words java and sql, and one of them is enough
      new Search("plus and minus", "(body) FULL_TEXT", "body CONTAINSTEXT '+java -sql'", body("java"), body("cobol")),
      new Search("two conditions", "(body) FULL_TEXT", "body CONTAINSTEXT 'java' AND body CONTAINSTEXT 'sql'", body("Java and SQL"),
          body("Java")),
      new Search("one of two properties", "(title, body) FULL_TEXT", "title CONTAINSTEXT 'java'",
          Map.of("title", "Java", "body", "cobol"), Map.of("title", "cobol", "body", "java")),
      new Search("both properties", "(title, body) FULL_TEXT" + BM25, "title CONTAINSTEXT 'java' AND body CONTAINSTEXT 'sql'",
          Map.of("title", "Java", "body", "SQL"), Map.of("title", "java", "body", "cobol")),
      new Search("items of a list", "(tags BY ITEM) FULL_TEXT", "tags CONTAINSTEXT 'java'", Map.of("tags", List.of("db", "Java")),
          Map.of("tags", List.of("db", "cobol"))));

  private static Map<String, Object> body(final String text) {
    return Map.of("body", text);
  }

  static Stream<Arguments> searchesAndLevels() {
    return SEARCHES.stream().flatMap(search -> Stream.of(TRANSACTION_ISOLATION_LEVEL.values()).map(level -> Arguments.of(search, level)));
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("searchesAndLevels")
  void aReplacedNoteGoesAndTheOthersStay(final Search search, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createNotes(search.index(), search.match());

    final List<Integer> answer = searchOverlappedBy(level, "SELECT n FROM Note WHERE " + search.where(),
        () -> replace(REPLACED, search.other()));

    assertThat(answer).containsExactlyElementsOf(notes(n -> n != REPLACED));
  }

  @ParameterizedTest
  @EnumSource(TRANSACTION_ISOLATION_LEVEL.class)
  void aNoteThatLostTheWordGoes(final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createNotes("(body) FULL_TEXT", body("Java"));

    final List<Integer> answer = searchOverlappedBy(level, "SELECT n FROM Note WHERE body CONTAINSTEXT 'java'", () -> {
      inAnotherThread(() -> database.command("sql", "UPDATE Note SET body = 'cobol' WHERE n = 800"));
      inAnotherThread(() -> database.command("sql", "UPDATE Note SET body = 'still JAVA' WHERE n = 850"));
      inAnotherThread(() -> database.command("sql", "DELETE FROM Note WHERE n = 950"));
    });

    assertThat(answer).containsExactlyElementsOf(notes(n -> n != 800 && n != 950));
  }

  @ParameterizedTest
  @EnumSource(TRANSACTION_ISOLATION_LEVEL.class)
  void theBucketsOfTheTypeAndItsSubtypeAreChecked(final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE Note BUCKETS 3");
    database.command("sql", "CREATE PROPERTY Note.body STRING");
    database.command("sql", "CREATE DOCUMENT TYPE Memo EXTENDS Note BUCKETS 2");
    database.command("sql", "CREATE INDEX ON Note (body) FULL_TEXT");
    database.transaction(() -> {
      for (int n = 0; n < 2 * NOTES; n++)
        database.newDocument(n % 2 == 0 ? "Note" : "Memo").set("n", n, "body", "Java", "padding", PADDING).save();
    });

    final List<Integer> answer = searchOverlappedBy(level, "SELECT n FROM Note WHERE body CONTAINSTEXT 'java'",
        () -> inAnotherThread(() -> database.command("sql", "UPDATE Note SET body = 'cobol' WHERE n >= 1990")));

    assertThat(answer).containsExactlyInAnyOrderElementsOf(IntStream.range(0, 1_990).boxed().toList());
  }

  /** The order by score is the one of the search, and LIMIT counts the rows that stay. */
  @ParameterizedTest
  @EnumSource(TRANSACTION_ISOLATION_LEVEL.class)
  void theOrderByScoreAndTheLimitAreKept(final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createNotes("(body) FULL_TEXT" + CLASSIC, body("Java"));
    database.transaction(() -> database.command("sql", "UPDATE Note SET body = 'Java SQL' WHERE n = 5"));

    final List<Integer> answer = new ArrayList<>();
    database.begin(level);
    try (final ResultSet rows = database.query("sql",
        "SELECT n FROM Note WHERE body CONTAINSTEXT 'java sql' LIMIT 999")) {
      answer.add(rows.next().getProperty("n"));
      replace(REPLACED, body("cobol"));
      while (rows.hasNext())
        answer.add(rows.next().getProperty("n"));
    } finally {
      database.rollback();
    }
    // the note with both words is the first, and all the others but the replaced one follow
    assertThat(answer).containsExactlyElementsOf(
        IntStream.concat(IntStream.of(5), IntStream.range(0, NOTES).filter(n -> n != 5 && n != REPLACED)).boxed().toList());
  }

  /** No commit overlaps the second search, but its index pages are older than the page of the replaced note (issue #15998). */
  @Test
  void aSearchOnOlderIndexPagesChecksItsRows() throws Exception {
    createNotes("(body) FULL_TEXT", body("Java"));

    database.begin(TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      assertThat(search("SELECT n FROM Note WHERE body CONTAINSTEXT 'java' LIMIT 1")).containsExactly(0);
      replace(REPLACED, body("cobol"));

      assertThat(search("SELECT n FROM Note WHERE body CONTAINSTEXT 'java' SKIP 900 LIMIT 99")).containsExactlyElementsOf(
          IntStream.range(900, NOTES).filter(n -> n != REPLACED).boxed().toList());
      assertThat(search("SELECT n FROM Note WHERE body CONTAINSTEXT 'java'")).containsExactlyElementsOf(notes(n -> n != REPLACED));
    } finally {
      database.rollback();
    }
  }

  @ParameterizedTest
  @EnumSource(TRANSACTION_ISOLATION_LEVEL.class)
  void theChangesOfTheTransactionItselfCount(final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createNotes("(body) FULL_TEXT", body("Java"));

    final List<Integer> answer = new ArrayList<>();
    database.begin(level);
    try {
      database.command("sql", "UPDATE Note SET body = 'cobol' WHERE n = 5");
      database.command("sql", "UPDATE Note SET body = 'JAVA again' WHERE n = 6");
      newNote(NOTES, body("Java")).save();
      try (final ResultSet rows = database.query("sql", "SELECT n FROM Note WHERE body CONTAINSTEXT 'java'")) {
        answer.add(rows.next().getProperty("n"));
        inAnotherThread(() -> database.newDocument("Note").set("n", -1, "body", "cobol").save());
        while (rows.hasNext())
          answer.add(rows.next().getProperty("n"));
      }
    } finally {
      database.rollback();
    }
    assertThat(answer).containsExactlyInAnyOrderElementsOf(IntStream.rangeClosed(0, NOTES).filter(n -> n != 5).boxed().toList());
  }

  /** A record the analyzer fails on cannot be checked: it stays in the answer, and the log tells it once for the search, not per record. */
  @Test
  void aNoteThatCannotBeCheckedStaysAndIsLogged() throws Exception {
    createNotes("(body) FULL_TEXT METADATA {\"analyzer\": \"" + FailingAnalyzer.class.getName() + "\"}", body("java"));

    final CapturingLogger logger = new CapturingLogger();
    final Logger replaced = LogManager.instance().getLogger();
    LogManager.instance().setLogger(logger);
    try {
      final List<Integer> answer = searchOverlappedBy(TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED,
          "SELECT n FROM Note WHERE body CONTAINSTEXT 'java'", () -> {
            replace(REPLACED, body("cobol"));
            replace(REPLACED - 1, body("cobol"));
            FailingAnalyzer.failing = true;
          });

      assertThat(answer).containsExactlyElementsOf(notes(n -> true));
    } finally {
      FailingAnalyzer.failing = false;
      LogManager.instance().setLogger(replaced);
    }
    assertThat(logger.unchecked).hasSize(1);
    assertThat(logger.unchecked.getFirst()).isInstanceOf(IndexException.class);
  }

  /** A search of SEARCH_INDEX() or SEARCH_FIELDS(): %s in the condition is the name of the index. */
  private static Search function(final String name, final String index, final String where, final Map<String, Object> match,
      final Map<String, Object> other) {
    return new Search(name, index, where, match, other);
  }

  private static final String WHITESPACE = " METADATA {\"analyzer\": \"org.apache.lucene.analysis.core.WhitespaceAnalyzer\"}";

  private static final List<Search> FUNCTION_SEARCHES = List.of(
      function("SEARCH_INDEX term", "(body) FULL_TEXT", "SEARCH_INDEX('%s', 'java') = true", body("Java"), body("cobol")),
      function("SEARCH_FIELDS term", "(body) FULL_TEXT", "SEARCH_FIELDS(['body'], 'java') = true", body("Java"), body("cobol")),
      function("whole words", "(body) FULL_TEXT", "SEARCH_INDEX('%s', 'java') = true", body("java"), body("javascript")),
      function("BM25", "(body) FULL_TEXT" + BM25, "SEARCH_INDEX('%s', 'java') = true", body("Java"), body("cobol")),
      function("CLASSIC", "(body) FULL_TEXT" + CLASSIC, "SEARCH_INDEX('%s', 'java') = true", body("Java"), body("cobol")),
      function("CLASSIC fields", "(body) FULL_TEXT" + CLASSIC, "SEARCH_FIELDS(['body'], 'java') = true", body("Java"), body("cobol")),
      function("boost", "(body) FULL_TEXT", "SEARCH_INDEX('%s', 'java^2') = true", body("Java"), body("cobol")),
      function("one of two words", "(body) FULL_TEXT", "SEARCH_INDEX('%s', 'python java') = true", body("java"), body("cobol")),
      function("both words", "(body) FULL_TEXT", "SEARCH_INDEX('%s', 'java AND sql') = true", body("Java and SQL"), body("Java")),
      function("required word", "(body) FULL_TEXT", "SEARCH_INDEX('%s', '+java sql') = true", body("Java"), body("SQL")),
      function("excluded word", "(body) FULL_TEXT", "SEARCH_INDEX('%s', '+java -sql') = true", body("Java"), body("Java and SQL")),
      function("excluded group", "(body) FULL_TEXT", "SEARCH_INDEX('%s', 'java -(sql -tutorial)') = true", body("Java SQL tutorial"),
          body("Java SQL")),
      function("nested groups", "(body) FULL_TEXT", "SEARCH_INDEX('%s', '(java OR python) AND (sql OR graph)') = true",
          body("Python graph"), body("Python cobol")),
      function("only excluded words", "(body) FULL_TEXT", "SEARCH_INDEX('%s', '-cobol') = true", body("Java"), body("cobol")),
      function("only excluded words in a group", "(body) FULL_TEXT", "SEARCH_INDEX('%s', '+java +(-cobol)') = true", body("Java"),
          body("Java cobol")),
      function("phrase", "(body) FULL_TEXT", "SEARCH_INDEX('%s', '\"java programming\"') = true", body("Java programming"),
          body("programming Java")),
      function("phrase of one word", "(body) FULL_TEXT", "SEARCH_INDEX('%s', '\"java\"') = true", body("Java"), body("cobol")),
      function("phrase with slop", "(body) FULL_TEXT", "SEARCH_INDEX('%s', '\"java programming\"~1') = true",
          body("Java for programming"), body("Java is not for programming")),
      function("phrase in fields", "(title, body) FULL_TEXT", "SEARCH_FIELDS(['body'], '\"java programming\"') = true",
          Map.of("title", "cobol", "body", "Java programming"), Map.of("title", "Java programming", "body", "programming Java")),
      function("prefix", "(body) FULL_TEXT", "SEARCH_INDEX('%s', 'jav*') = true", body("Java"), body("cobol")),
      function("prefix in fields", "(title, body) FULL_TEXT", "SEARCH_FIELDS(['title'], 'jav*') = true",
          Map.of("title", "Java", "body", "cobol"), Map.of("title", "cobol", "body", "java")),
      function("wildcard", "(body) FULL_TEXT", "SEARCH_INDEX('%s', 'j?v*') = true", body("Java"), body("jaba")),
      function("leading wildcard", "(body) FULL_TEXT METADATA {\"allowLeadingWildcard\": true}", "SEARCH_INDEX('%s', '*ava') = true",
          body("Java"), body("javas")),
      function("fuzzy", "(body) FULL_TEXT", "SEARCH_INDEX('%s', 'jawa~1') = true", body("Java"), body("cobol")),
      function("fuzzy in fields", "(title, body) FULL_TEXT", "SEARCH_FIELDS(['title'], 'jawa~1') = true",
          Map.of("title", "Java", "body", "cobol"), Map.of("title", "cobol", "body", "java")),
      function("excluded fuzzy", "(body) FULL_TEXT", "SEARCH_INDEX('%s', 'java -sqk~1') = true", body("Java"), body("Java SQL")),
      function("regexp", "(body) FULL_TEXT", "SEARCH_INDEX('%s', '/ja[uv]a/') = true", body("Java"), body("jawa")),
      function("qualifier", "(title, body) FULL_TEXT", "SEARCH_INDEX('%s', 'title:java') = true",
          Map.of("title", "Java", "body", "cobol"), Map.of("title", "cobol", "body", "java")),
      function("qualifier of the only property", "(body) FULL_TEXT", "SEARCH_INDEX('%s', 'body:java') = true", body("Java"),
          body("cobol")),
      function("one of two properties", "(title, body) FULL_TEXT", "SEARCH_FIELDS(['title'], 'java') = true",
          Map.of("title", "Java", "body", "cobol"), Map.of("title", "cobol", "body", "java")),
      function("any property", "(title, body) FULL_TEXT" + BM25, "SEARCH_INDEX('%s', 'java') = true",
          Map.of("title", "cobol", "body", "Java"), Map.of("title", "cobol", "body", "cobol")),
      function("both properties", "(title, body) FULL_TEXT", "SEARCH_INDEX('%s', '+title:java +body:sql') = true",
          Map.of("title", "Java", "body", "SQL"), Map.of("title", "java", "body", "cobol")),
      function("stemming", "(body) FULL_TEXT" + ENGLISH, "SEARCH_INDEX('%s', 'runs') = true", body("running"), body("cobol")),
      function("COLLATE CI", "(body COLLATE CI) FULL_TEXT" + WHITESPACE, "SEARCH_INDEX('%s', 'java') = true", body("Java"),
          body("cobol")),
      function("items of a list", "(tags BY ITEM) FULL_TEXT", "SEARCH_INDEX('%s', 'java') = true", Map.of("tags", List.of("db", "Java")),
          Map.of("tags", List.of("db", "cobol"))),
      function("phrase in the items of a list", "(tags BY ITEM) FULL_TEXT", "SEARCH_INDEX('%s', '\"java programming\"') = true",
          Map.of("tags", List.of("db", "Java programming")), Map.of("tags", List.of("programming", "java"))));

  static Stream<Arguments> functionSearchesAndLevels() {
    return FUNCTION_SEARCHES.stream()
        .flatMap(search -> Stream.of(TRANSACTION_ISOLATION_LEVEL.values()).map(level -> Arguments.of(search, level)));
  }

  /** Issue #16074: the note that took the place of a match is not a row of the search, whatever the clauses of its query are. */
  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("functionSearchesAndLevels")
  void aReplacedNoteGoesFromAFunctionSearch(final Search search, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createNotes(search.index(), search.match());

    final Map<Integer, Map<String, Object>> answer = rowsOverlappedBy(level, "FROM Note WHERE " + condition(search),
        () -> replace(REPLACED, search.other()));

    assertThat(answer).containsKeys(notes(n -> n != REPLACED).toArray(Integer[]::new));
    // a search that read its records while it matched them (a phrase) answers, under REPEATABLE_READ, the note it read then
    if (answer.containsKey(REPLACED))
      assertThat(answer.get(REPLACED)).containsAllEntriesOf(search.match());
    assertThat(answer).hasSizeBetween(NOTES - 1, NOTES);
    assertThat(answer.containsKey(REPLACED)).isEqualTo(
        level == TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ && search.where().contains("\"java programming\""));
  }

  /** The note that takes the place of a match and matches too is a row: the check drops no record the query matches. */
  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("functionSearchesAndLevels")
  void aReplacedNoteThatStillMatchesStaysInAFunctionSearch(final Search search, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    createNotes(search.index(), search.match());

    final long checked = FullTextRecordCheck.getChecksForTesting();
    final List<Integer> answer = searchOverlappedBy(level, "SELECT n FROM Note WHERE " + condition(search),
        () -> replace(REPLACED, search.match()));

    assertThat(answer).containsExactlyInAnyOrderElementsOf(notes(n -> true));
    assertThat(FullTextRecordCheck.getChecksForTesting()).as("the rows read after the commit are checked").isGreaterThan(checked);
  }

  static Stream<Arguments> functionsAndLevels() {
    return Stream.of("SEARCH_INDEX('Note[body]', 'java') = true", "SEARCH_FIELDS(['body'], 'java') = true")
        .flatMap(where -> Stream.of(TRANSACTION_ISOLATION_LEVEL.values()).map(level -> Arguments.of(where, level)));
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("functionsAndLevels")
  void aNoteThatLostTheWordGoesFromAFunctionSearch(final String where, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createNotes("(body) FULL_TEXT", body("Java"));

    final List<Integer> answer = searchOverlappedBy(level, "SELECT n FROM Note WHERE " + where, () -> {
      inAnotherThread(() -> database.command("sql", "UPDATE Note SET body = 'cobol' WHERE n = 800"));
      inAnotherThread(() -> database.command("sql", "UPDATE Note SET body = 'still JAVA' WHERE n = 850"));
      inAnotherThread(() -> database.command("sql", "DELETE FROM Note WHERE n = 950"));
    });

    assertThat(answer).containsExactlyInAnyOrderElementsOf(notes(n -> n != 800 && n != 950));
  }

  /** LIMIT counts the rows that stay: the search goes on past its best matches when one of them is dropped. */
  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("functionsAndLevels")
  void theLimitOfAFunctionSearchCountsTheRowsThatStay(final String where, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createNotes("(body) FULL_TEXT", body("Java"));

    final List<Integer> answer = searchOverlappedBy(level, "SELECT n FROM Note WHERE " + where + " LIMIT 999",
        () -> replace(REPLACED, body("cobol")));

    assertThat(answer).containsExactlyInAnyOrderElementsOf(notes(n -> n != REPLACED));
  }

  /** The score of a row is the one the search gave it, and the order by score is kept. */
  @ParameterizedTest
  @EnumSource(TRANSACTION_ISOLATION_LEVEL.class)
  void theOrderByScoreOfAFunctionSearchIsKept(final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createNotes("(body) FULL_TEXT" + CLASSIC, body("Java"));
    database.transaction(() -> database.command("sql", "UPDATE Note SET body = 'Java SQL' WHERE n = 5"));

    final List<Integer> answer = new ArrayList<>();
    final List<Float> scores = new ArrayList<>();
    database.begin(level);
    try (final ResultSet rows = database.query("sql",
        "SELECT n, $score AS score FROM Note WHERE SEARCH_INDEX('Note[body]', 'java sql') = true LIMIT 999")) {
      while (rows.hasNext()) {
        final var row = rows.next();
        answer.add(row.getProperty("n"));
        scores.add(((Number) row.getProperty("score")).floatValue());
        if (answer.size() == 1)
          replace(REPLACED, body("cobol"));
      }
    } finally {
      database.rollback();
    }
    assertThat(answer).containsExactlyElementsOf(
        IntStream.concat(IntStream.of(5), IntStream.range(0, NOTES).filter(n -> n != 5 && n != REPLACED)).boxed().toList());
    assertThat(scores.getFirst()).isGreaterThan(scores.get(1));
    assertThat(scores.subList(1, scores.size())).containsOnly(scores.get(1));
  }

  @ParameterizedTest
  @EnumSource(TRANSACTION_ISOLATION_LEVEL.class)
  void theBucketsOfTheTypeAndItsSubtypeAreCheckedByAFunctionSearch(final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE Note BUCKETS 3");
    database.command("sql", "CREATE PROPERTY Note.body STRING");
    database.command("sql", "CREATE DOCUMENT TYPE Memo EXTENDS Note BUCKETS 2");
    database.command("sql", "CREATE INDEX ON Note (body) FULL_TEXT");
    database.transaction(() -> {
      for (int n = 0; n < 2 * NOTES; n++)
        database.newDocument(n % 2 == 0 ? "Note" : "Memo").set("n", n, "body", "Java", "padding", PADDING).save();
    });

    final List<Integer> answer = searchOverlappedBy(level, "SELECT n FROM Note WHERE SEARCH_INDEX('Note[body]', 'jav*') = true",
        () -> inAnotherThread(() -> database.command("sql", "UPDATE Note SET body = 'cobol' WHERE n >= 1990")));

    assertThat(answer).containsExactlyInAnyOrderElementsOf(IntStream.range(0, 1_990).boxed().toList());
  }

  /** A logical index over two types: a record is checked against the index of its own type, with the analyzer of that type. */
  @ParameterizedTest
  @EnumSource(TRANSACTION_ISOLATION_LEVEL.class)
  void theTypesOfALogicalIndexAreChecked(final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    database.command("sql", "CREATE VERTEX TYPE Article BUCKETS 1");
    database.command("sql", "CREATE VERTEX TYPE Post BUCKETS 1");
    database.command("opencypher", "CREATE FULLTEXT INDEX docs FOR (n:Article|Post) ON EACH [n.body]");
    database.transaction(() -> {
      for (int n = 0; n < 2 * NOTES; n++)
        database.newVertex(n % 2 == 0 ? "Article" : "Post").set("n", n, "body", "Java", "padding", PADDING).save();
    });

    for (final String query : List.of("java", "jawa~1")) {
      final List<Integer> answer = new ArrayList<>();
      database.begin(level);
      try (final ResultSet rows = database.query("sql", "SELECT n FROM Post WHERE SEARCH_INDEX('docs', '" + query + "') = true")) {
        answer.add(rows.next().getProperty("n"));
        inAnotherThread(() -> database.command("sql", "UPDATE Post SET body = 'cobol' WHERE n >= 1990 AND body = 'Java'"));
        inAnotherThread(() -> database.command("sql", "UPDATE Post SET body = 'JAVA still' WHERE n = 1001"));
        while (rows.hasNext())
          answer.add(rows.next().getProperty("n"));
      } finally {
        database.rollback();
      }
      assertThat(answer).as(query).containsExactlyInAnyOrderElementsOf(
          IntStream.range(0, 1_990).filter(n -> n % 2 == 1).boxed().toList());
      database.transaction(() -> database.command("sql", "UPDATE Post SET body = 'Java' WHERE n >= 1990"));
    }
  }

  /** No commit overlaps the second search, but its index pages are older than the page of the replaced note (issue #15998). */
  @ParameterizedTest
  @MethodSource("functions")
  void aFunctionSearchOnOlderIndexPagesChecksItsRows(final String where) throws Exception {
    createNotes("(body) FULL_TEXT", body("Java"));

    database.begin(TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      assertThat(search("SELECT n FROM Note WHERE " + where + " LIMIT 1")).containsExactly(0);
      replace(REPLACED, body("cobol"));

      assertThat(search("SELECT n FROM Note WHERE " + where)).containsExactlyInAnyOrderElementsOf(notes(n -> n != REPLACED));
    } finally {
      database.rollback();
    }
  }

  static Stream<String> functions() {
    return Stream.of("SEARCH_INDEX('Note[body]', 'java') = true", "SEARCH_FIELDS(['body'], 'java') = true");
  }

  /** A search no commit overlaps checks no record: its rows cost what they did. */
  @ParameterizedTest
  @MethodSource("functions")
  void aFunctionSearchNoCommitOverlapsChecksNoRecord(final String where) {
    createNotes("(body) FULL_TEXT", body("Java"));

    final long checked = FullTextRecordCheck.getChecksForTesting();
    assertThat(search("SELECT n FROM Note WHERE " + where)).containsExactlyInAnyOrderElementsOf(notes(n -> true));
    database.transaction(
        () -> assertThat(search("SELECT n FROM Note WHERE " + where)).containsExactlyInAnyOrderElementsOf(notes(n -> true)));
    assertThat(FullTextRecordCheck.getChecksForTesting()).isEqualTo(checked);
  }

  @ParameterizedTest
  @EnumSource(TRANSACTION_ISOLATION_LEVEL.class)
  void theChangesOfTheTransactionItselfCountInAFunctionSearch(final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createNotes("(body) FULL_TEXT", body("Java"));

    final List<Integer> answer = new ArrayList<>();
    database.begin(level);
    try {
      database.command("sql", "UPDATE Note SET body = 'cobol' WHERE n = 5");
      database.command("sql", "UPDATE Note SET body = 'JAVA again' WHERE n = 6");
      newNote(NOTES, body("Java")).save();
      try (final ResultSet rows = database.query("sql", "SELECT n FROM Note WHERE SEARCH_INDEX('Note[body]', 'java') = true")) {
        answer.add(rows.next().getProperty("n"));
        inAnotherThread(() -> database.newDocument("Note").set("n", -1, "body", "cobol").save());
        while (rows.hasNext())
          answer.add(rows.next().getProperty("n"));
      }
    } finally {
      database.rollback();
    }
    assertThat(answer).containsExactlyInAnyOrderElementsOf(IntStream.rangeClosed(0, NOTES).filter(n -> n != 5).boxed().toList());
  }

  /**
   * The function evaluated on the records of another fetch answers by the RIDs of the search too: a record that took the place of
   * a match there is not a match either. A CLASSIC index, whose rows the function does not score from the record itself, and a
   * search on index pages older than the page of the replaced note, as a scan reads its records ahead of the rows it returns.
   */
  @ParameterizedTest
  @MethodSource("functions")
  void aReplacedNoteIsNoMatchOfTheFunctionEvaluatedOnTheRowsOfAScan(final String where) throws Exception {
    createNotes("(body) FULL_TEXT" + CLASSIC, body("Java"));

    final String function = where.substring(0, where.indexOf(" = true"));
    final Map<Integer, Boolean> hits = new LinkedHashMap<>();
    final Map<Integer, String> bodies = new LinkedHashMap<>();
    database.begin(TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      assertThat(search("SELECT n FROM Note WHERE " + where + " LIMIT 1")).containsExactly(0);
      replace(REPLACED, body("cobol"));
      inAnotherThread(() -> database.command("sql", "UPDATE Note SET body = 'still JAVA' WHERE n = 850"));

      try (final ResultSet rows = database.query("sql", "SELECT n, body, " + function + " AS hit FROM Note")) {
        while (rows.hasNext()) {
          final var row = rows.next();
          hits.put(row.getProperty("n"), row.getProperty("hit"));
          bodies.put(row.getProperty("n"), row.getProperty("body"));
        }
      }
    } finally {
      database.rollback();
    }
    // NOT VACUOUS: THE SCAN READ THE NOTES AS THEY ARE AFTER THE COMMITS
    assertThat(bodies).containsEntry(REPLACED, "cobol").containsEntry(850, "still JAVA").hasSize(NOTES);
    assertThat(hits.entrySet().stream().filter(hit -> !hit.getValue()).map(Map.Entry::getKey).toList()).containsExactly(REPLACED);
  }

  /** The matches a FACETS query counts are the rows of the search: a note that took the place of a match is not counted. */
  @ParameterizedTest
  @MethodSource("functions")
  void aReplacedNoteIsNotCountedByTheFacets(final String where) throws Exception {
    createNotes("(body) FULL_TEXT", body("Java"));

    database.begin(TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      assertThat(search("SELECT n FROM Note WHERE " + where + " LIMIT 1")).containsExactly(0);
      replace(REPLACED, Map.of("body", "cobol", "kind", "other"));

      final FacetResult kinds;
      try (final ResultSet rows = database.query("sql", "SELECT FROM Note WHERE " + where + " FACETS k: kind TERMS TOP 10")) {
        assertThat(rows.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("FETCH FROM INDEXED FUNCTION");
        kinds = rows.getFacets().get("k");
      }
      assertThat(kinds.buckets().stream().map(FacetBucket::value).toList()).containsExactly("match");
      assertThat(kinds.buckets().getFirst().count()).isEqualTo(NOTES - 1);
    } finally {
      database.rollback();
    }
  }

  /** A record the analyzer fails on cannot be checked: it stays in the answer, and the log tells it once for the search, not per record. */
  @Test
  void aNoteThatCannotBeCheckedStaysInAFunctionSearchAndIsLogged() throws Exception {
    createNotes("(body) FULL_TEXT METADATA {\"analyzer\": \"" + FailingAnalyzer.class.getName() + "\"}", body("java"));

    final CapturingLogger logger = new CapturingLogger();
    final Logger replaced = LogManager.instance().getLogger();
    LogManager.instance().setLogger(logger);
    try {
      final List<Integer> answer = searchOverlappedBy(TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED,
          "SELECT n FROM Note WHERE SEARCH_INDEX('Note[body]', 'java') = true", () -> {
            replace(REPLACED, body("cobol"));
            replace(REPLACED - 1, body("cobol"));
            FailingAnalyzer.failing = true;
          });

      assertThat(answer).containsExactlyInAnyOrderElementsOf(notes(n -> true));
    } finally {
      FailingAnalyzer.failing = false;
      LogManager.instance().setLogger(replaced);
    }
    assertThat(logger.unchecked).hasSize(1);
    assertThat(logger.unchecked.getFirst()).isInstanceOf(IndexException.class);
  }

  private static final String MORE_OPTIONS = "{'minTermFreq': 1, 'minDocFreq': 1}";
  private static final String INDEX_MORE   = "SEARCH_INDEX_MORE('%1$s', [%2$s], " + MORE_OPTIONS + ")";
  private static final String BODY_MORE    = "SEARCH_FIELDS_MORE(['body'], [%2$s], " + MORE_OPTIONS + ")";

  /** The notes similar to the note 0, which holds the values of all the others: %1$s is the name of the index, %2$s the RID of note 0. */
  private static final List<Search> MORE_SEARCHES = List.of(
      function("SEARCH_INDEX_MORE", "(body) FULL_TEXT", INDEX_MORE, body("Java and SQL"), body("cobol")),
      function("SEARCH_FIELDS_MORE", "(body) FULL_TEXT", BODY_MORE, body("Java and SQL"), body("cobol")),
      function("BM25", "(body) FULL_TEXT" + BM25, INDEX_MORE, body("java Java sql"), body("javascript")),
      function("CLASSIC", "(body) FULL_TEXT" + CLASSIC, INDEX_MORE, body("java Java sql"), body("javascript")),
      function("CLASSIC fields", "(body) FULL_TEXT" + CLASSIC, BODY_MORE, body("java Java sql"), body("javascript")),
      function("two properties", "(title, body) FULL_TEXT", INDEX_MORE, Map.of("title", "Java", "body", "Java SQL"),
          Map.of("title", "cobol", "body", "fortran")),
      function("one of two properties", "(title, body) FULL_TEXT" + CLASSIC, BODY_MORE, Map.of("title", "Java", "body", "Java SQL"),
          Map.of("title", "cobol", "body", "fortran")),
      // a token that reads as a qualified key is stored escaped
      function("escaped token", "(title, body) FULL_TEXT" + WHITESPACE, INDEX_MORE, Map.of("title", "db", "body", "title:java"),
          Map.of("title", "java", "body", "cobol")),
      function("stemming", "(body) FULL_TEXT" + ENGLISH, INDEX_MORE, body("running"), body("cobol")),
      // the analyzer keeps the case and the index folds it: two terms selected, stored under one key
      function("COLLATE CI", "(body COLLATE CI) FULL_TEXT" + WHITESPACE, INDEX_MORE, body("Java JAVA sql"), body("cobol")),
      function("items of a list", "(tags BY ITEM) FULL_TEXT", INDEX_MORE, Map.of("tags", List.of("db", "Java", "java sql")),
          Map.of("tags", List.of("cobol", "fortran"))));

  static Stream<Arguments> moreSearchesAndLevels() {
    return MORE_SEARCHES.stream()
        .flatMap(search -> Stream.of(TRANSACTION_ISOLATION_LEVEL.values()).map(level -> Arguments.of(search, level)));
  }

  static Stream<Search> moreFunctions() {
    return MORE_SEARCHES.stream().limit(2);
  }

  static Stream<Arguments> moreFunctionsAndLevels() {
    return moreSearchesAndLevels().limit(2L * TRANSACTION_ISOLATION_LEVEL.values().length);
  }

  /** Issue #16121: the note that took the place of a similar one is not similar, and the others keep the score of the search. */
  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("moreSearchesAndLevels")
  void aReplacedNoteGoesFromAMoreLikeThisSearch(final Search search, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createNotes(search.index(), search.match());
    final String sql = "SELECT n, $score AS score, $similarity AS similarity FROM Note WHERE " + moreLikeNoteZero(search) + " = true";

    final Map<Integer, List<Float>> expected = scoresOverlappedBy(level, sql, () -> {
    });
    assertThat(expected).containsOnlyKeys(notes(n -> n != 0).toArray(Integer[]::new));

    final long checked = MoreLikeThisRecordCheck.getChecksForTesting();
    final Map<Integer, List<Float>> answer = scoresOverlappedBy(level, sql, () -> replace(REPLACED, search.other()));

    expected.remove(REPLACED);
    assertThat(answer).isEqualTo(expected);
    assertThat(MoreLikeThisRecordCheck.getChecksForTesting()).as("the rows read after the commit are checked").isGreaterThan(checked);
  }

  /** The note that takes the place of a similar one and holds some of the terms is similar by those, not by the terms of the deleted one. */
  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("moreFunctionsAndLevels")
  void aReplacedNoteThatHoldsATermIsScoredByItsOwnTerms(final Search search, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createNotes(search.index(), body("java sql graph tutorial"));

    final Map<Integer, List<Float>> answer = scoresOverlappedBy(level,
        "SELECT n, $score AS score, $similarity AS similarity FROM Note WHERE " + moreLikeNoteZero(search) + " = true",
        () -> replace(REPLACED, body("cobol Java")));

    assertThat(answer).containsOnlyKeys(notes(n -> n != 0).toArray(Integer[]::new)).containsEntry(REPLACED, List.of(1f, 0.25f));
    answer.remove(REPLACED);
    assertThat(answer.values()).containsOnly(List.of(4f, 1f));
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("moreFunctionsAndLevels")
  void aNoteThatLostTheTermsGoesFromAMoreLikeThisSearch(final Search search, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createNotes(search.index(), body("Java"));

    final List<Integer> answer = searchOverlappedBy(level, "SELECT n FROM Note WHERE " + moreLikeNoteZero(search) + " = true", () -> {
      inAnotherThread(() -> database.command("sql", "UPDATE Note SET body = 'cobol' WHERE n = 800"));
      inAnotherThread(() -> database.command("sql", "UPDATE Note SET body = 'still JAVA' WHERE n = 850"));
      inAnotherThread(() -> database.command("sql", "DELETE FROM Note WHERE n = 950"));
    });

    assertThat(answer).containsExactlyElementsOf(notes(n -> n != 0 && n != 800 && n != 950));
  }

  /** In a projection the function answers every row: the replaced note is a row, no match, with no score. */
  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("moreFunctionsAndLevels")
  void aReplacedNoteIsNoMatchOfAProjectedMoreLikeThisSearch(final Search search, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    createNotes(search.index(), search.match());

    final Map<Integer, List<Object>> answer = new LinkedHashMap<>();
    database.begin(level);
    try (final ResultSet rows = database.query("sql", "SELECT n, body, " + moreLikeNoteZero(search)
        + " AS hit, $score AS score, $similarity AS similarity FROM Note")) {
      while (rows.hasNext()) {
        final var row = rows.next();
        answer.put(row.getProperty("n"),
            List.of(row.getProperty("body"), row.getProperty("hit"), row.getProperty("score"), row.getProperty("similarity")));
        if (answer.size() == 1)
          replace(REPLACED, search.other());
      }
    } finally {
      database.rollback();
    }
    assertThat(answer).hasSize(NOTES).containsEntry(REPLACED, List.of("cobol", false, 0f, 0f));
    assertThat(answer.entrySet().stream().filter(row -> row.getValue().get(1).equals(false)).map(Map.Entry::getKey).toList())
        .containsExactly(0, REPLACED);
  }

  /** Each type of a logical index selects its own terms: a record is held to the ones of its type. */
  @ParameterizedTest
  @EnumSource(TRANSACTION_ISOLATION_LEVEL.class)
  void theTypesOfALogicalIndexAreCheckedByAMoreLikeThisSearch(final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    database.command("sql", "CREATE VERTEX TYPE Article BUCKETS 1");
    database.command("sql", "CREATE VERTEX TYPE Post BUCKETS 1");
    database.command("opencypher", "CREATE FULLTEXT INDEX docs FOR (n:Article|Post) ON EACH [n.body]");
    readLittleAhead();
    final AtomicReference<RID> source = new AtomicReference<>();
    database.transaction(() -> {
      // the only article that holds sql, a term the posts do not hold: it is selected for the articles alone
      source.set(database.newVertex("Article").set("n", -1, "body", "Java sql").save().getIdentity());
      for (int n = 0; n < 2 * NOTES; n++)
        database.newVertex(n % 2 == 0 ? "Article" : "Post").set("n", n, "body", "Java", "padding", PADDING).save();
    });

    for (final String type : List.of("Article", "Post")) {
      final int parity = "Article".equals(type) ? 0 : 1;
      final List<Integer> answer = searchOverlappedBy(level,
          "SELECT n FROM " + type + " WHERE SEARCH_INDEX_MORE('docs', [" + source.get() + "], " + MORE_OPTIONS + ") = true", () -> {
            inAnotherThread(() -> database.command("sql", "UPDATE " + type + " SET body = 'cobol' WHERE n >= 1994"));
            inAnotherThread(() -> database.command("sql", "UPDATE " + type + " SET body = 'sql' WHERE n IN [1990, 1991]"));
          });
      // sql is a term searched among the articles only
      assertThat(answer).as(type).containsExactlyElementsOf(
          IntStream.range(0, 1_994).filter(n -> n % 2 == parity && n != 1_991).boxed().toList());
    }
  }

  /** A search no commit overlaps checks no record: its rows cost what they did. */
  @ParameterizedTest
  @MethodSource("moreFunctions")
  void aMoreLikeThisSearchNoCommitOverlapsChecksNoRecord(final Search search) {
    createNotes(search.index(), search.match());
    final String sql = "SELECT n FROM Note WHERE " + moreLikeNoteZero(search) + " = true";

    final long checked = MoreLikeThisRecordCheck.getChecksForTesting();
    assertThat(search(sql)).containsExactlyElementsOf(notes(n -> n != 0));
    database.transaction(() -> assertThat(search(sql)).containsExactlyElementsOf(notes(n -> n != 0)));
    assertThat(MoreLikeThisRecordCheck.getChecksForTesting()).isEqualTo(checked);
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("moreFunctionsAndLevels")
  void theChangesOfTheTransactionItselfCountInAMoreLikeThisSearch(final Search search, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    createNotes(search.index(), body("Java"));
    final String sql = "SELECT n FROM Note WHERE " + moreLikeNoteZero(search) + " = true";

    final List<Integer> answer = new ArrayList<>();
    database.begin(level);
    try {
      database.command("sql", "UPDATE Note SET body = 'cobol' WHERE n = 5");
      database.command("sql", "UPDATE Note SET body = 'JAVA again' WHERE n = 6");
      newNote(NOTES, body("Java")).save();
      try (final ResultSet rows = database.query("sql", sql)) {
        answer.add(rows.next().getProperty("n"));
        inAnotherThread(() -> database.newDocument("Note").set("n", -1, "body", "cobol").save());
        while (rows.hasNext())
          answer.add(rows.next().getProperty("n"));
      }
    } finally {
      database.rollback();
    }
    assertThat(answer).containsExactlyInAnyOrderElementsOf(IntStream.rangeClosed(1, NOTES).filter(n -> n != 5).boxed().toList());
  }

  /** A record the analyzer fails on cannot be checked: it stays in the answer, and the log tells it once for the search, not per record. */
  @Test
  void aNoteThatCannotBeCheckedStaysInAMoreLikeThisSearchAndIsLogged() throws Exception {
    createNotes("(body) FULL_TEXT METADATA {\"analyzer\": \"" + FailingAnalyzer.class.getName() + "\"}", body("java"));

    final CapturingLogger logger = new CapturingLogger();
    final Logger replaced = LogManager.instance().getLogger();
    LogManager.instance().setLogger(logger);
    try {
      final List<Integer> answer = searchOverlappedBy(TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED,
          "SELECT n FROM Note WHERE " + moreLikeNoteZero(MORE_SEARCHES.getFirst()) + " = true", () -> {
            replace(REPLACED, body("cobol"));
            replace(REPLACED - 1, body("cobol"));
            FailingAnalyzer.failing = true;
          });

      assertThat(answer).containsExactlyElementsOf(notes(n -> n != 0));
    } finally {
      FailingAnalyzer.failing = false;
      LogManager.instance().setLogger(replaced);
    }
    assertThat(logger.unchecked).hasSize(1);
    assertThat(logger.unchecked.getFirst()).isInstanceOf(IndexException.class);
  }

  static Stream<Search> functionsOnRids() {
    // CLASSIC: the rows are not scored from the records themselves
    return Stream.concat(moreFunctions(),
        Stream.of(function("SEARCH_INDEX", "(body) FULL_TEXT" + CLASSIC, "SEARCH_INDEX('%1$s', 'java')", body("Java and SQL"), body("cobol"))));
  }

  /**
   * The records of a list of RIDs are fetched without their content: a row answered as a match has the values it was a match by, not
   * the ones of a note that takes its place before the row is read.
   */
  @ParameterizedTest
  @MethodSource("functionsOnRids")
  void aRowOfAListOfRidsKeepsTheValuesItMatchedBy(final Search search) throws Exception {
    createNotes(search.index(), search.match());
    final List<RID> rids = new ArrayList<>();
    try (final ResultSet rows = database.query("sql", "SELECT FROM Note WHERE n IN [997, 998, 999]")) {
      rows.forEachRemaining(row -> rids.add(row.getIdentity().orElseThrow()));
    }

    database.begin(TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    try (final ResultSet rows = database.query("sql", "SELECT FROM " + rids + " WHERE " + moreLikeNoteZero(search) + " = true")) {
      final var first = rows.next();
      replace(997, search.other());
      replace(998, search.other());
      assertThat(first.<Integer>getProperty("n")).isEqualTo(997);
      assertThat(first.<String>getProperty("body")).isEqualTo("Java and SQL");

      final List<Integer> others = new ArrayList<>();
      while (rows.hasNext())
        others.add(rows.next().getProperty("n"));
      assertThat(others).containsExactly(999);
    } finally {
      database.rollback();
    }
  }

  /** A record an after-read listener filters away is no row of a list of RIDs, as it is none of a scan. */
  @ParameterizedTest
  @MethodSource("functionsOnRids")
  void aNoteAListenerFiltersAwayIsNoMatchOnAListOfRids(final Search search) {
    createNotes(search.index(), search.match());
    final String function = moreLikeNoteZero(search);
    final List<RID> rids = new ArrayList<>();
    try (final ResultSet rows = database.query("sql", "SELECT FROM Note WHERE n IN [997, 998, 999]")) {
      rows.forEachRemaining(row -> rids.add(row.getIdentity().orElseThrow()));
    }

    final AfterRecordReadListener listener = record -> rids.get(1).equals(record.getIdentity()) ? null : record;
    database.getEvents().registerListener(listener);
    database.begin(TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    try {
      assertThat(search("SELECT n FROM " + rids + " WHERE " + function + " = true")).containsExactly(997, 999);
    } finally {
      database.rollback();
      database.getEvents().unregisterListener(listener);
    }
  }

  /**
   * The rows of a More Like This search are the ones of a scan, which reads up to 1024 records ahead: with this it reads the last notes
   * after the commits.
   */
  private void readLittleAhead() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_BATCH_MAX_BYTES, 1_024L);
  }

  /** The call of a More Like This search whose source is the note 0. */
  private String moreLikeNoteZero(final Search search) {
    readLittleAhead();
    try (final ResultSet rows = database.query("sql", "SELECT FROM Note WHERE n = 0")) {
      return search.where().formatted(database.getSchema().getType("Note").getAllIndexes(false).iterator().next().getName(),
          rows.next().getIdentity().orElseThrow());
    }
  }

  /** The score and the similarity of the rows by their n, the first one read before the changes. */
  private Map<Integer, List<Float>> scoresOverlappedBy(final TRANSACTION_ISOLATION_LEVEL level, final String sql, final Changes changes)
      throws Exception {
    final Map<Integer, List<Float>> answer = new LinkedHashMap<>();
    database.begin(level);
    try (final ResultSet rows = database.query("sql", sql)) {
      while (rows.hasNext()) {
        final var row = rows.next();
        answer.put(row.getProperty("n"), List.of(row.getProperty("score"), row.getProperty("similarity")));
        if (answer.size() == 1)
          changes.run();
      }
    } finally {
      database.rollback();
    }
    return answer;
  }

  /** The condition of a search, with the name of the one index of the notes where it asks for it. */
  private String condition(final Search search) {
    return search.where().formatted(database.getSchema().getType("Note").getAllIndexes(false).iterator().next().getName());
  }

  /** Fails on the word cobol while {@link #failing}. */
  public static final class FailingAnalyzer extends Analyzer {
    private static volatile boolean failing;

    @Override
    protected TokenStreamComponents createComponents(final String fieldName) {
      final Tokenizer source = new WhitespaceTokenizer();
      return new TokenStreamComponents(source, new FailingFilter(source));
    }
  }

  private static final class FailingFilter extends TokenFilter {
    private final CharTermAttribute term = addAttribute(CharTermAttribute.class);

    private FailingFilter(final TokenStream input) {
      super(input);
    }

    @Override
    public boolean incrementToken() throws IOException {
      if (!input.incrementToken())
        return false;
      if (FailingAnalyzer.failing && "cobol".contentEquals(term))
        throw new IOException("the analyzer fails");
      return true;
    }
  }

  /** Keeps the exceptions {@link FullTextKeyCheck}, {@link FullTextRecordCheck} and {@link MoreLikeThisRecordCheck} log. */
  private static final class CapturingLogger implements Logger {
    private final List<Throwable> unchecked = new CopyOnWriteArrayList<>();

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6, final Object arg7,
        final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12, final Object arg13,
        final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      keep(requester, level, exception);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object... args) {
      keep(requester, level, exception);
    }

    private void keep(final Object requester, final Level level, final Throwable exception) {
      if ((requester instanceof FullTextKeyCheck || requester instanceof FullTextRecordCheck
          || requester instanceof MoreLikeThisRecordCheck) && level == Level.FINE)
        unchecked.add(exception);
    }

    @Override
    public void flush() {
    }
  }

  private void createNotes(final String index, final Map<String, Object> values) {
    database.command("sql", "CREATE DOCUMENT TYPE Note BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Note.title STRING");
    database.command("sql", "CREATE PROPERTY Note.body STRING");
    database.command("sql", "CREATE PROPERTY Note.tags LIST");
    database.command("sql", "CREATE PROPERTY Note.kind STRING");
    database.command("sql", "CREATE INDEX ON Note " + index);
    database.transaction(() -> {
      for (int n = 0; n < NOTES; n++)
        newNote(n, values).save();
    });
  }

  private MutableDocument newNote(final int n, final Map<String, Object> values) {
    return database.newDocument("Note").set("n", n, "padding", PADDING, "kind", "match").set(values);
  }

  private static List<Integer> notes(final IntPredicate kept) {
    return IntStream.range(0, NOTES).filter(kept).boxed().toList();
  }

  /** Deletes the note n, and gives its place to a note with other values, in two transactions of another thread. */
  private void replace(final int n, final Map<String, Object> values) throws Exception {
    final AtomicReference<RID> deleted = new AtomicReference<>();
    inAnotherThread(() -> {
      try (final ResultSet rows = database.query("sql", "SELECT FROM Note WHERE n = " + n)) {
        deleted.set(rows.next().getIdentity().orElseThrow());
      }
      database.deleteRecord(database.lookupByRID(deleted.get(), true));
    });
    final AtomicReference<RID> created = new AtomicReference<>();
    inAnotherThread(() -> created.set(newNote(n, values).save().getIdentity()));
    assertThat(created.get()).as("the new note takes the place of the deleted one").isEqualTo(deleted.get());
  }

  /** The rows of {@code SELECT n, title, body, tags fromAndWhere} by their n, the first one read before the changes. */
  private Map<Integer, Map<String, Object>> rowsOverlappedBy(final TRANSACTION_ISOLATION_LEVEL level, final String fromAndWhere,
      final Changes changes) throws Exception {
    final Map<Integer, Map<String, Object>> answer = new LinkedHashMap<>();
    database.begin(level);
    try (final ResultSet rows = database.query("sql", "SELECT n, title, body, tags " + fromAndWhere)) {
      boolean changed = false;
      while (rows.hasNext()) {
        final Map<String, Object> row = rows.next().toMap();
        row.values().removeIf(Objects::isNull);
        assertThat(answer.put((Integer) row.get("n"), row)).as("note %s answered twice", row.get("n")).isNull();
        if (!changed) {
          changed = true;
          changes.run();
        }
      }
    } finally {
      database.rollback();
    }
    return answer;
  }

  private List<Integer> search(final String sql) {
    try (final ResultSet rows = database.query("sql", sql)) {
      return rows.stream().map(row -> row.<Integer>getProperty("n")).toList();
    }
  }

  private List<Integer> searchOverlappedBy(final TRANSACTION_ISOLATION_LEVEL level, final String sql, final Changes changes)
      throws Exception {
    final List<Integer> answer = new ArrayList<>();
    database.begin(level);
    try (final ResultSet rows = database.query("sql", sql)) {
      answer.add(rows.next().getProperty("n"));
      changes.run();
      while (rows.hasNext())
        answer.add(rows.next().getProperty("n"));
    } finally {
      database.rollback();
    }
    return answer;
  }

  @FunctionalInterface
  private interface Changes {
    void run() throws Exception;
  }

  private void inAnotherThread(final Runnable work) throws InterruptedException {
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final Thread thread = new Thread(() -> {
      try {
        database.transaction(work::run);
      } catch (final Throwable t) {
        error.set(t);
      }
    });
    thread.start();
    thread.join(30_000);
    assertThat(thread.isAlive()).isFalse();
    assertThat(error.get()).isNull();
  }
}
