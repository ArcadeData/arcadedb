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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issues #13802 and #13803, the functions that were still missing: nine {@code apoc.text} functions and ten {@code apoc.coll} ones
 * (seven functions and the procedures {@code zipToRows}, {@code split} and {@code elements}). The expected values are what APOC 5.26.33
 * and 2025.10 compute from their source ({@code Strings.java}, {@code Coll.java}).
 */
class CypherApocTextCollRemainderTest extends TestHelper {

  @Test
  void cleanKeepsLettersAndDigitsLowerCasedAndFoldsTheAccents() {
    assertThat(one("apoc.text.clean('  a  b ')")).isEqualTo("ab");
    assertThat(one("apoc.text.clean('Straße Äpfel é-1')")).isEqualTo("strasseaepfele1");
    assertThat(one("apoc.text.clean('')")).isEqualTo("");
    assertThat(one("apoc.text.clean(null)")).isNull();
  }

  @Test
  void cleanLowerCasesWhateverTheDefaultLocaleIs() {
    final Locale before = Locale.getDefault();
    Locale.setDefault(Locale.forLanguageTag("tr-TR"));
    try {
      // the Turkish default locale lower-cases I to a dotless i
      assertThat(one("apoc.text.clean('TITLE')")).isEqualTo("title");
    } finally {
      Locale.setDefault(before);
    }
  }

  @Test
  void compareCleanedComparesTheCleanedTexts() {
    assertThat(one("apoc.text.compareCleaned('a-b', 'A B')")).isEqualTo(true);
    assertThat(one("apoc.text.compareCleaned('ab', 'ac')")).isEqualTo(false);
    assertThat(one("apoc.text.compareCleaned(null, 'a')")).isEqualTo(false);
  }

  @Test
  void repeatWritesTheItemCountTimes() {
    assertThat(one("apoc.text.repeat('ab', 3)")).isEqualTo("ababab");
    assertThat(one("apoc.text.repeat('ab', 0)")).isEqualTo("");
    assertThat(one("apoc.text.repeat(null, 3)")).isNull();
    assertThatThrownBy(() -> one("apoc.text.repeat('ab', -1)")).isInstanceOf(RuntimeException.class);
    assertThatThrownBy(() -> one("apoc.text.repeat('ab', 2.5)")).isInstanceOf(RuntimeException.class);
    // a count is a few characters of query text and must not become a heap-sized string
    assertThatThrownBy(() -> one("apoc.text.repeat('abcdefghij', 2000000000)")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void swapCaseSwapsEveryLetter() {
    assertThat(one("apoc.text.swapCase('aBc 1')")).isEqualTo("AbC 1");
    assertThat(one("apoc.text.swapCase(null)")).isNull();
  }

  @Test
  void toUpperCaseIsAnUpperSnakeCaseAsApocComputesIt() {
    // APOC splits before every character that is not a lower-case letter or a digit, drops what is left of the others and joins with _
    assertThat(one("apoc.text.toUpperCase('hello world')")).isEqualTo("HELLO_WORLD");
    assertThat(one("apoc.text.toUpperCase('camelCase')")).isEqualTo("CAMEL_CASE");
    assertThat(one("apoc.text.toUpperCase('abc')")).isEqualTo("ABC");
    assertThat(one("apoc.text.toUpperCase('')")).isEqualTo("");
    assertThat(one("apoc.text.toUpperCase(null)")).isNull();
  }

  @Test
  void hexCharAtIsTheHexadecimalOfTheCharacterAtTheIndex() {
    assertThat(one("apoc.text.hexCharAt('A', 0)")).isEqualTo("0041");
    assertThat(one("apoc.text.hexCharAt('xA', 1)")).isEqualTo("0041");
    assertThat(one("apoc.text.hexCharAt('A', 5)")).isNull();
    assertThat(one("apoc.text.hexCharAt(null, 0)")).isNull();
  }

  @Test
  void indexesOfAnswersEveryOccurrence() {
    assertThat(one("apoc.text.indexesOf('hello hello', 'l')")).isEqualTo(List.of(2L, 3L, 8L, 9L));
    assertThat(one("apoc.text.indexesOf('hello hello', 'l', 4)")).isEqualTo(List.of(8L, 9L));
    assertThat(one("apoc.text.indexesOf('hello hello', 'l', 0, 4)")).isEqualTo(List.of(2L, 3L));
    assertThat(one("apoc.text.indexesOf('hello', 'z')")).isEqualTo(List.of());
    assertThat(one("apoc.text.indexesOf('hello', null)")).isEqualTo(List.of());
    assertThat(one("apoc.text.indexesOf(null, 'l')")).isNull();
    // an empty lookup is found at every position, and a bound past the end does not make the walk run on
    assertThat(one("apoc.text.indexesOf('ab', '', 0, 10)")).isEqualTo(List.of(0L, 1L, 2L));
  }

  @Test
  void regexGroupsAnswersTheGroupsOfEveryMatch() {
    assertThat(one("apoc.text.regexGroups('abc123 def45', '([a-z]+)([0-9]+)')"))
        .isEqualTo(List.of(List.of("abc123", "abc", "123"), List.of("def45", "def", "45")));
    assertThat(one("apoc.text.regexGroups('abc', '[0-9]+')")).isEqualTo(List.of());
    assertThat(one("apoc.text.regexGroups(null, 'a')")).isEqualTo(List.of());
    assertThat(one("apoc.text.regexGroups('a', null)")).isEqualTo(List.of());
    assertThatThrownBy(() -> one("apoc.text.regexGroups('a', '(')")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void regexGroupsByNameAnswersTheNamedGroupsOfEveryMatch() {
    assertThat(one("apoc.text.regexGroupsByName('abc123 def45', '(?<word>[a-z]+)(?<num>[0-9]+)')"))
        .isEqualTo(List.of(Map.of("group", "abc123", "matches", Map.of("word", "abc", "num", "123")),
            Map.of("group", "def45", "matches", Map.of("word", "def", "num", "45"))));
    assertThat(one("apoc.text.regexGroupsByName('x', '(?<n>[0-9]+)')")).isEqualTo(List.of());
    assertThat(one("apoc.text.regexGroupsByName(null, 'a')")).isEqualTo(List.of());
    assertThatThrownBy(() -> one("apoc.text.regexGroupsByName('a', '(?<n>')")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void containsSortedAndContainsAllSortedSearchASortedList() {
    assertThat(one("apoc.coll.containsSorted([1, 2, 3, 5], 3)")).isEqualTo(true);
    assertThat(one("apoc.coll.containsSorted([1, 2, 3, 5], 4)")).isEqualTo(false);
    assertThat(one("apoc.coll.containsSorted([], 4)")).isEqualTo(false);
    assertThat(one("apoc.coll.containsSorted(null, 4)")).isEqualTo(false);
    assertThat(one("apoc.coll.containsSorted([1, 2.5, 3], 2.5)")).isEqualTo(true);
    assertThat(one("apoc.coll.containsAllSorted([1, 2, 3, 5], [2, 5])")).isEqualTo(true);
    assertThat(one("apoc.coll.containsAllSorted([1, 2, 3, 5], [2, 4])")).isEqualTo(false);
    assertThat(one("apoc.coll.containsAllSorted([1, 2], [])")).isEqualTo(true);
    assertThat(one("apoc.coll.containsAllSorted(null, [1])")).isEqualTo(false);
    assertThat(one("apoc.coll.containsAllSorted([1], null)")).isEqualTo(false);
  }

  @Test
  void differentTellsWhetherEveryValueIsUnique() {
    assertThat(one("apoc.coll.different([1, 2, 3])")).isEqualTo(true);
    assertThat(one("apoc.coll.different([1, 2, 1])")).isEqualTo(false);
    assertThat(one("apoc.coll.different([1, 1.0])")).isEqualTo(false);
    assertThat(one("apoc.coll.different([])")).isEqualTo(true);
    assertThat(one("apoc.coll.different([[1], [1]])")).isEqualTo(false);
    assertThat(one("apoc.coll.different(null)")).isEqualTo(false);
  }

  @Test
  @SuppressWarnings("unchecked")
  void shuffleKeepsTheValues() {
    assertThat((List<Object>) one("apoc.coll.shuffle([1, 2, 3, 4, 5])")).containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L);
    assertThat(one("apoc.coll.shuffle([7])")).isEqualTo(List.of(7L));
    assertThat(one("apoc.coll.shuffle([])")).isEqualTo(List.of());
    assertThat(one("apoc.coll.shuffle(null)")).isEqualTo(List.of());
  }

  @Test
  @SuppressWarnings("unchecked")
  void randomItemAndRandomItemsPickFromTheList() {
    assertThat(one("apoc.coll.randomItem([1, 2, 3])")).isIn(1L, 2L, 3L);
    assertThat(one("apoc.coll.randomItem([4])")).isEqualTo(4L);
    assertThat(one("apoc.coll.randomItem([])")).isNull();
    assertThat(one("apoc.coll.randomItem(null)")).isNull();

    assertThat((List<Object>) one("apoc.coll.randomItems([1, 2, 3, 4], 2)")).hasSize(2).doesNotHaveDuplicates().isSubsetOf(1L, 2L, 3L, 4L);
    // without repick, asking for at least as many as there are answers them all
    assertThat((List<Object>) one("apoc.coll.randomItems([1, 2, 3], 10)")).containsExactlyInAnyOrder(1L, 2L, 3L);
    assertThat((List<Object>) one("apoc.coll.randomItems([1, 2], 5, true)")).hasSize(5).isSubsetOf(1L, 2L);
    assertThat(one("apoc.coll.randomItems([1, 2], 0)")).isEqualTo(List.of());
    assertThat(one("apoc.coll.randomItems([1, 2], -3)")).isEqualTo(List.of());
    assertThat(one("apoc.coll.randomItems([], 3)")).isEqualTo(List.of());
    assertThat(one("apoc.coll.randomItems(null, 3)")).isEqualTo(List.of());
    // a repeated pick is a count of a few characters that must not become a heap-sized list
    assertThatThrownBy(() -> one("apoc.coll.randomItems([1, 2], 2000000000, true)")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void zipToRowsAnswersOneRowPerValueOfTheFirstList() {
    assertThat(rows("CALL apoc.coll.zipToRows([1, 2, 3], ['a', 'b']) YIELD value RETURN value AS v"))
        .containsExactly(Arrays.asList(1L, "a"), Arrays.asList(2L, "b"), Arrays.asList(3L, null));
    assertThat(rows("CALL apoc.coll.zipToRows([], ['a']) YIELD value RETURN value AS v")).isEmpty();
    assertThat(rows("CALL apoc.coll.zipToRows([1], []) YIELD value RETURN value AS v")).containsExactly(Arrays.asList(1L, null));
  }

  @Test
  void splitCutsTheListAtTheValueAndDropsTheEmptyParts() {
    assertThat(rows("CALL apoc.coll.split([1, 2, 0, 3, 0, 0, 4], 0) YIELD value RETURN value AS v"))
        .containsExactly(List.of(1L, 2L), List.of(3L), List.of(4L));
    assertThat(rows("CALL apoc.coll.split([1, 2], 9) YIELD value RETURN value AS v")).containsExactly(List.of(1L, 2L));
    assertThat(rows("CALL apoc.coll.split([0], 0) YIELD value RETURN value AS v")).isEmpty();
    assertThat(rows("CALL apoc.coll.split([], 0) YIELD value RETURN value AS v")).isEmpty();
    assertThat(rows("CALL apoc.coll.split([1, 1.0, 2], 1) YIELD value RETURN value AS v")).containsExactly(List.of(2L));
  }

  @Test
  void elementsDeconstructsTheFirstTenValuesOfAList() {
    try (final ResultSet rs = database.query("opencypher", "CALL apoc.coll.elements(['a', 2, null, true]) YIELD _1, _2, _3, _4, _5, elements RETURN _1, _2, _3, _4, _5, elements")) {
      final Result row = rs.next();
      assertThat((Object) row.getProperty("_1")).isEqualTo("a");
      assertThat((Object) row.getProperty("_2")).isEqualTo(2L);
      assertThat((Object) row.getProperty("_3")).isNull();
      assertThat((Object) row.getProperty("_4")).isEqualTo(true);
      assertThat((Object) row.getProperty("_5")).isNull();
      assertThat((Object) row.getProperty("elements")).isEqualTo(4L);
      assertThat(rs.hasNext()).isFalse();
    }
    assertThat(rows("CALL apoc.coll.elements(range(1, 20)) YIELD elements, _10 RETURN [elements, _10] AS v")).containsExactly(List.of(10L, 10L));
    assertThat(rows("CALL apoc.coll.elements(range(1, 20), 2, 5) YIELD elements, _1, _2, _3 RETURN [elements, _1, _2, _3] AS v"))
        .containsExactly(Arrays.asList(2L, 6L, 7L, null));
    assertThat(rows("CALL apoc.coll.elements([1, 2], -1, 5) YIELD elements RETURN elements AS v")).containsExactly(0L);
  }

  @Test
  void containsSortedDoesNotTreatEveryComparatorTieAsMembership() {
    database.command("opencypher", "CREATE (:SortedT {n: 1}), (:SortedT {n: 2})").close();
    final String both = "MATCH (a:SortedT {n: 1}), (b:SortedT {n: 2}) ";
    // two different nodes tie under the sort order, but only the same node is held
    assertThat(rows(both + "RETURN apoc.coll.containsSorted([a], b) AS v")).containsExactly(false);
    assertThat(rows(both + "RETURN apoc.coll.containsSorted([a], a) AS v")).containsExactly(true);
    assertThat(rows(both + "RETURN apoc.coll.containsSorted([a, b], b) AS v")).containsExactly(true);
    assertThat(rows(both + "RETURN apoc.coll.containsAllSorted([a], [b]) AS v")).containsExactly(false);
    assertThat(rows(both + "RETURN apoc.coll.containsAllSorted([a, b], [b, a]) AS v")).containsExactly(true);
  }

  @Test
  void theRegexMatchCapIsTheOneOfTheDatabase() {
    final long before = database.getConfiguration().getValueAsLong(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 5);
    try {
      assertThatThrownBy(() -> one("apoc.text.regexGroups('aaaaaaaaaa', 'a')")).isInstanceOf(RuntimeException.class);
      assertThatThrownBy(() -> one("apoc.text.regexGroupsByName('aaaaaaaaaa', '(?<x>a)')")).isInstanceOf(RuntimeException.class);
      assertThat(one("apoc.text.regexGroups('aaa', 'a')")).isEqualTo(List.of(List.of("a"), List.of("a"), List.of("a")));
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, before);
    }
  }

  @Test
  void hexCharAtRefusesANonStringText() {
    assertThatThrownBy(() -> one("apoc.text.hexCharAt(123, 0)")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void indexesOfCountsCharactersAndFindsEveryOccurrenceInTextOutsideLatin1() {
    assertThat(one("apoc.text.indexesOf('\uD83D\uDE00a\uD83D\uDE00a', 'a')")).isEqualTo(List.of(1L, 3L));
    assertThat(one("apoc.text.indexesOf('\uD83D\uDE00a\uD83D\uDE00a', '\uD83D\uDE00')")).isEqualTo(List.of(0L, 2L));
    assertThat(one("apoc.text.indexesOf('\uD83D\uDE00a\uD83D\uDE00a', 'a', 2)")).isEqualTo(List.of(3L));
    // overlapping matches are all found
    assertThat(one("apoc.text.indexesOf('aaa', 'aa')")).isEqualTo(List.of(0L, 1L));
  }

  @Test
  void regexGroupsByNameTakesTheGroupNamesFromThePattern() {
    // the text between brackets is a character class, not a group declaration
    assertThat(one("apoc.text.regexGroupsByName('<', '[(?<k>]')")).isEqualTo(List.of(Map.of("group", "<", "matches", Map.of())));
    assertThat(one("apoc.text.regexGroupsByName('ab', '(?<=a)(?<k>b)')")).isEqualTo(List.of(Map.of("group", "b", "matches", Map.of("k", "b"))));
  }

  private Object one(final String expression) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v")) {
      return rs.next().getProperty("v");
    }
  }

  private List<Object> rows(final String statement) {
    try (final ResultSet rs = database.query("opencypher", statement)) {
      return rs.stream().map(row -> (Object) row.getProperty("v")).toList();
    }
  }
}
