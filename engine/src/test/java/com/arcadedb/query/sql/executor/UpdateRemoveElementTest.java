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
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for {@code UPDATE ... REMOVE} of an element of a collection: maps in a list are removed by filter,
 * position or equal value, and a list removed from itself empties it.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class UpdateRemoveElementTest {
  /**
   * Regression test for #12085: {@code UPDATE ... REMOVE list = <map>} removed the KEYS of the map from the list instead of the
   * map itself, so the documented {@code UPDATE Account REMOVE addresses = addresses[city = 'Rome']} removed nothing from a list
   * of maps or of embedded documents and worked only for a list of links. A map to remove is now one element of a list or a set,
   * equal by content, while {@code REMOVE mapProperty = 'key'} keeps removing a key.
   */
  @Nested
  class RemoveMapElement extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE Account");
        database.command("sql", "CREATE DOCUMENT TYPE Address");
      });
    }

    // Regression: #12085
    @Test
    void listOfMapsRemoveByFilter() {
      insert("maps", "[{'city':'Rome'},{'city':'Paris'}]");
      assertThat(update("UPDATE Account REMOVE addresses = addresses[city = 'Rome'] WHERE name = 'maps'")).isEqualTo(1L);
      assertThat(cities("maps")).containsExactly("Paris");
    }

    // Regression: #12085
    @Test
    void listOfMapsRemoveByPosition() {
      insert("maps", "[{'city':'Rome'},{'city':'Paris'}]");
      update("UPDATE Account REMOVE addresses = addresses[0] WHERE name = 'maps'");
      assertThat(cities("maps")).containsExactly("Paris");
    }

    // Regression: #12085
    @Test
    void listOfMapsRemoveByEqualMapLiteral() {
      insert("maps", "[{'city':'Rome'},{'city':'Paris'}]");
      // a map that is not equal to an element, by one more entry, removes nothing
      update("UPDATE Account REMOVE addresses = {'city':'Rome','zip':1} WHERE name = 'maps'");
      assertThat(cities("maps")).containsExactly("Rome", "Paris");

      update("UPDATE Account REMOVE addresses = {'city':'Rome'} WHERE name = 'maps'");
      assertThat(cities("maps")).containsExactly("Paris");
    }

    // Regression: #12085
    @Test
    void equalMapRemovesFirstOccurrenceFilterRemovesEveryMatch() {
      insert("one", "[{'city':'Rome'},{'city':'Paris'},{'city':'Rome'}]");
      insert("all", "[{'city':'Rome'},{'city':'Paris'},{'city':'Rome'}]");

      // REMOVE x = <value> removes the first occurrence, as for a scalar
      update("UPDATE Account REMOVE addresses = {'city':'Rome'} WHERE name = 'one'");
      assertThat(cities("one")).containsExactly("Paris", "Rome");

      // the filter answers both Rome maps, and both are removed
      update("UPDATE Account REMOVE addresses = addresses[city = 'Rome'] WHERE name = 'all'");
      assertThat(cities("all")).containsExactly("Paris");
    }

    // Regression: #12085
    @Test
    void mapIsNotReadAsItsKeys() {
      insert("strings", "['city','Rome']");
      update("UPDATE Account REMOVE addresses = {'city':'Rome'} WHERE name = 'strings'");
      assertThat(addresses("strings")).containsExactly("city", "Rome");
    }

    // Regression: #12085
    @Test
    void listOfEmbeddedDocumentsRemoveByFilterAndPosition() {
      for (final String name : List.of("filter", "position"))
        database.transaction(() -> {
          final MutableDocument account = database.newDocument("Account").set("name", name).set("addresses", new ArrayList<>());
          account.newEmbeddedDocument("Address", "addresses").set("city", "Rome");
          account.newEmbeddedDocument("Address", "addresses").set("city", "Paris");
          account.save();
        });
      assertThat(addresses("filter")).hasSize(2).allMatch(EmbeddedDocument.class::isInstance);

      update("UPDATE Account REMOVE addresses = addresses[city = 'Rome'] WHERE name = 'filter'");
      update("UPDATE Account REMOVE addresses = addresses[0] WHERE name = 'position'");

      assertThat(cities("filter")).containsExactly("Paris");
      assertThat(cities("position")).containsExactly("Paris");
      assertThat(addresses("filter")).allMatch(EmbeddedDocument.class::isInstance);
    }

    // Regression: #12085
    /** The {@code {'@type':'Address', ...}} literal of the issue: SQL stores it in a list as a map that carries the type key. */
    @Test
    void listOfTypedMapLiteralsRemoveByFilter() {
      insert("typed", "[{'@type':'Address','city':'Rome'},{'@type':'Address','city':'Paris'}]");
      update("UPDATE Account REMOVE addresses = addresses[city = 'Rome'] WHERE name = 'typed'");
      assertThat(cities("typed")).containsExactly("Paris");
    }

    // Regression: #12085
    @Test
    void listOfLinksUnchanged() {
      final RID[] rids = new RID[2];
      database.transaction(() -> {
        rids[0] = database.newDocument("Address").set("city", "Rome").save().getIdentity();
        rids[1] = database.newDocument("Address").set("city", "Paris").save().getIdentity();
      });
      insert("links", "[" + rids[0] + "," + rids[1] + "]");

      update("UPDATE Account REMOVE addresses = addresses[city = 'Rome'] WHERE name = 'links'");
      assertThat(addresses("links")).containsExactly(rids[1]);
    }

    // Regression: #12085
    @Test
    void listOfStringsUnchanged() {
      insert("strings", "['Rome','Paris','Rome']");
      update("UPDATE Account REMOVE addresses = addresses[0] WHERE name = 'strings'");
      assertThat(addresses("strings")).containsExactly("Paris", "Rome");
    }

    // Regression: #12085
    @Test
    void mapPropertyStillRemovesKey() {
      database.transaction(() -> database.command("sql", "INSERT INTO Account SET name = 'map', m = {'k':1,'j':2}"));
      update("UPDATE Account REMOVE m = 'k' WHERE name = 'map'");
      reopenDatabase();
      final Map<String, Object> m = database.query("sql", "SELECT m FROM Account WHERE name = 'map'").next().getProperty("m");
      assertThat(m).containsOnlyKeys("j");
    }

    // Regression: #12085
    @Test
    void removeAndRemoveAllMethodsTakeAMapAsOneElement() {
      assertThat(value("SELECT [{'a':1},{'b':2},{'a':1}].remove({'a':1}) AS v")).isEqualTo(List.of(Map.of("b", 2), Map.of("a", 1)));
      assertThat(value("SELECT [{'a':1},{'b':2},{'a':1}].removeAll({'a':1}) AS v")).isEqualTo(List.of(Map.of("b", 2)));
      assertThat(value("SELECT ['a','b'].remove({'a':1}) AS v")).isEqualTo(List.of("a", "b"));
    }

    // Regression: #12085
    @Test
    void setOfMaps() {
      final Set<Object> set = new LinkedHashSet<>(List.of(Map.of("city", "Rome"), Map.of("city", "Paris")));
      MultiValue.remove(set, Map.of("city", "Rome"), false);
      assertThat(set).containsExactly(Map.of("city", "Paris"));

      final Set<Object> filtered = new LinkedHashSet<>(List.of(Map.of("city", "Rome"), Map.of("city", "Paris")));
      MultiValue.remove(filtered, List.of(Map.of("city", "Paris")), false);
      assertThat(filtered).containsExactly(Map.of("city", "Rome"));
    }

    private void insert(final String name, final String addresses) {
      database.transaction(() -> database.command("sql", "INSERT INTO Account SET name = ?, addresses = " + addresses, name));
    }

    private long update(final String sql) {
      final long[] count = new long[1];
      database.transaction(() -> count[0] = database.command("sql", sql).next().<Long>getProperty("count"));
      return count[0];
    }

    private Object value(final String sql) {
      return database.query("sql", sql).next().getProperty("v");
    }

    /** Reads the stored list from the record after a reopen, so a removal that was not persisted shows up. */
    private List<Object> addresses(final String name) {
      reopenDatabase();
      final List<Object> list = database.query("sql", "SELECT FROM Account WHERE name = ?", name).next().toElement()
          .getList("addresses");
      final List<Object> result = new ArrayList<>(list.size());
      for (final Object element : list)
        result.add(element instanceof Identifiable identifiable && !(element instanceof EmbeddedDocument) ?
            identifiable.getIdentity() :
            element);
      return result;
    }

    private List<String> cities(final String name) {
      final List<String> result = new ArrayList<>();
      for (final Object element : addresses(name))
        result.add(element instanceof Document document ? document.getString("city") : (String) ((Map<?, ?>) element).get("city"));
      return result;
    }
  }

  /**
   * Regression test for #12794: {@code UPDATE ... REMOVE list = <the same list>} iterated the collection it was removing from, so
   * a 2-element list lost only its first element and a longer one failed with a ConcurrentModificationException. It now gives the
   * same answer as a copy of the list on the right side.
   */
  @Nested
  class RemoveListFromItself extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("sql", "CREATE DOCUMENT TYPE D"));
    }

    // Regression: #12794
    @Test
    void removeSelfTwoElements() {
      assertThat(removeAndRead("['a', 'b']", "tags")).isEmpty();
    }

    // Regression: #12794
    @Test
    void removeSelfThreeElements() {
      assertThat(removeAndRead("['a', 'b', 'c']", "tags")).isEmpty();
    }

    // Regression: #12794
    @Test
    void removeSelfFiveElements() {
      assertThat(removeAndRead("['a', 'b', 'c', 'd', 'e']", "tags")).isEmpty();
    }

    // Regression: #12794
    @Test
    void removeCurrentTags() {
      assertThat(removeAndRead("['a', 'b', 'c']", "$current.tags")).isEmpty();
    }

    // Regression: #12794
    @Test
    void removeAsList() {
      assertThat(removeAndRead("['a', 'b', 'c']", "tags.asList()")).isEmpty();
    }

    // Regression: #12794
    @Test
    void duplicatesMatchACopy() {
      // a copy of the list removes one occurrence per element on the right side, so every duplicate goes too
      final List<Object> copy = removeAndRead("['a', 'a', 'b']", "[tags[0], tags[1], tags[2]]");
      final List<Object> self = removeAndRead("['a', 'a', 'b']", "tags");
      assertThat(self).isEqualTo(copy);
      assertThat(self).isEmpty();
    }

    // Regression: #12794
    @Test
    void multiValueRemoveSameObject() {
      final List<Object> list = new ArrayList<>(List.of("a", "b", "c", "a"));
      MultiValue.remove(list, list, false);
      assertThat(list).isEmpty();
    }

    private List<Object> removeAndRead(final String tags, final String right) {
      final AtomicReference<List<Object>> result = new AtomicReference<>();
      database.transaction(() -> {
        database.command("sql", "DELETE FROM D");
        database.command("sql", "INSERT INTO D SET id = 0, tags = " + tags);
        try (final ResultSet rs = database.command("sql", "UPDATE D REMOVE tags = " + right + " WHERE id = 0")) {
          assertThat(rs.next().<Long>getProperty("count")).isEqualTo(1L);
        }
        try (final ResultSet rs = database.query("sql", "SELECT tags FROM D WHERE id = 0")) {
          result.set(rs.next().getProperty("tags"));
        }
      });
      return result.get();
    }
  }

  /**
   * Issue #12914: {@code UPDATE ... REMOVE l[a..b]} on a LIST reported the record updated and removed nothing (the range start was
   * handed to {@code List.remove(Object)}, which looked for an element EQUAL to it), and {@code REMOVE l[9]} past the end or
   * {@code REMOVE l[-1]} answered an IndexOutOfBoundsException. A REMOVE takes out what the same selector reads: a range the
   * elements {@code l[a..b]} reads (end exclusive, {@code ...} inclusive), and an index outside the list, negative included,
   * reads null, so it selects nothing and removes nothing. The same index named twice is one element, removed once.
   */
  @Nested
  class RemoveListIndex extends TestHelper {
    private static final String       TYPE     = "Doc12914";
    private static final List<Object> ORIGINAL = List.of(10, 20, 30, 40);

    static Stream<Arguments> removals() {
      return Stream.of( //
          Arguments.of("l[0..1]", List.of(20, 30, 40)), //
          Arguments.of("l[1..3]", List.of(10, 40)), //
          Arguments.of("l[1...2]", List.of(10, 40)), //
          Arguments.of("l[2..9]", List.of(10, 20)), //
          Arguments.of("l[0..4]", List.of()), //
          Arguments.of("l[3..3]", ORIGINAL), //
          Arguments.of("l[5..7]", ORIGINAL), //
          Arguments.of("l[-3..2]", List.of(30, 40)), //
          Arguments.of("l[0]", List.of(20, 30, 40)), //
          Arguments.of("l[3]", List.of(10, 20, 30)), //
          Arguments.of("l[0,2]", List.of(20, 40)), //
          Arguments.of("l[4]", ORIGINAL), //
          Arguments.of("l[9]", ORIGINAL), //
          Arguments.of("l[-1]", ORIGINAL), //
          Arguments.of("l[0,9]", List.of(20, 30, 40)), //
          // the same index twice names one element: it used to remove the element at that index and then its successor
          Arguments.of("l[1,1]", List.of(10, 30, 40)), //
          Arguments.of("l[-1,1]", List.of(10, 30, 40)));
    }

    // Regression: #12914
    @ParameterizedTest(name = "REMOVE {0}")
    @MethodSource("removals")
    void removeTakesOutWhatTheSelectorReads(final String selector, final List<Object> expected) {
      database.getSchema().createDocumentType(TYPE);
      final RID[] rid = new RID[1];
      database.transaction(() -> rid[0] = database.newDocument(TYPE).set("l", new ArrayList<>(ORIGINAL)).save().getIdentity());

      // what the read form selects is what the REMOVE takes out
      final List<Object> selected = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT " + selector + " AS r FROM " + rid[0])) {
        final Object read = rs.next().getProperty("r");
        if (read instanceof Collection<?> items)
          selected.addAll(items);
        else if (read != null)
          selected.add(read);
      }
      // by value, which is exact only because the elements of ORIGINAL are distinct
      final List<Object> remaining = new ArrayList<>(ORIGINAL);
      remaining.removeAll(selected);
      assertThat(remaining).as("SELECT %s", selector).containsExactlyElementsOf(expected);

      database.transaction(() -> database.command("sql", "UPDATE " + rid[0] + " REMOVE " + selector).close());

      assertThat((List<Object>) database.lookupByRID(rid[0], true).asDocument().get("l")).as("REMOVE %s", selector)
          .containsExactlyElementsOf(expected);
    }

    // Regression: #12914
    /**
     * The same rule for a write: a negative index selects nothing, so {@code SET l[-1] = v} writes nothing instead of answering an
     * IndexOutOfBoundsException, while an index past the end keeps growing the list up to it, as it always did.
     */
    @ParameterizedTest(name = "SET {0}")
    @MethodSource("sets")
    void setOutsideTheListIsNotAnError(final String assignment, final List<Object> expected) {
      database.getSchema().createDocumentType(TYPE);
      final RID[] rid = new RID[1];
      database.transaction(() -> rid[0] = database.newDocument(TYPE).set("l", new ArrayList<>(ORIGINAL)).save().getIdentity());

      database.transaction(() -> database.command("sql", "UPDATE " + rid[0] + " SET " + assignment).close());

      assertThat((List<Object>) database.lookupByRID(rid[0], true).asDocument().get("l")).as("SET %s", assignment)
          .containsExactlyElementsOf(expected);
    }

    static Stream<Arguments> sets() {
      return Stream.of( //
          Arguments.of("l[5] = 1", Arrays.asList(10, 20, 30, 40, null, 1)), //
          Arguments.of("l[-1] = 1", ORIGINAL));
    }
  }
}
