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
import com.arcadedb.database.MutableDocument;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link ResultInternal}.
 */
class ResultInternalTest {

  /**
   * Regression test for issue #4398: after removeProperty empties content of a specific key,
   * getProperty must not fall through to the backing element and resurface the original value.
   */
  @Test
  void getPropertyAfterRemoveDoesNotFallThroughToElement() throws Exception {
    TestHelper.executeInNewDatabase(database -> {
      database.getSchema().createDocumentType("Person");
      final var doc = database.newDocument("Person");
      doc.set("name", "Alice");

      final ResultInternal result = new ResultInternal();
      result.setElement(doc);
      // Override in content layer
      result.setProperty("name", "Bob");
      assertThat(result.<String>getProperty("name")).isEqualTo("Bob");

      // After removal, the element value must NOT resurface
      result.removeProperty("name");
      assertThat(result.<String>getProperty("name")).isNull();
    });
  }

  /**
   * When content holds the key, its value shadows the element even when another key is also present.
   */
  @Test
  void getPropertyUsesContentWhenKeyPresent() throws Exception {
    TestHelper.executeInNewDatabase(database -> {
      database.getSchema().createDocumentType("Item");
      final var doc = database.newDocument("Item");
      doc.set("color", "red");

      final ResultInternal result = new ResultInternal();
      result.setElement(doc);
      result.setProperty("color", "blue");
      result.setProperty("extra", "value"); // another key keeps content non-empty

      assertThat(result.<String>getProperty("color")).isEqualTo("blue");
    });
  }

  /**
   * A key absent from content still falls through to the backing element correctly.
   */
  @Test
  void getPropertyFallsThroughToElementWhenContentDoesNotContainKey() throws Exception {
    TestHelper.executeInNewDatabase(database -> {
      database.getSchema().createDocumentType("Widget");
      final var doc = database.newDocument("Widget");
      doc.set("size", "large");

      final ResultInternal result = new ResultInternal();
      result.setElement(doc);
      // content is empty - no setProperty call

      assertThat(result.<String>getProperty("size")).isEqualTo("large");
    });
  }

  /**
   * Regression: with other keys present in content, accessing a removed key must return null,
   * not the element value (the original isEmpty-guard bug allowed fall-through here).
   */
  @Test
  void getPropertyDoesNotFallThroughWhenContentHasOtherKeys() throws Exception {
    TestHelper.executeInNewDatabase(database -> {
      database.getSchema().createDocumentType("Node");
      final var doc = database.newDocument("Node");
      doc.set("label", "original");

      final ResultInternal result = new ResultInternal();
      result.setElement(doc);
      result.setProperty("label", "overridden");
      result.setProperty("unrelated", 42); // keeps content non-empty after removal

      result.removeProperty("label");

      // With the old isEmpty guard, "label" would return "original" because
      // content is still non-empty (contains "unrelated"). The fix uses containsKey.
      assertThat(result.<String>getProperty("label")).isNull();
    });
  }

  /**
   * Issue #12340: {@link Result#listsProperty(String)} is the column test {@code getPropertyNames().contains(name)} without the
   * name set, so it must give the same answer for every shape of row: content only, element only, content over an element, a
   * removed property, a column a projection excluded, and a subclass that lists its names its own way.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ListsProperty extends TestHelper {

    private static final List<String> NAMES = List.of("a", "b", "name", "n", "missing", "@rid");

    private static void assertAgreesWithTheNameSet(final Result row) {
      final Set<String> names = row.getPropertyNames();
      for (final String name : NAMES)
        assertThat(row.listsProperty(name)).as("%s in %s", name, names).isEqualTo(names.contains(name));
    }

    private MutableDocument document() {
      database.getSchema().getOrCreateDocumentType("Doc");
      return database.newDocument("Doc").set("name", "x").set("b", 2);
    }

    // Regression: #12340
    @Test
    void contentOnlyRow() {
      final ResultInternal row = new ResultInternal();
      row.setProperty("a", 1);
      row.setProperty("n", null);
      assertThat(row.listsProperty("a")).isTrue();
      assertThat(row.listsProperty("n")).isTrue();
      assertThat(row.listsProperty("missing")).isFalse();
      assertAgreesWithTheNameSet(row);

      row.removeProperty("a");
      assertThat(row.listsProperty("a")).isFalse();
      assertAgreesWithTheNameSet(row);

      row.setProperty("a", 3);
      assertThat(row.listsProperty("a")).isTrue();
      assertAgreesWithTheNameSet(row);
    }

    // Regression: #12340
    @Test
    void elementRows() {
      database.transaction(() -> {
        final MutableDocument doc = document();

        final ResultInternal elementOnly = new ResultInternal(doc);
        assertThat(elementOnly.listsProperty("name")).isTrue();
        assertAgreesWithTheNameSet(elementOnly);

        elementOnly.removeProperty("name");
        assertThat(elementOnly.listsProperty("name")).isFalse();
        assertAgreesWithTheNameSet(elementOnly);

        // content over an element: the element is not listed once there is content, although hasProperty() answers for it
        final ResultInternal projected = new ResultInternal().setElement(doc);
        projected.setProperty("n", doc);
        assertThat(projected.hasProperty("b")).isTrue();
        assertThat(projected.listsProperty("b")).isFalse();
        assertAgreesWithTheNameSet(projected);

        final ResultInternal excluded = new ResultInternal(doc);
        excluded.setProjectionExcludes(Set.of("b"));
        assertThat(excluded.listsProperty("b")).isFalse();
        assertAgreesWithTheNameSet(excluded);
      });
    }

    // Regression: #12340
    @Test
    void subclassesAndWrappersAnswerWhatTheirNameSetSays() {
      database.transaction(() -> {
        final MutableDocument doc = document();
        final UpdatableResult updatable = new UpdatableResult(doc);
        updatable.setProperty("a", 1);
        assertAgreesWithTheNameSet(updatable);
        assertAgreesWithTheNameSet(new EmptyResult());
      });
    }
  }
}
