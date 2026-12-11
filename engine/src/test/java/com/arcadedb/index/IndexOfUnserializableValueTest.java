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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryTypes;
import org.junit.jupiter.api.Test;

import java.time.DayOfWeek;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The record serializer stores null for a list element or a map value it cannot store (a StringBuilder, an Optional) and drops a
 * map entry whose key it cannot store. An index over the collection must hold what the record holds after a reload, otherwise
 * CHECK DATABASE reports stale entries and a lookup finds a record by a value it does not have (issue #14855).
 */
class IndexOfUnserializableValueTest extends TestHelper {
  private long checkDatabaseErrors() {
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      return ((Number) rs.next().getProperty("totalErrors")).longValue();
    }
  }

  private Index indexOf(final String typeName) {
    return database.getSchema().getType(typeName).getAllIndexes(false).iterator().next();
  }

  private long lookup(final String typeName, final Object key) {
    final IndexCursor cursor = indexOf(typeName).get(new Object[] { key });
    long count = 0;
    while (cursor.hasNext()) {
      cursor.next();
      ++count;
    }
    return count;
  }

  private Document onlyRecord(final String typeName) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + typeName)) {
      return rs.next().getRecord().get().asDocument(true);
    }
  }

  @Test
  void aListElementTheSerializerCannotStoreIsNotIndexed() {
    database.transaction(() -> database.getSchema().createDocumentType("ByItem").createProperty("tags", Type.LIST));
    database.command("sql", "CREATE INDEX ON ByItem (tags BY ITEM) NOTUNIQUE").close();

    // A Character and an enum constant ARE stored (as their text): the check must not drop them with the unstorable elements
    database.transaction(() -> database.newDocument("ByItem")
        .set("tags", List.of("a", new StringBuilder("sb"), Optional.of("o"), 'c', DayOfWeek.MONDAY)).save());

    assertThat(checkDatabaseErrors()).isZero();
    database.transaction(() -> {
      assertThat(onlyRecord("ByItem").getList("tags")).containsExactly("a", null, null, "c", "MONDAY");
      assertThat(lookup("ByItem", "a")).isEqualTo(1);
      assertThat(lookup("ByItem", "c")).isEqualTo(1);
      assertThat(lookup("ByItem", "MONDAY")).isEqualTo(1);
      assertThat(lookup("ByItem", "sb")).isZero();
    });

    database.transaction(() -> {
      final MutableDocument reloaded = onlyRecord("ByItem").modify();
      reloaded.set("tags", List.of("a", new StringBuilder("x"), "b")).save();
    });
    assertThat(checkDatabaseErrors()).isZero();
    database.transaction(() -> {
      assertThat(onlyRecord("ByItem").getList("tags")).containsExactly("a", null, "b");
      assertThat(lookup("ByItem", "b")).isEqualTo(1);
      assertThat(lookup("ByItem", "c")).isZero();
      assertThat(lookup("ByItem", "x")).isZero();
    });

    database.transaction(() -> database.command("sql", "DELETE FROM ByItem").close());
    assertThat(checkDatabaseErrors()).isZero();
    database.transaction(() -> assertThat(lookup("ByItem", "a")).isZero());
  }

  @Test
  void aMapKeyTheSerializerCannotStoreIsNotIndexed() {
    database.transaction(() -> database.getSchema().createDocumentType("ByKey").createProperty("m", Type.MAP));
    database.command("sql", "CREATE INDEX ON ByKey (m BY KEY) NOTUNIQUE").close();

    final Map<Object, Object> keys = new LinkedHashMap<>();
    keys.put("k", 1);
    keys.put(new StringBuilder("sb"), 2);
    database.transaction(() -> database.newDocument("ByKey").set("m", keys).save());

    assertThat(checkDatabaseErrors()).isZero();
    database.transaction(() -> {
      assertThat(onlyRecord("ByKey").getMap("m")).containsOnlyKeys("k");
      assertThat(lookup("ByKey", "k")).isEqualTo(1);
      assertThat(lookup("ByKey", "sb")).isZero();
    });

    final Map<Object, Object> updated = new LinkedHashMap<>();
    updated.put("j", 1);
    updated.put(new StringBuilder("other"), 2);
    database.transaction(() -> onlyRecord("ByKey").modify().set("m", updated).save());
    assertThat(checkDatabaseErrors()).isZero();
    database.transaction(() -> {
      assertThat(lookup("ByKey", "j")).isEqualTo(1);
      assertThat(lookup("ByKey", "k")).isZero();
      assertThat(lookup("ByKey", "other")).isZero();
    });

    database.transaction(() -> database.command("sql", "DELETE FROM ByKey").close());
    assertThat(checkDatabaseErrors()).isZero();
    database.transaction(() -> assertThat(lookup("ByKey", "j")).isZero());
  }

  @Test
  void aMapValueTheSerializerCannotStoreIsNotIndexed() {
    database.transaction(() -> database.getSchema().createDocumentType("ByValue").createProperty("m", Type.MAP));
    database.command("sql", "CREATE INDEX ON ByValue (m BY VALUE) NOTUNIQUE").close();

    final Map<Object, Object> values = new LinkedHashMap<>();
    values.put("k", "v");
    values.put("other", new StringBuilder("sb"));
    // the serializer drops the whole entry of an unstorable key, its storable value with it
    values.put(new StringBuilder("key"), "dropped");
    values.put("ch", 'c');
    database.transaction(() -> database.newDocument("ByValue").set("m", values).save());

    assertThat(checkDatabaseErrors()).isZero();
    database.transaction(() -> {
      final Map<String, Object> stored = onlyRecord("ByValue").getMap("m");
      assertThat(stored).containsOnlyKeys("k", "other", "ch");
      assertThat(stored.get("other")).isNull();
      assertThat(lookup("ByValue", "v")).isEqualTo(1);
      assertThat(lookup("ByValue", "c")).isEqualTo(1);
      assertThat(lookup("ByValue", "sb")).isZero();
      assertThat(lookup("ByValue", "dropped")).isZero();
    });

    final Map<Object, Object> updated = new LinkedHashMap<>();
    updated.put("k", new StringBuilder("v2"));
    updated.put("n", "w");
    database.transaction(() -> onlyRecord("ByValue").modify().set("m", updated).save());
    assertThat(checkDatabaseErrors()).isZero();
    database.transaction(() -> {
      assertThat(lookup("ByValue", "w")).isEqualTo(1);
      assertThat(lookup("ByValue", "v")).isZero();
      assertThat(lookup("ByValue", "v2")).isZero();
    });

    database.transaction(() -> database.command("sql", "DELETE FROM ByValue").close());
    assertThat(checkDatabaseErrors()).isZero();
    database.transaction(() -> assertThat(lookup("ByValue", "w")).isZero());
  }

  @Test
  void theValueOfANullKeyStaysIndexed() {
    database.transaction(() -> database.getSchema().createDocumentType("NullKey").createProperty("m", Type.MAP));
    database.command("sql", "CREATE INDEX ON NullKey (m BY VALUE) NOTUNIQUE").close();

    // a null key is stored (the serializer writes it as a null), so the index keeps its value
    final Map<Object, Object> values = new LinkedHashMap<>();
    values.put(null, "nv");
    values.put("k", "v");
    database.transaction(() -> database.newDocument("NullKey").set("m", values).save());

    assertThat(checkDatabaseErrors()).isZero();
    database.transaction(() -> {
      assertThat(onlyRecord("NullKey").getMap("m")).containsEntry(null, "nv");
      assertThat(lookup("NullKey", "nv")).isEqualTo(1);
    });
  }

  @Test
  void aNestedPathEndingOnAnUnstorableValueIsNotIndexed() {
    database.transaction(() -> database.getSchema().createDocumentType("ByPath").createProperty("items", Type.LIST));
    database.command("sql", "CREATE INDEX ON ByPath (`items.name` BY ITEM) NOTUNIQUE").close();

    final List<Object> items = new ArrayList<>();
    items.add(Map.of("name", "n1"));
    items.add(Map.of("name", new StringBuilder("sb")));
    database.transaction(() -> database.newDocument("ByPath").set("items", items).save());

    assertThat(checkDatabaseErrors()).isZero();
    database.transaction(() -> {
      assertThat(lookup("ByPath", "n1")).isEqualTo(1);
      assertThat(lookup("ByPath", "sb")).isZero();
    });
  }

  @Test
  void isStorableAgreesWithTheSerializerClassification() {
    for (final Object value : Arrays.asList(null, "s", 1, 2L, 3.0d, 4.0f, (short) 5, (byte) 6, new RID(1, 2), 'c', DayOfWeek.MONDAY,
        List.of(1), Map.of("a", 1), new byte[] { 1 }, true))
      assertThat(BinaryTypes.isStorable(value)).as("%s", value).isTrue();

    for (final Object value : List.of(new StringBuilder("sb"), Optional.of("o"), new Object()))
      assertThat(BinaryTypes.isStorable(value)).as("%s", value).isFalse();
  }
}
