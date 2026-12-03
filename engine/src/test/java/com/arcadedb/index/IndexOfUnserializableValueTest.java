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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The record serializer stores null for a list element or a map value it cannot store (a StringBuilder, an Optional) and drops a
 * map entry whose key it cannot store. An index over the collection must hold what the record holds after a reload, otherwise
 * CHECK DATABASE reports stale entries and a lookup finds a record by a value it does not have.
 */
class IndexOfUnserializableValueTest extends TestHelper {
  private long staleOrDangling() {
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final var result = rs.next();
      return ((Number) result.getProperty("totalErrors")).longValue();
    }
  }

  @Test
  void aListElementTheSerializerCannotStoreIsNotIndexed() {
    database.transaction(() -> database.getSchema().createDocumentType("ByItem").createProperty("tags", Type.LIST));
    database.command("sql", "CREATE INDEX ON ByItem (tags BY ITEM) NOTUNIQUE").close();

    database.transaction(() -> database.newDocument("ByItem").set("tags", List.of("a", new StringBuilder("sb"), Optional.of("o"))).save());

    assertThat(staleOrDangling()).isZero();
    database.transaction(() -> {
      final MutableDocument reloaded = database.query("sql", "SELECT FROM ByItem").next().getRecord().get().asDocument().modify();
      reloaded.set("tags", List.of("a", new StringBuilder("x"), "b")).save();
    });
    assertThat(staleOrDangling()).isZero();
    database.transaction(() -> database.command("sql", "DELETE FROM ByItem").close());
    assertThat(staleOrDangling()).isZero();
  }

  @Test
  void aMapKeyOrValueTheSerializerCannotStoreIsNotIndexed() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("ByKey").createProperty("m", Type.MAP);
      database.getSchema().createDocumentType("ByValue").createProperty("m", Type.MAP);
    });
    database.command("sql", "CREATE INDEX ON ByKey (m BY KEY) NOTUNIQUE").close();
    database.command("sql", "CREATE INDEX ON ByValue (m BY VALUE) NOTUNIQUE").close();

    final Map<Object, Object> keys = new LinkedHashMap<>();
    keys.put("k", 1);
    keys.put(new StringBuilder("sb"), 2);
    final Map<Object, Object> values = new LinkedHashMap<>();
    values.put("k", 1);
    values.put("other", new StringBuilder("sb"));
    values.put(new StringBuilder("key"), 3);

    database.transaction(() -> {
      database.newDocument("ByKey").set("m", keys).save();
      database.newDocument("ByValue").set("m", values).save();
    });

    assertThat(staleOrDangling()).isZero();
  }
}
