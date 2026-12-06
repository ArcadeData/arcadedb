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
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A lookup by a key with a fraction finds nothing on an integral property, as the SQL predicate does: the key used to be truncated
 * to the type of the property (5.9 read as 5) and the lookup answered the records of 5. A whole number given as a floating point or a
 * decimal is still the key it names.
 */
class LookupByKeyFractionalProbeTest extends TestHelper {
  private static int count(final IndexCursor cursor) {
    int count = 0;
    while (cursor.hasNext()) {
      cursor.next();
      ++count;
    }
    return count;
  }

  @ParameterizedTest
  @CsvSource({ "INTEGER,false", "INTEGER,true", "LONG,false", "LONG,true", "SHORT,false", "BYTE,false" })
  void aFractionIsNoKeyOfAnIntegralProperty(final String typeName, final boolean unique) {
    final String name = "T" + typeName + unique;
    database.getSchema().createDocumentType(name).createProperty("k", Type.valueOf(typeName));
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, unique, name, "k");
    database.transaction(() -> database.newDocument(name).set("k", 5).save());

    for (final Object fraction : new Object[] { 5.5d, 5.9f, new BigDecimal("5.5"), 4.9999d }) {
      assertThat(count(database.lookupByKey(name, "k", fraction))).as("lookupByKey with %s", fraction).isZero();
      assertThat(count(database.getSchema().getType(name).getAllIndexes(false).iterator().next().get(new Object[] { fraction })))
          .as("index get with %s", fraction).isZero();
      try (var rs = database.query("sql", "select from " + name + " where k = ?", fraction)) {
        assertThat(rs.hasNext()).as("the same predicate in SQL").isFalse();
      }
    }
    for (final Object whole : new Object[] { 5, 5L, 5.0d, 5.0f, new BigDecimal("5.00") })
      assertThat(count(database.lookupByKey(name, "k", whole))).as("lookupByKey with %s", whole).isEqualTo(1);
  }
}
