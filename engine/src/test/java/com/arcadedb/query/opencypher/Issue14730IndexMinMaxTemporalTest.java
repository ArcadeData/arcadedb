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
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.LocalDateTime;
import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14730: {@code min()} and {@code max()} of a temporal property answered from the index ({@code MIN/MAX FROM INDEX}) returned
 * the stored {@code java.time} value, while the same aggregate over a scan, and every other read of the property, returns the
 * openCypher temporal. The indexed answer must be the scan answer, in type and in value, with and without a range in the WHERE.
 */
class Issue14730IndexMinMaxTemporalTest extends TestHelper {
  private static final String              WHOLE = "MATCH (n:P) RETURN %s(n.v) AS m";
  private static final String              RANGE = "MATCH (n:P) WHERE n.v > $lo RETURN %s(n.v) AS m";
  private static final Map<String, Object> LO    = Map.of("lo", LocalDateTime.parse("2019-06-01T00:00:00"));

  @ParameterizedTest
  @EnumSource(value = Type.class, names = { "DATETIME", "DATETIME_SECOND", "DATETIME_MICROS", "DATETIME_NANOS" })
  void theIndexedMinAndMaxAreTheScanAnswer(final Type type) {
    final VertexType p = database.getSchema().createVertexType("P");
    p.createProperty("v", type);
    database.transaction(() -> database.command("opencypher", "CREATE (:P {v: localdatetime('2020-01-02T03:04:05')}), "
        + "(:P {v: localdatetime('2021-01-02T03:04:05')}), (:P {v: localdatetime('2019-01-02T03:04:05')})"));

    final Object[] scanned = new Object[4];
    int i = 0;
    for (final String fn : new String[] { "min", "max" }) {
      scanned[i++] = single(WHOLE.formatted(fn), Map.of());
      scanned[i++] = single(RANGE.formatted(fn), LO);
    }
    for (final Object value : scanned)
      assertThat(value).isNotNull();

    p.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "v");

    i = 0;
    for (final String fn : new String[] { "min", "max" }) {
      final String plan = fn.toUpperCase(Locale.ROOT) + " FROM INDEX";
      assertThat(profile(WHOLE.formatted(fn), Map.of())).contains(plan);
      assertSameAnswer(single(WHOLE.formatted(fn), Map.of()), scanned[i++]);
      assertThat(profile(RANGE.formatted(fn), LO)).contains(plan);
      assertSameAnswer(single(RANGE.formatted(fn), LO), scanned[i++]);
    }
  }

  private static void assertSameAnswer(final Object indexed, final Object scanned) {
    assertThat(indexed).isInstanceOf(scanned.getClass());
    assertThat(indexed).isEqualTo(scanned);
  }

  private Object single(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      return rs.next().getProperty("m");
    }
  }

  private String profile(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + query, params)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }
}
