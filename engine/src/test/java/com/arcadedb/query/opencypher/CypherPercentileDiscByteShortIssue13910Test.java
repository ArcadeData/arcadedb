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
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13910: {@code percentileDisc()} converted only a {@code Long} or an {@code Integer} result with {@code longValue()}, so over a property
 * declared SHORT or BYTE (a {@code Short} or a {@code Byte}) it answered a float, {@code 10.0}, where the same value in an INTEGER, a LONG or an
 * undeclared property answers {@code 10}.
 */
class CypherPercentileDiscByteShortIssue13910Test extends TestHelper {
  @Test
  void percentileDiscOverAShortOrAByteAnswersAnInteger() {
    final var type = database.getSchema().createVertexType("Scores");
    type.createProperty("s", Type.SHORT);
    type.createProperty("b", Type.BYTE);
    database.transaction(() -> {
      for (final int n : new int[] { 40, 10, 30, 20 })
        database.newVertex("Scores").set("s", (short) n).set("b", (byte) n).save();
    });

    for (final String property : new String[] { "s", "b" }) {
      assertThat(single("MATCH (n:Scores) RETURN percentileDisc(n." + property + ", 0.0) AS v")).as(property).isEqualTo(10L);
      assertThat(single("MATCH (n:Scores) RETURN percentileDisc(n." + property + ", 0.5) AS v")).as(property).isEqualTo(20L);
      assertThat(single("MATCH (n:Scores) RETURN percentileDisc(n." + property + ", 1.0) AS v")).as(property).isEqualTo(40L);
    }
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }
}
