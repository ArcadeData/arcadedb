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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14521: a LIST parameter as a range bound ({@code n.p > $v}) on an indexed property was pushed
 * into the index, which holds a list of an undeclared property as its text, so the bound was compared as text and rows the
 * label scan returns were lost.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14521ListRangeBoundTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:L {id: 1, p: [1]}), (:L {id: 2, p: [1, 2]}), (:L {id: 3, p: []})").close();
      database.command("opencypher", "CREATE (:N {id: 1, p: [1]}), (:N {id: 2, p: [1, 2]}), (:N {id: 3, p: []})").close();
      database.command("opencypher",
          "CREATE (:C {id: 1, p: [1], q: 1}), (:C {id: 2, p: [1, 2], q: 1}), (:C {id: 3, p: [], q: 1})").close();
    });
    database.command("opencypher", "CREATE INDEX FOR (n:L) ON (n.p)").close();
    database.command("opencypher", "CREATE INDEX FOR (n:C) ON (n.p, n.q)").close();
  }

  @Test
  void aListParameterBoundAnswersTheRowsOfTheLabelScan() {
    for (final String label : new String[] { "L", "C" }) {
      assertSameAsScan(label, "n.p > $v", Map.of("v", List.of()));
      assertSameAsScan(label, "n.p < $v", Map.of("v", List.of(2)));
      assertSameAsScan(label, "n.p >= $v", Map.of("v", List.of(1)));
      assertSameAsScan(label, "$lo < n.p <= $hi", Map.of("lo", List.of(), "hi", List.of(1, 2)));
    }
    assertThat(ids("MATCH (n:L) WHERE n.p > $v RETURN n.id AS id ORDER BY id", Map.of("v", List.of()))).containsExactly(1, 2);
    assertThat(ids("MATCH (n:L) WHERE n.p < $v RETURN n.id AS id ORDER BY id", Map.of("v", List.of(2)))).containsExactly(1, 2, 3);
  }

  @Test
  void theCountAgreesWithTheLabelScan() {
    assertThat(ids("MATCH (n:L) WHERE n.p > $v RETURN count(*) AS id", Map.of("v", List.of()))).containsExactly(2);
  }

  @Test
  void aMapParameterBoundAnswersNoRowsAsTheLabelScan() {
    assertSameAsScan("L", "n.p > $v", Map.of("v", Map.of("a", 1)));
  }

  private void assertSameAsScan(final String label, final String predicate, final Map<String, Object> params) {
    final String tail = " WHERE " + predicate + " RETURN n.id AS id ORDER BY id";
    assertThat(ids("MATCH (n:" + label + ")" + tail, params)).as(label + ": " + predicate)
        .isEqualTo(ids("MATCH (n:N)" + tail, params));
  }

  private List<Integer> ids(final String cypher, final Map<String, Object> params) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", cypher, params)) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    return ids;
  }
}
