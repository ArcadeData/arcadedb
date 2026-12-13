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
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14730: {@code min()} and {@code max()} of a DATETIME property answered from the index
 * ({@code MIN/MAX FROM INDEX}) returned the raw stored {@code java.time.LocalDateTime} instead of the Cypher temporal the scan
 * of the label returns.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14730IndexMinMaxTemporalTest extends TestHelper {
  @Override
  protected void beginTest() {
    final VertexType type = database.getSchema().createVertexType("P");
    type.createProperty("v", Type.DATETIME);
    database.getSchema().createVertexType("Q").createProperty("v", Type.DATETIME);
    database.transaction(() -> {
      database.command("opencypher",
          "CREATE (:P {v: localdatetime('2020-01-02T03:04:05')}), (:P {v: localdatetime('2021-01-02T03:04:05')})").close();
      database.command("opencypher",
          "CREATE (:Q {v: localdatetime('2020-01-02T03:04:05')}), (:Q {v: localdatetime('2021-01-02T03:04:05')})").close();
    });
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "v");
  }

  @Test
  void theIndexedAnswerIsTheTemporalOfTheScan() {
    assertThat(plan("MATCH (n:P) RETURN max(n.v) AS m")).contains("MAX FROM INDEX");

    assertThat(single("MATCH (n:P) RETURN max(n.v) AS m")).isEqualTo(single("MATCH (n:Q) RETURN max(n.v) AS m"));
    assertThat(single("MATCH (n:P) RETURN min(n.v) AS m")).isEqualTo(single("MATCH (n:Q) RETURN min(n.v) AS m"));
    assertThat(single("MATCH (n:P) RETURN max(n.v) AS m").toString()).isEqualTo("2021-01-02T03:04:05");
    assertThat(single("MATCH (n:P) RETURN min(n.v) AS m").toString()).isEqualTo("2020-01-02T03:04:05");
  }

  @Test
  void theIndexedAnswerOfARangeIsTheTemporalOfTheScan() {
    final String where = " WHERE n.v > $lo ";
    final Map<String, Object> params = Map.of("lo", LocalDateTime.parse("2019-01-01T00:00:00"));
    assertThat(plan("MATCH (n:P)" + where + "RETURN max(n.v) AS m", params)).contains("MAX FROM INDEX");

    assertThat(single("MATCH (n:P)" + where + "RETURN max(n.v) AS m", params)).isEqualTo(
        single("MATCH (n:Q)" + where + "RETURN max(n.v) AS m", params));
    assertThat(single("MATCH (n:P)" + where + "RETURN min(n.v) AS m", params)).isEqualTo(
        single("MATCH (n:Q)" + where + "RETURN min(n.v) AS m", params));
    assertThat(single("MATCH (n:P)" + where + "RETURN max(n.v) AS m", params).toString()).isEqualTo("2021-01-02T03:04:05");
  }

  private Object single(final String cypher) {
    return single(cypher, Map.of());
  }

  private Object single(final String cypher, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", cypher, params)) {
      return rs.next().getProperty("m");
    }
  }

  private String plan(final String cypher) {
    return plan(cypher, Map.of());
  }

  private String plan(final String cypher, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + cypher, params)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }
}
