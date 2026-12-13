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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14060: a read-only statement planned on an index that is dropped before the statement answers its first row is planned
 * again and answers what it answers without the index, instead of failing with the "re-plan the query" refusal of its index operator
 * (an HTTP 500 for a read nobody did wrong). Deterministic: the result set is opened (planned on the index), the index is dropped,
 * and only then are the rows read.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherIndexDroppedBeforeFirstRowIssue14060Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "UNWIND range(1, 500) AS i CREATE (:L {id: i, p: i % 50})"));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (n:L {p: 5}) RETURN n.id AS v ORDER BY v",
      "MATCH (n:L) WHERE n.p > 45 RETURN n.id AS v ORDER BY v",
      "MATCH (n:L) WHERE n.p IN [1, 2, 3] RETURN n.id AS v ORDER BY v",
      "MATCH (n:L) WHERE n.p >= 48 RETURN n.id AS v ORDER BY n.p, n.id LIMIT 5" })
  void aReadPlannedOnADroppedIndexIsPlannedAgain(final String query) {
    final List<Object> expected = rows(query);

    database.command("opencypher", "CREATE INDEX i1 FOR (n:L) ON (n.p)");
    try (final ResultSet rs = database.query("opencypher", query)) {
      database.command("opencypher", "DROP INDEX i1");
      assertThat(drain(rs)).isEqualTo(expected);
    }
  }

  private List<Object> rows(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return drain(rs);
    }
  }

  private static List<Object> drain(final ResultSet rs) {
    final List<Object> values = new ArrayList<>();
    while (rs.hasNext()) {
      final Result row = rs.next();
      values.add(row.getProperty("v"));
    }
    return values;
  }
}
