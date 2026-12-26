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
import com.arcadedb.index.IndexInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14484: an index openCypher creates on a property nothing declares keys every value by its text. When the property is
 * declared INTEGER afterwards the index keeps its STRING keys, so an ORDER BY or a min() / max() served by the index must not
 * trust the declared type for the order of its keys: it would read 12 before 7.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class UndeclaredIndexCypherOrderTest extends TestHelper {

  @BeforeEach
  void createDataAndIndex() {
    database.transaction(() -> database.command("opencypher", "CREATE (:C {id: 1}), (:C {id: 7}), (:C {id: 12}), (:C {id: 30})"));
    database.command("opencypher", "CREATE INDEX cid FOR (n:C) ON (n.id)");
    assertThat(((IndexInternal) database.getSchema().getIndexByName("cid")).getKeyTypes()).containsExactly(Type.STRING);
  }

  @Test
  void undeclaredPropertyOrderAndAggregates() {
    assertAnswers();
  }

  @Test
  void propertyDeclaredAfterTheIndexOrderAndAggregates() {
    database.getSchema().getType("C").createProperty("id", Type.INTEGER);
    assertThat(((IndexInternal) database.getSchema().getIndexByName("cid")).getKeyTypes()).containsExactly(Type.STRING);
    assertAnswers();
  }

  private void assertAnswers() {
    assertThat(ids("MATCH (n:C) RETURN n.id AS id ORDER BY n.id")).containsExactly(1, 7, 12, 30);
    assertThat(ids("MATCH (n:C) RETURN n.id AS id ORDER BY n.id DESC")).containsExactly(30, 12, 7, 1);
    assertThat(ids("MATCH (n:C) RETURN n.id AS id ORDER BY n.id LIMIT 2")).containsExactly(1, 7);
    assertThat(ids("MATCH (n:C) WHERE n.id > 7 RETURN n.id AS id ORDER BY n.id")).containsExactly(12, 30);
    assertThat(ids("MATCH (n:C) WHERE n.id < 25 RETURN n.id AS id ORDER BY n.id")).containsExactly(1, 7, 12);
    assertThat(ids("MATCH (n:C) RETURN min(n.id) AS id")).containsExactly(1);
    assertThat(ids("MATCH (n:C) RETURN max(n.id) AS id")).containsExactly(30);
  }

  private List<Integer> ids(final String cypher) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      while (rs.hasNext())
        ids.add(((Number) rs.next().getProperty("id")).intValue());
    }
    return ids;
  }
}
