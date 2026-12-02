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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for issue #13288: {@code CREATE (n:A $p)} and {@code CREATE (a)-[r:R $p]->(b)} with a parameter
 * bound to a value that is not a map ({@code null}, an integer, a list) created the element with no properties and
 * reported success. Neo4j refuses the statement, so a client that binds the wrong value by mistake learns about it
 * instead of committing a blank record.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherCreateNonMapPropertiesParameterIssue13288Test {
  private static final String CREATE_NODE         = "CREATE (n:A $p) RETURN n";
  private static final String CREATE_RELATIONSHIP = "CREATE (a:A)-[r:R $p]->(b:B) RETURN r";

  private Database database;

  @BeforeEach
  void setUp() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/testcypher-13288");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      if (database.isTransactionActive())
        database.rollback();
      database.drop();
    }
  }

  @Test
  void nodeWithIntegerParameterIsRefused() {
    assertRefused(CREATE_NODE, params(5), "expected Map but was INTEGER");
  }

  @Test
  void nodeWithNullParameterIsRefused() {
    assertRefused(CREATE_NODE, params(null), "instead got NO_VALUE");
  }

  @Test
  void nodeWithListParameterIsRefused() {
    assertRefused(CREATE_NODE, params(List.of(1)), "expected Map but was LIST<ANY>");
  }

  @Test
  void relationshipWithIntegerParameterIsRefused() {
    assertRefused(CREATE_RELATIONSHIP, params(5), "expected Map but was INTEGER");
  }

  @Test
  void relationshipWithNullParameterIsRefused() {
    assertRefused(CREATE_RELATIONSHIP, params(null), "instead got NO_VALUE");
  }

  @Test
  void relationshipWithListParameterIsRefused() {
    assertRefused(CREATE_RELATIONSHIP, params(List.of(1)), "expected Map but was LIST<ANY>");
  }

  @Test
  void mapParameterStillSetsTheProperties() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", CREATE_NODE, params(Map.of("name", "x", "k", 1)))) {
        final Vertex v = rs.next().<Vertex>getProperty("n");
        assertThat(v.getString("name")).isEqualTo("x");
        assertThat(v.getInteger("k")).isEqualTo(1);
      }
      try (final ResultSet rs = database.command("opencypher", CREATE_RELATIONSHIP, params(Map.of("w", 2)))) {
        final Result r = rs.next();
        assertThat(r.<Edge>getProperty("r").getInteger("w")).isEqualTo(2);
      }
    });
    assertThat(count("A")).isEqualTo(2);
    assertThat(count("R")).isEqualTo(1);
  }

  @Test
  void emptyMapParameterStillCreatesTheElement() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", CREATE_NODE, params(Map.of()))) {
        assertThat(rs.next().<Vertex>getProperty("n").getPropertyNames()).isEmpty();
      }
      try (final ResultSet rs = database.command("opencypher", CREATE_RELATIONSHIP, params(Map.of()))) {
        assertThat(rs.hasNext()).isTrue();
        rs.next();
      }
    });
    assertThat(count("A")).isEqualTo(2);
    assertThat(count("R")).isEqualTo(1);
  }

  private void assertRefused(final String query, final Map<String, Object> params, final String expectedMessagePart) {
    assertThatThrownBy(() -> database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query, params)) {
        while (rs.hasNext())
          rs.next();
      }
    })).isInstanceOf(CommandExecutionException.class).hasMessageContaining("'p'").hasMessageContaining(expectedMessagePart);

    assertThat(count("A")).isZero();
    assertThat(count("B")).isZero();
    assertThat(count("R")).isZero();
  }

  private long count(final String type) {
    if (!database.getSchema().existsType(type))
      return 0;
    return database.countType(type, true);
  }

  private static Map<String, Object> params(final Object value) {
    final Map<String, Object> params = new HashMap<>();
    params.put("p", value);
    return params;
  }
}
