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
package com.arcadedb.gremlin;

import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An HTTP request that sends its {@code params} as a JSON array reaches the Gremlin engine as a positional {@code <key>, <value>...}
 * list. A key that is not a String is a mistake of the caller: it is refused as an {@link IllegalArgumentException}, which the HTTP
 * API answers as 400, and not cast to a String, where a {@link ClassCastException} answered 500.
 */
class GremlinPositionalParametersTest {
  private static final String DB_PATH = "./target/test-gremlin-positional-parameters";
  private static final String QUERY   = "g.V().has('name', x).values('name')";

  private ArcadeGraph graph;
  private Database    database;

  @BeforeEach
  void setup() {
    // a run that aborted before its teardown leaves the directory behind, and the type creation below would fail on it
    FileUtils.deleteRecursively(new File(DB_PATH));
    graph = ArcadeGraph.open(DB_PATH);
    database = (Database) graph.getDatabase();
    database.getSchema().createVertexType("Item");
    database.transaction(() -> database.newVertex("Item").set("name", "first").save());
  }

  @AfterEach
  void teardown() {
    if (graph != null)
      graph.drop();
  }

  @Test
  void aKeyThatIsNotAStringIsRefusedAsABadArgument() {
    assertThatThrownBy(() -> database.query("gremlin", QUERY, 1, 2)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("position 0");
    assertThatThrownBy(() -> database.command("gremlin", QUERY, 1, 2)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("position 0");
    assertThatThrownBy(() -> database.command("gremlin", QUERY, "x", "first", true, false)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("position 2");
    assertThatThrownBy(() -> database.query("gremlin", QUERY, null, null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> graph.gremlin(QUERY).setParameters(1, 2)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("position 0");
  }

  @Test
  void stringKeysStillBindTheVariables() {
    try (final ResultSet resultSet = database.query("gremlin", QUERY, "x", "first")) {
      assertThat(resultSet.hasNext()).isTrue();
      assertThat(resultSet.next().<String>getProperty("result")).isEqualTo("first");
    }
    final ResultSet viaGraph = graph.gremlin(QUERY).setParameters("x", "first").execute();
    assertThat(viaGraph.next().<String>getProperty("result")).isEqualTo("first");
  }
}
