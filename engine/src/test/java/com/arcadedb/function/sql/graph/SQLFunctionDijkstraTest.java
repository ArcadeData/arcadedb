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
package com.arcadedb.function.sql.graph;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SQLFunctionDijkstraTest {

  private MutableVertex       v1;
  private MutableVertex       v2;
  private MutableVertex       v3;
  private MutableVertex       v4;
  private SQLFunctionDijkstra functionDijkstra;

  public void setUp(final Database graph) throws Exception {
    graph.transaction(() -> {
      graph.getSchema().createVertexType("node");
      graph.getSchema().createEdgeType("weight");

      v1 = graph.newVertex("node");
      v2 = graph.newVertex("node");
      v3 = graph.newVertex("node");
      v4 = graph.newVertex("node");

      v1.set("node_id", "A").save();
      v2.set("node_id", "B").save();
      v3.set("node_id", "C").save();
      v4.set("node_id", "D").save();

      final MutableEdge e1 = v1.newEdge("weight", v2);
      e1.set("weight", 1.0f);
      e1.save();

      final MutableEdge e2 = v2.newEdge("weight", v3);
      e2.set("weight", 1.0f);
      e2.save();

      final MutableEdge e3 = v1.newEdge("weight", v3);
      e3.set("weight", 100.0f);
      e3.save();

      final MutableEdge e4 = v3.newEdge("weight", v4);
      e4.set("weight", 1.0f);
      e4.save();

      functionDijkstra = new SQLFunctionDijkstra();
    });
  }

  @Test
  void execute() throws Exception {
    TestHelper.executeInNewDatabase("SQLFunctionDijkstraTest", graph -> {
      setUp(graph);
      final List<RID> result = functionDijkstra.execute(null, null, null, new Object[] { v1, v4, "'weight'" },
          new BasicCommandContext());

      assertThat(result).hasSize(4);
      assertThat(result.getFirst()).isEqualTo(v1.getIdentity());
      assertThat(result.get(1)).isEqualTo(v2.getIdentity());
      assertThat(result.get(2)).isEqualTo(v3.getIdentity());
      assertThat(result.get(3)).isEqualTo(v4.getIdentity());
    });
  }

  @Test
  void executeWithOptionsMap() throws Exception {
    TestHelper.executeInNewDatabase("SQLFunctionDijkstraOptionsMap", graph -> {
      setUp(graph);

      final Map<String, Object> options = new HashMap<>();
      options.put("direction", "OUT");

      final List<RID> result = functionDijkstra.execute(null, null, null,
          new Object[] { v1, v4, "'weight'", options }, new BasicCommandContext());

      assertThat(result).hasSize(4);
      assertThat(result.getFirst()).isEqualTo(v1.getIdentity());
      assertThat(result.get(3)).isEqualTo(v4.getIdentity());
    });
  }

  @Test
  void rejectsUnknownOption() throws Exception {
    TestHelper.executeInNewDatabase("SQLFunctionDijkstraUnknownOption", graph -> {
      setUp(graph);

      final Map<String, Object> options = new HashMap<>();
      options.put("whoops", 1);

      assertThatThrownBy(() -> functionDijkstra.execute(null, null, null,
          new Object[] { v1, v4, "'weight'", options }, new BasicCommandContext()))
          .isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("whoops")
          .hasMessageContaining("dijkstra");
    });
  }

  /*
   * Test case for issue #1941: dijkstra function does not accept documented arguments
   * https://github.com/ArcadeData/arcadedb/issues/1941
   */
  // Regression: #1941
  @Test
  void dijkstraWithVertexVariables() throws Exception {
    TestHelper.executeInNewDatabase("SQLFunctionDijkstraScriptTest", db -> {
      // Setup schema
      db.transaction(() -> {
        db.getSchema().createVertexType("V");
        db.getSchema().createEdgeType("E");
        db.getSchema().getType("E").createProperty("distance", Long.class);
      });

      // Execute the script as in the issue report
      String script = """
        LET $src = (INSERT INTO V);
        LET $dst = (INSERT INTO V);
        CREATE EDGE E FROM $src TO $dst SET distance = 1;
        CREATE EDGE E FROM $src TO $dst SET distance = 10;

        LET $src = (SELECT FROM V LIMIT 1);
        LET $dst = (SELECT FROM V LIMIT 1 SKIP 1);
        SELECT dijkstra($src, $dst, 'distance') as path FROM V LIMIT 1;
        """;

      ResultSet result = db.command("sqlscript", script);

      // Get to the last result (the SELECT query result)
      Object path = null;
      while (result.hasNext()) {
        var r = result.next();
        if (r.getPropertyNames().contains("path")) {
          path = r.getProperty("path");
        }
      }

      assertThat(path).as("Path should not be null").isNotNull();
    });
  }

  // Regression: #1941
  @Test
  void dijkstraWithRIDs() throws Exception {
    TestHelper.executeInNewDatabase("SQLFunctionDijkstraScriptTestRID", db -> {
      // Setup schema
      db.transaction(() -> {
        db.getSchema().createVertexType("V");
        db.getSchema().createEdgeType("E");
        db.getSchema().getType("E").createProperty("distance", Long.class);
      });

      // Test with RID extraction as in the issue report
      String script = """
        LET $src = (INSERT INTO V);
        LET $dst = (INSERT INTO V);
        CREATE EDGE E FROM $src TO $dst SET distance = 1;
        CREATE EDGE E FROM $src TO $dst SET distance = 10;

        LET $src = (SELECT FROM V LIMIT 1);
        LET $dst = (SELECT FROM V LIMIT 1 SKIP 1);
        SELECT dijkstra($src.@rid, $dst.@rid, 'distance') as path FROM V LIMIT 1;
        """;

      ResultSet result = db.command("sqlscript", script);

      // Get to the last result (the SELECT query result)
      Object path = null;
      while (result.hasNext()) {
        var r = result.next();
        if (r.getPropertyNames().contains("path")) {
          path = r.getProperty("path");
        }
      }

      assertThat(path).as("Path should not be null").isNotNull();
    });
  }

  // Regression: #1941
  @Test
  void astarWithVertexVariables() throws Exception {
    TestHelper.executeInNewDatabase("SQLFunctionDijkstraScriptTestAstar", db -> {
      // Setup schema
      db.transaction(() -> {
        db.getSchema().createVertexType("V");
        db.getSchema().createEdgeType("E");
        db.getSchema().getType("E").createProperty("distance", Long.class);
      });

      // Test astar with vertex variables - should also work since dijkstra calls astar
      String script = """
        LET $src = (INSERT INTO V);
        LET $dst = (INSERT INTO V);
        CREATE EDGE E FROM $src TO $dst SET distance = 1;
        CREATE EDGE E FROM $src TO $dst SET distance = 10;

        LET $src = (SELECT FROM V LIMIT 1);
        LET $dst = (SELECT FROM V LIMIT 1 SKIP 1);
        SELECT astar($src, $dst, 'distance') as path FROM V LIMIT 1;
        """;

      ResultSet result = db.command("sqlscript", script);

      // Get to the last result (the SELECT query result)
      Object path = null;
      while (result.hasNext()) {
        var r = result.next();
        if (r.getPropertyNames().contains("path")) {
          path = r.getProperty("path");
        }
      }

      assertThat(path).as("Path should not be null").isNotNull();
    });
  }

  // Regression: #1941
  @Test
  void dijkstraReturnsListOfRIDs() throws Exception {
    TestHelper.executeInNewDatabase("SQLFunctionDijkstraReturnsRIDs", db -> {
      // Setup schema
      db.transaction(() -> {
        db.getSchema().createVertexType("V");
        db.getSchema().createEdgeType("E");
        db.getSchema().getType("E").createProperty("distance", Long.class);
      });

      String script = """
        LET $src = (INSERT INTO V);
        LET $dst = (INSERT INTO V);
        CREATE EDGE E FROM $src TO $dst SET distance = 1;

        LET $src = (SELECT FROM V LIMIT 1);
        LET $dst = (SELECT FROM V LIMIT 1 SKIP 1);
        SELECT dijkstra($src, $dst, 'distance') as path FROM V LIMIT 1;
        """;

      ResultSet result = db.command("sqlscript", script);

      // Get to the last result (the SELECT query result)
      Object path = null;
      while (result.hasNext()) {
        var r = result.next();
        if (r.getPropertyNames().contains("path")) {
          path = r.getProperty("path");
        }
      }

      assertThat(path).as("Path should not be null").isNotNull();
      assertThat(path).as("Path should be a List").isInstanceOf(List.class);

      @SuppressWarnings("unchecked")
      List<Object> pathList = (List<Object>) path;
      assertThat(pathList).hasSize(2);

      // Verify all elements are RIDs, not Vertices
      for (Object element : pathList) {
        assertThat(element).as("Path element should be a RID").isInstanceOf(RID.class);
      }
    });
  }

  // Regression: #1941
  @Test
  void astarReturnsListOfRIDs() throws Exception {
    TestHelper.executeInNewDatabase("SQLFunctionAstarReturnsRIDs", db -> {
      // Setup schema
      db.transaction(() -> {
        db.getSchema().createVertexType("V");
        db.getSchema().createEdgeType("E");
        db.getSchema().getType("E").createProperty("distance", Long.class);
      });

      String script = """
        LET $src = (INSERT INTO V);
        LET $dst = (INSERT INTO V);
        CREATE EDGE E FROM $src TO $dst SET distance = 1;

        LET $src = (SELECT FROM V LIMIT 1);
        LET $dst = (SELECT FROM V LIMIT 1 SKIP 1);
        SELECT astar($src, $dst, 'distance') as path FROM V LIMIT 1;
        """;

      ResultSet result = db.command("sqlscript", script);

      // Get to the last result (the SELECT query result)
      Object path = null;
      while (result.hasNext()) {
        var r = result.next();
        if (r.getPropertyNames().contains("path")) {
          path = r.getProperty("path");
        }
      }

      assertThat(path).as("Path should not be null").isNotNull();
      assertThat(path).as("Path should be a List").isInstanceOf(List.class);

      @SuppressWarnings("unchecked")
      List<Object> pathList = (List<Object>) path;
      assertThat(pathList).hasSize(2);

      // Verify all elements are RIDs, not Vertices
      for (Object element : pathList) {
        assertThat(element).as("Path element should be a RID").isInstanceOf(RID.class);
      }
    });
  }
}
