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

import com.arcadedb.database.LocalOnlyScope;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Inside a {@link LocalOnlyScope} a Gremlin statement does not use the {@code io()} step.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class LocalOnlyScopeGremlinTest {
  private ArcadeGraph graph;
  private File        target;

  @BeforeEach
  void setup() {
    graph = ArcadeGraph.open("./target/test-gremlin-local-only");
    graph.getDatabase().getSchema().createVertexType("P");
    graph.getDatabase().transaction(() -> graph.getDatabase().newVertex("P").set("name", "x").save());
    target = new File("./target/test-gremlin-local-only-dump.xml");
    target.delete();
  }

  @AfterEach
  void teardown() {
    target.delete();
    if (graph != null)
      graph.drop();
  }

  @Test
  void theIoStepIsRefusedInsideTheScope() {
    final String statement = "g.io('" + target.getAbsolutePath().replace('\\', '/') + "').write()";

    final boolean outer = LocalOnlyScope.enter();
    try {
      assertThatThrownBy(() -> drain(graph.getDatabase().command("gremlin", statement))).hasStackTraceContaining(
          "send the statement with POST");
      assertThat(target).doesNotExist();

      // A statement that stays in the database runs as before
      drain(graph.getDatabase().query("gremlin", "g.V().count()"));
    } finally {
      LocalOnlyScope.exit(outer);
    }

    drain(graph.getDatabase().command("gremlin", statement));
    assertThat(target).exists();
  }

  private static void drain(final ResultSet result) {
    try (result) {
      while (result.hasNext())
        result.next();
    }
  }
}
