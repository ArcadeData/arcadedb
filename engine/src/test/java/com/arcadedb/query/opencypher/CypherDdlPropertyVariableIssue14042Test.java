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

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14042: the variable of a property in the ON / REQUIRE list of CREATE INDEX and CREATE CONSTRAINT has to be the one the FOR pattern declares, as in Neo4j
 * 5.26.33 (every statement below was run there first): another variable is not defined.
 */
class CypherDdlPropertyVariableIssue14042Test extends TestHelper {
  private static final String VECTOR_OPTIONS = "OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'COSINE'}}";

  @Test
  void aPropertyOfAnotherVariableIsRefused() {
    for (final String statement : new String[] { "CREATE INDEX FOR (n:DVX) ON (x.p)", "CREATE INDEX FOR (n:DVX) ON (x.p, n.q)", "CREATE INDEX FOR (n:DVX) ON (n.p, x.q)",
        "CREATE INDEX FOR ()-[r:DVXR]-() ON (x.p)", "CREATE CONSTRAINT FOR (n:DVX) REQUIRE x.u IS UNIQUE", "CREATE CONSTRAINT FOR (n:DVX) REQUIRE (n.a, x.b) IS UNIQUE",
        "CREATE CONSTRAINT FOR ()-[r:DVXR]-() REQUIRE x.k IS UNIQUE", "CREATE FULLTEXT INDEX FOR (n:DVX) ON EACH [x.s]", "CREATE TEXT INDEX FOR (n:DVX) ON (x.s)",
        "CREATE RANGE INDEX FOR (n:DVX) ON (x.p)", "CREATE POINT INDEX FOR (n:DVX) ON (x.p)", "CREATE CONSTRAINT FOR (n:DVX) REQUIRE x.u IS NOT NULL",
        "CREATE CONSTRAINT FOR ()-[r:DVXR]-() REQUIRE (r.a, x.b) IS UNIQUE", "CREATE FULLTEXT INDEX FOR (n:DVX) ON EACH [n.s, x.t]",
        "CREATE FULLTEXT INDEX FOR ()-[r:DVXR]-() ON EACH [x.s]", "CREATE VECTOR INDEX dvxVector FOR (n:DVX) ON (x.v) " + VECTOR_OPTIONS,
        "CREATE VECTOR INDEX dvxVector FOR (n:DVX) ON x.v " + VECTOR_OPTIONS,
        "CREATE VECTOR INDEX dvxrVector FOR ()-[r:DVXR]-() ON (x.v) " + VECTOR_OPTIONS })
      assertThatThrownBy(() -> run(statement)).as(statement).hasMessageContaining("Variable `x` not defined");
    assertThat(database.getSchema().existsType("DVX")).isFalse();
    assertThat(database.getSchema().existsType("DVXR")).isFalse();
  }

  @Test
  void thePatternVariableAnyNameOrQuotedIsAccepted() {
    run("CREATE INDEX FOR (n:DVX) ON (n.p)");
    run("CREATE INDEX FOR (m:DVX) ON (m.q, m.r)");
    run("CREATE INDEX FOR (`odd name`:DVX) ON (`odd name`.s)");
    run("CREATE CONSTRAINT FOR (n:DVX) REQUIRE n.u IS UNIQUE");
    run("CREATE FULLTEXT INDEX FOR (n:DVX) ON EACH [n.t, n.v]");
    run("CREATE VECTOR INDEX dvxVector FOR (n:DVX) ON (n.e) " + VECTOR_OPTIONS);
    assertThat(database.getSchema().existsType("DVX")).isTrue();
    assertThat(database.getSchema().existsIndex("dvxVector")).isTrue();
  }

  @Test
  void theRelationshipPatternVariableIsAccepted() {
    run("CREATE INDEX FOR ()-[r:DVXR]-() ON (r.p)");
    run("CREATE INDEX FOR ()-[`odd rel`:DVXR]-() ON (`odd rel`.q, `odd rel`.s)");
    run("CREATE CONSTRAINT FOR ()-[`odd rel`:DVXR]-() REQUIRE `odd rel`.k IS UNIQUE");
    run("CREATE FULLTEXT INDEX FOR ()-[r:DVXR]-() ON EACH [r.t]");
    assertThat(database.getSchema().existsType("DVXR")).isTrue();
    assertThat(database.getSchema().getType("DVXR").getIndexesByProperties("k")).isNotEmpty();
  }

  /** A backticked name is the same variable as the bare one: {@code `n`} declares {@code n}. */
  @Test
  void aQuotedVariableIsTheSameAsTheBareOne() {
    run("CREATE INDEX FOR (`n`:DVX) ON (n.p)");
    run("CREATE CONSTRAINT FOR (n:DVX) REQUIRE `n`.u IS UNIQUE");
    run("CREATE CONSTRAINT FOR (`odd name`:DVX) REQUIRE (`odd name`.a, `odd name`.b) IS UNIQUE");
    assertThat(database.getSchema().getType("DVX").getIndexesByProperties("p")).isNotEmpty();
    assertThat(database.getSchema().getType("DVX").getIndexesByProperties("u")).isNotEmpty();
    assertThat(database.getSchema().getType("DVX").getIndexesByProperties("a", "b")).isNotEmpty();
  }

  private void run(final String statement) {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", statement, Map.of())) {
        rs.hasNext();
      }
    });
  }
}
