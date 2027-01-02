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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13727: {@code apoc.schema.assert(indexes, constraints[, dropExisting])}. Every expectation was observed on Neo4j 5.26.33 with APOC
 * 5.26 on this schema: a RANGE, TEXT, FULLTEXT and composite index and a UNIQUE constraint on {@code A}, a RANGE index on {@code B},
 * a RANGE index on a relationship type and a VECTOR index (a POINT index is a RANGE one here, so it is left out). The VECTOR index declares
 * its property, which {@code SHOW CONSTRAINTS} may list as a type constraint: the queries below ask for UNIQUENESS only.
 */
class Issue13727ApocSchemaAssertTest extends TestHelper {
  @BeforeEach
  void schema() {
    for (final String statement : List.of("CREATE INDEX i_range FOR (n:A) ON (n.p)", "CREATE TEXT INDEX i_text FOR (n:A) ON (n.t)",
        "CREATE FULLTEXT INDEX i_full FOR (n:A) ON EACH [n.f]", "CREATE INDEX i_comp FOR (n:A) ON (n.a, n.b)", "CREATE INDEX i_other FOR (n:B) ON (n.x)",
        "CREATE INDEX i_rel FOR ()-[r:R]-() ON (r.w)", "CREATE CONSTRAINT c_uni FOR (n:A) REQUIRE n.u IS UNIQUE",
        "CREATE VECTOR INDEX i_vec FOR (n:A) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}"))
      database.command("opencypher", statement).close();
  }

  @Test
  void emptyMapsDropEveryIndexAndUniqueConstraintButTheVectorIndex() {
    assertThat(assertRows("{}, {}")).containsExactlyInAnyOrder("A|p|false|DROPPED", "A|t|false|DROPPED", "A|f|false|DROPPED", "A|null[a, b]|false|DROPPED",
        "B|x|false|DROPPED", "R|w|false|DROPPED", "A|u|true|DROPPED");
    assertThat(names("SHOW INDEXES YIELD name, type RETURN name, type")).containsExactly("i_vec|VECTOR");
    assertThat(names("SHOW CONSTRAINTS YIELD name, type WHERE type = 'UNIQUENESS' RETURN name")).isEmpty();
  }

  @Test
  void nullMapsAreEmptyMaps() {
    assertThat(assertRows("null, null")).hasSize(7);
  }

  @Test
  void aWantedIndexAndConstraintThatExistAreKeptAndTheOthersAreDropped() {
    assertThat(assertRows("{A: ['p']}, {A: ['u']}")).containsExactlyInAnyOrder("A|p|false|KEPT", "A|u|true|KEPT", "A|t|false|DROPPED",
        "A|f|false|DROPPED", "A|null[a, b]|false|DROPPED", "B|x|false|DROPPED", "R|w|false|DROPPED");
    assertThat(names("SHOW INDEXES YIELD name, type, owningConstraint WHERE type <> 'VECTOR' AND owningConstraint IS NULL RETURN name, type"))
        .containsExactly("i_range|RANGE");
    assertThat(names("SHOW CONSTRAINTS YIELD name, type WHERE type = 'UNIQUENESS' RETURN name")).containsExactly("c_uni");
  }

  @Test
  void dropExistingFalseKeepsEverythingAndCreatesWhatIsWanted() {
    assertThat(assertRows("{A: ['p', 'newp']}, {A: ['u', 'newu']}, false")).containsExactlyInAnyOrder("A|p|false|KEPT", "A|t|false|KEPT",
        "A|f|false|KEPT", "A|null[a, b]|false|KEPT", "B|x|false|KEPT", "R|w|false|KEPT", "A|u|true|KEPT", "A|newp|false|CREATED",
        "A|newu|true|CREATED");
    final Set<String> indexes = new HashSet<>(names("SHOW INDEXES YIELD name, properties RETURN name, properties"));
    assertThat(indexes).anyMatch(v -> v.endsWith("|[newp]")).anyMatch(v -> v.endsWith("|[newu]"));
    assertThat(names("SHOW CONSTRAINTS YIELD properties, type WHERE type = 'UNIQUENESS' RETURN properties")).containsExactlyInAnyOrder("[u]", "[newu]");
  }

  @Test
  void aCompositeIndexIsAListOfNames() {
    assertThat(assertRows("{A: [['a', 'b'], 'p']}, {}")).contains("A|null[a, b]|false|KEPT", "A|p|false|KEPT", "A|u|true|DROPPED");
  }

  @Test
  void aConstraintOverAnIndexedPropertyIsCreatedAfterTheIndexIsDropped() {
    assertThat(assertRows("{}, {A: ['p']}")).contains("A|p|false|DROPPED", "A|p|true|CREATED", "A|u|true|DROPPED");
    assertThat(names("SHOW CONSTRAINTS YIELD properties, type WHERE type = 'UNIQUENESS' RETURN properties")).containsExactly("[p]");
  }

  @Test
  void anEmptyListWantsNothingAndAScalarIsRefused() {
    assertThat(assertRows("{A: []}, {}")).hasSize(7);
    assertThatThrownBy(() -> assertRows("{A: 'p'}, {}")).hasMessageContaining("must be a list of property names");
    assertThatThrownBy(() -> assertRows("{}, {}, 'no'")).hasMessageContaining("dropExisting must be a boolean");
  }

  private List<String> assertRows(final String arguments) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", "CALL apoc.schema.assert(" + arguments + ") YIELD label, key, keys, unique, action RETURN *")) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        final Object key = r.getProperty("key");
        rows.add(r.getProperty("label") + "|" + key + (key == null ? r.getProperty("keys").toString() : "") + "|" + r.getProperty("unique") + "|"
            + r.getProperty("action"));
      }
    }
    return rows;
  }

  /** The rows of a query, each the values of its columns joined by a bar. */
  private List<String> names(final String query) {
    final List<String> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        final List<String> cells = new ArrayList<>();
        for (final String column : r.getPropertyNames())
          cells.add(String.valueOf((Object) r.getProperty(column)));
        values.add(String.join("|", cells));
      }
    }
    return values;
  }
}
