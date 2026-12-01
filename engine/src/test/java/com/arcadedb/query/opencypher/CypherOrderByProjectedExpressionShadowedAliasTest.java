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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An ORDER BY key that is a whole projected expression is the alias the expression is projected as, also when another alias
 * shadows a variable the key reads: Neo4j 5.26 replaces such a key by the alias before it resolves any name. {@code RETURN n.id AS a,
 * true AS n ORDER BY n.id} sorts by {@code a}; it failed with a TypeError because {@code n} was read as the boolean column. Every
 * expected row below was produced by Neo4j 5.26.33.
 */
class CypherOrderByProjectedExpressionShadowedAliasTest extends TestHelper {
  @BeforeEach
  void data() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:Shd {id: 2, w: 'b'}), (:Shd {id: 1, w: 'z'}), (:Shd {id: 3, w: 'a'})").close());
  }

  @Test
  void aKeyThatRepeatsAProjectedExpressionIsTheAliasWhenAnotherAliasShadowsItsVariable() {
    assertThat(rows("MATCH (n:Shd) RETURN n.w AS n, n.id AS x ORDER BY n.id")).containsExactly("z|1", "b|2", "a|3");
    assertThat(rows("MATCH (n:Shd) RETURN n.id AS n, n.w AS x ORDER BY n.id")).containsExactly("1|z", "2|b", "3|a");
    assertThat(rows("MATCH (n:Shd) RETURN n.id AS n, n.w AS x ORDER BY n.w")).containsExactly("3|a", "2|b", "1|z");
    assertThat(rows("MATCH (n:Shd) RETURN n.id AS id, n.w AS n ORDER BY n.w")).containsExactly("3|a", "2|b", "1|z");
    assertThat(rows("MATCH (n:Shd) RETURN n.id AS id, n.w AS n ORDER BY n.id")).containsExactly("1|z", "2|b", "3|a");
  }

  @Test
  void theKeyIsTheAliasWhateverTheDirectionOrTheLimit() {
    assertThat(rows("MATCH (n:Shd) RETURN n.id AS n ORDER BY n.id DESC")).containsExactly("3", "2", "1");
    assertThat(rows("MATCH (n:Shd) RETURN n.id AS a, true AS n ORDER BY n.id DESC")).containsExactly("3|true", "2|true", "1|true");
    assertThat(rows("MATCH (n:Shd) RETURN n.id AS a, true AS n ORDER BY n.id LIMIT 1")).containsExactly("1|true");
    assertThat(rows("MATCH (n:Shd) RETURN n.id AS a, n.id AS n ORDER BY n.id DESC")).containsExactly("3|3", "2|2", "1|1");
  }

  @Test
  void aWithProjectionFollowsTheSameRule() {
    assertThat(rows("MATCH (n:Shd) WITH n.id AS n ORDER BY n.id DESC RETURN n")).containsExactly("3", "2", "1");
    assertThat(rows("MATCH (n:Shd) WITH n.id AS a, true AS n ORDER BY n.id DESC RETURN a")).containsExactly("3", "2", "1");
  }

  @Test
  void aBareShadowedNameStaysTheColumn() {
    assertThat(rows("MATCH (n:Shd) RETURN n.w AS n, n.id AS x ORDER BY n")).containsExactly("a|3", "b|2", "z|1");
  }

  /** A key that only contains the projected expression is not the column: its {@code n} is the shadowing alias, as in Neo4j, which refuses it. */
  @Test
  void aKeyThatOnlyContainsTheProjectedExpressionReadsTheShadowingAlias() {
    assertThatThrownBy(() -> rows("MATCH (n:Shd) RETURN n.id AS a, true AS n ORDER BY n.id + 1")).hasMessageContaining("id");
    assertThatThrownBy(() -> rows("MATCH (n:Shd) RETURN n.id AS a, true AS n ORDER BY -n.id")).hasMessageContaining("id");
  }

  private List<String> rows(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final List<String> cells = new ArrayList<>();
        final var row = rs.next();
        for (final String name : row.getPropertyNames())
          cells.add(String.valueOf((Object) row.getProperty(name)));
        rows.add(String.join("|", cells));
      }
    }
    return rows;
  }
}
