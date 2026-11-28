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
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13725: {@code CREATE VECTOR INDEX} declares its property as an {@code ARRAY_OF_FLOATS}, which the index needs, and
 * {@code SHOW CONSTRAINTS} listed that declaration as a {@code NODE_PROPERTY_TYPE} constraint nobody asked for, which
 * {@code DROP INDEX} then left behind (and which kept coercing the writes of the property). Neo4j has no such constraint.
 */
class Issue13725VectorIndexDeclarationTest extends TestHelper {

  private static final String VECTOR = "CREATE VECTOR INDEX v_d FOR (n:D) ON n.e "
      + "OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}";

  @Test
  void theDeclarationOfAVectorIndexIsNotAConstraint() {
    command(VECTOR);

    assertThat(database.getSchema().getType("D").getProperty("e").getType()).isEqualTo(Type.ARRAY_OF_FLOATS);
    assertThat(rows("SHOW CONSTRAINTS")).isEmpty();
    assertThat(rows("SHOW INDEXES YIELD name, type")).extracting(r -> r.get("name")).containsExactly("v_d");
    // nothing listed, so nothing to drop under the name it used to be listed by
    assertThatThrownBy(() -> command("DROP CONSTRAINT constraint_D_e_type")).hasStackTraceContaining("No such constraint");
    assertThat(database.getSchema().getType("D").existsProperty("e")).isTrue();
  }

  @Test
  void dropIndexTakesTheDeclarationBack() {
    command(VECTOR);
    command("DROP INDEX v_d");

    assertThat(database.getSchema().getType("D").existsProperty("e")).isFalse();
    assertThat(rows("SHOW CONSTRAINTS")).isEmpty();
    // the property is undeclared again, so any value is accepted, as in Neo4j
    command("CREATE (:D {e: 'x'})");
    command("CREATE (:D {e: 5})");
    assertThat(rows("MATCH (n:D) RETURN n.e AS e")).extracting(r -> String.valueOf(r.get("e"))).containsExactlyInAnyOrder("5", "x");
  }

  @Test
  void aDeclarationTheUserMadeIsStillAConstraintAndStaysAfterDropIndex() {
    database.command("sql", "CREATE VERTEX TYPE D");
    database.command("sql", "CREATE PROPERTY D.e ARRAY_OF_FLOATS");
    command(VECTOR);

    assertThat(rows("SHOW CONSTRAINTS YIELD name, type")).extracting(r -> r.get("name")).containsExactly("constraint_D_e_type");
    command("DROP INDEX v_d");
    assertThat(database.getSchema().getType("D").existsProperty("e")).isTrue();
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).extracting(r -> r.get("name")).containsExactly("constraint_D_e_type");
  }

  @Test
  void aTypeConstraintDeclaredFirstKeepsTheDeclarationAfterDropIndex() {
    command("CREATE CONSTRAINT vec_type FOR (n:D) REQUIRE n.e IS :: LIST<FLOAT NOT NULL>");
    command(VECTOR);
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).extracting(r -> r.get("name")).containsExactly("vec_type");

    command("DROP INDEX v_d");
    assertThat(database.getSchema().getType("D").existsProperty("e")).isTrue();
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).extracting(r -> r.get("name")).containsExactly("vec_type");
  }

  @Test
  void aVectorIndexOverSeveralLabelsDeclaresAndTakesBackEachProperty() {
    command("CREATE VECTOR INDEX mv FOR (n:M1|M2) ON n.e OPTIONS {indexConfig: {`vector.dimensions`: 3, "
        + "`vector.similarity_function`: 'cosine'}}");
    assertThat(rows("SHOW CONSTRAINTS")).isEmpty();
    assertThat(database.getSchema().getType("M1").existsProperty("e")).isTrue();

    command("DROP INDEX mv");
    assertThat(database.getSchema().getType("M1").existsProperty("e")).isFalse();
    assertThat(database.getSchema().getType("M2").existsProperty("e")).isFalse();
    assertThat(rows("SHOW CONSTRAINTS")).isEmpty();
  }

  @Test
  void aPlainIndexDeclaresNothingAndNothingChanges() {
    command("CREATE INDEX idx_a FOR (n:A) ON (n.p)");
    assertThat(rows("SHOW CONSTRAINTS")).isEmpty();
    command("DROP INDEX idx_a");
    assertThat(rows("SHOW CONSTRAINTS")).isEmpty();
  }

  private void command(final String statement) {
    database.command("opencypher", statement).close();
  }

  private List<Map<String, Object>> rows(final String statement) {
    final List<Map<String, Object>> rows = new ArrayList<>();
    try (final ResultSet resultSet = database.query("opencypher", statement)) {
      while (resultSet.hasNext()) {
        final Result row = resultSet.next();
        rows.add(row.toMap());
      }
    }
    return rows;
  }
}
