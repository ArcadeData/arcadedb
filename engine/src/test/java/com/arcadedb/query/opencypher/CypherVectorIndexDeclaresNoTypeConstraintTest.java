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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A vector index declares its property as an array of floats; that declaration is part of the index, not a property type constraint, as in
 * Neo4j where the index creates no constraint. It was listed as {@code constraint_<Label>_<property>_type} and could not be dropped while
 * the index existed, so a tool that clears the schema by dropping every constraint and then every index (neomodel's test fixtures) failed.
 */
class CypherVectorIndexDeclaresNoTypeConstraintTest extends TestHelper {
  private static final String OPTIONS = " OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}";

  @Test
  void aVectorIndexOverANodeOrRelationshipPropertyListsNoConstraint() {
    database.command("opencypher", "CREATE VECTOR INDEX vn FOR (n:VCN) ON n.embedding" + OPTIONS).close();
    database.command("opencypher", "CREATE VECTOR INDEX vr FOR ()-[r:VCR]-() ON r.embedding" + OPTIONS).close();

    assertThat(constraintNames()).isEmpty();
    // what a clearing tool does: drop what SHOW CONSTRAINTS lists (nothing), then the indexes
    database.command("opencypher", "DROP CONSTRAINT constraint_VCN_embedding_type IF EXISTS").close();
    database.command("opencypher", "DROP INDEX vn").close();
    database.command("opencypher", "DROP INDEX vr").close();

    // dropping the index gives back the declaration it made, which a tool clearing constraints before indexes relies on
    assertThat(constraintNames()).isEmpty();
    assertThat(database.getSchema().getType("VCN").existsProperty("embedding")).isFalse();
  }

  @Test
  void aTypeConstraintWrittenOnPurposeIsStillListedAndDropped() {
    database.command("opencypher", "CREATE CONSTRAINT vt FOR (n:VCT) REQUIRE n.embedding IS :: VECTOR<FLOAT32>(3)").close();
    database.command("opencypher", "CREATE VECTOR INDEX vti FOR (n:VCT) ON n.embedding" + OPTIONS).close();

    assertThat(constraintNames()).containsExactly("vt");
  }

  @Test
  void aDeclarationWrittenBeforeTheIndexStaysAfterTheIndexIsDropped() {
    database.command("sql", "CREATE VERTEX TYPE VCD").close();
    database.command("sql", "CREATE PROPERTY VCD.embedding ARRAY_OF_FLOATS").close();
    database.command("opencypher", "CREATE VECTOR INDEX vd FOR (n:VCD) ON n.embedding" + OPTIONS).close();
    assertThat(constraintNames()).containsExactly("constraint_VCD_embedding_type");

    database.command("opencypher", "DROP INDEX vd").close();
    assertThat(database.getSchema().getType("VCD").existsProperty("embedding")).isTrue();
    assertThat(constraintNames()).containsExactly("constraint_VCD_embedding_type");
  }

  @Test
  void aTypeConstraintWrittenAfterTheIndexKeepsTheDeclarationWhenTheIndexIsDropped() {
    database.command("opencypher", "CREATE VECTOR INDEX vc FOR (n:VCC) ON n.embedding" + OPTIONS).close();
    database.command("opencypher", "CREATE CONSTRAINT vcc FOR (n:VCC) REQUIRE n.embedding IS :: VECTOR<FLOAT32>(3)").close();
    database.command("opencypher", "DROP INDEX vc").close();

    assertThat(constraintNames()).containsExactly("vcc");
    assertThat(database.getSchema().getType("VCC").existsProperty("embedding")).isTrue();
  }

  @Test
  void aPropertyTypeConstraintOnAnIndexFreePropertyIsListedAsBefore() {
    database.command("sql", "CREATE VERTEX TYPE VCS").close();
    database.command("sql", "CREATE PROPERTY VCS.name STRING").close();

    assertThat(constraintNames()).containsExactly("constraint_VCS_name_type");
  }

  private List<String> constraintNames() {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", "SHOW CONSTRAINTS YIELD name RETURN name ORDER BY name")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        names.add(row.getProperty("name"));
      }
    }
    return names;
  }
}
