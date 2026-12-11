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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A vector index declares its property as an array of floats; that declaration is part of the index, not a property type constraint, as in
 * Neo4j where the index creates no constraint. It was listed as {@code constraint_<Label>_<property>_type} and could not be dropped while
 * the index existed, so a tool that clears the schema by dropping every constraint and then every index (neomodel's test fixtures) failed
 * (issue #14412, fixed with #13725, whose {@code Issue13725VectorIndexDeclarationTest} this class completes: relationship vector index,
 * the clearing order, NOT NULL and storage settings over the declaration).
 */
class CypherVectorIndexDeclaresNoTypeConstraintTest extends TestHelper {
  private static final String OPTIONS = " OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}";

  @Test
  void aVectorIndexOverANodeOrRelationshipPropertyListsNoConstraint() {
    cypher("CREATE VECTOR INDEX vn FOR (n:VCN) ON n.embedding" + OPTIONS);
    cypher("CREATE VECTOR INDEX vr FOR ()-[r:VCR]-() ON r.embedding" + OPTIONS);

    assertThat(constraintNames()).isEmpty();
    // what a clearing tool does: drop what SHOW CONSTRAINTS lists (nothing), then the indexes
    cypher("DROP CONSTRAINT constraint_VCN_embedding_type IF EXISTS");
    cypher("DROP CONSTRAINT constraint_VCR_embedding_type IF EXISTS");
    // without IF EXISTS the generated name is no constraint, as in Neo4j, and the declaration under the index is untouched
    assertThatThrownBy(() -> cypher("DROP CONSTRAINT constraint_VCN_embedding_type")).rootCause()
        .hasMessageContaining("No such constraint");
    assertThat(database.getSchema().getType("VCN").existsProperty("embedding")).isTrue();
    cypher("DROP INDEX vn");
    cypher("DROP INDEX vr");

    // dropping the index gives back the declaration it made, which a tool clearing constraints before indexes relies on
    assertThat(constraintNames()).isEmpty();
    assertThat(database.getSchema().getType("VCN").existsProperty("embedding")).isFalse();
    assertThat(database.getSchema().getType("VCR").existsProperty("embedding")).isFalse();
  }

  @Test
  void aTypeConstraintWrittenBeforeTheIndexIsStillListed() {
    cypher("CREATE CONSTRAINT vt FOR (n:VCT) REQUIRE n.embedding IS :: VECTOR<FLOAT32>(3)");
    cypher("CREATE VECTOR INDEX vti FOR (n:VCT) ON n.embedding" + OPTIONS);

    assertThat(constraintNames()).containsExactly("vt");
  }

  @Test
  void aDeclarationWrittenBeforeTheIndexStaysAfterTheIndexIsDropped() {
    database.command("sql", "CREATE VERTEX TYPE VCD").close();
    database.command("sql", "CREATE PROPERTY VCD.embedding ARRAY_OF_FLOATS").close();
    cypher("CREATE VECTOR INDEX vd FOR (n:VCD) ON n.embedding" + OPTIONS);
    assertThat(constraintNames()).containsExactly("constraint_VCD_embedding_type");

    cypher("DROP INDEX vd");
    assertThat(database.getSchema().getType("VCD").existsProperty("embedding")).isTrue();
    assertThat(constraintNames()).containsExactly("constraint_VCD_embedding_type");
  }

  @Test
  void aTypeConstraintWrittenAfterTheIndexKeepsTheDeclarationWhenTheIndexIsDropped() {
    cypher("CREATE VECTOR INDEX vc FOR (n:VCC) ON n.embedding" + OPTIONS);
    cypher("CREATE CONSTRAINT vcc FOR (n:VCC) REQUIRE n.embedding IS :: VECTOR<FLOAT32>(3)");
    cypher("DROP INDEX vc");

    assertThat(constraintNames()).containsExactly("vcc");
    assertThat(database.getSchema().getType("VCC").existsProperty("embedding")).isTrue();
  }

  @Test
  void aDeclarationHandedToAConstraintGoesWithThatConstraintAndTheNextIndexMakesItsOwn() {
    cypher("CREATE VECTOR INDEX vk1 FOR (n:VCK) ON n.embedding" + OPTIONS);
    cypher("CREATE CONSTRAINT vkc FOR (n:VCK) REQUIRE n.embedding IS :: VECTOR<FLOAT32>(3)");
    cypher("DROP INDEX vk1");
    // the constraint inherited the declaration: dropping it leaves nothing behind, as in Neo4j
    cypher("DROP CONSTRAINT vkc");
    assertThat(constraintNames()).isEmpty();
    assertThat(database.getSchema().getType("VCK").existsProperty("embedding")).isFalse();

    // a vector index created later declares the property again, for itself: not listed, given back with that index
    cypher("CREATE VECTOR INDEX vk2 FOR (n:VCK) ON n.embedding" + OPTIONS);
    assertThat(constraintNames()).isEmpty();
    cypher("DROP INDEX vk2");
    assertThat(database.getSchema().getType("VCK").existsProperty("embedding")).isFalse();
    assertThat(constraintNames()).isEmpty();
  }

  @Test
  void droppingAnotherIndexNeverGivesBackADeclarationItDidNotMake() {
    database.command("sql", "CREATE VERTEX TYPE VCO").close();
    database.command("sql", "CREATE PROPERTY VCO.embedding ARRAY_OF_FLOATS").close();

    cypher("CREATE INDEX vor FOR (n:VCO) ON (n.embedding)");
    cypher("DROP INDEX vor");

    assertThat(database.getSchema().getType("VCO").existsProperty("embedding")).isTrue();
    assertThat(constraintNames()).containsExactly("constraint_VCO_embedding_type");
  }

  @Test
  void aMultiLabelVectorIndexGivesBackTheDeclarationsItMade() {
    database.command("sql", "CREATE VERTEX TYPE VCM1").close();
    database.command("sql", "CREATE PROPERTY VCM1.embedding ARRAY_OF_FLOATS").close();
    cypher("CREATE VECTOR INDEX vm FOR (n:VCM1|VCM2) ON n.embedding" + OPTIONS);

    // VCM1's declaration was written on purpose and is listed, VCM2's is the index's own
    assertThat(constraintNames()).containsExactly("constraint_VCM1_embedding_type");

    cypher("DROP INDEX vm");
    assertThat(database.getSchema().getType("VCM1").existsProperty("embedding")).isTrue();
    assertThat(database.getSchema().getType("VCM2").existsProperty("embedding")).isFalse();
    assertThat(constraintNames()).containsExactly("constraint_VCM1_embedding_type");
  }

  @Test
  void aMultiLabelVectorIndexListsNoConstraintAndLeavesNoDeclarationBehind() {
    cypher("CREATE VECTOR INDEX vml FOR (n:VCL1|VCL2) ON n.embedding" + OPTIONS);
    assertThat(constraintNames()).isEmpty();

    cypher("DROP INDEX vml");
    assertThat(database.getSchema().getType("VCL1").existsProperty("embedding")).isFalse();
    assertThat(database.getSchema().getType("VCL2").existsProperty("embedding")).isFalse();
  }

  @Test
  void theDeclarationOfAVectorIndexIsStillItsOwnAfterTheDatabaseIsReopened() {
    cypher("CREATE VECTOR INDEX vp FOR (n:VCP) ON n.embedding" + OPTIONS);

    reopenDatabase();

    assertThat(constraintNames()).isEmpty();
    cypher("DROP INDEX vp");
    assertThat(database.getSchema().getType("VCP").existsProperty("embedding")).isFalse();
  }

  @Test
  void aDropIndexThatChangesNothingLeavesTheDeclarationAlone() {
    cypher("CREATE VECTOR INDEX vx FOR (n:VCX) ON n.embedding" + OPTIONS);

    assertThatThrownBy(() -> cypher("DROP INDEX nobodys")).rootCause().hasMessageContaining("There is no such index");
    cypher("DROP INDEX nobodys IF EXISTS");

    assertThat(database.getSchema().getType("VCX").existsProperty("embedding")).isTrue();
    assertThat(constraintNames()).isEmpty();
  }

  @Test
  void aVectorIndexDroppedBySqlLeavesADeclarationThatIsListedAgain() {
    cypher("CREATE VECTOR INDEX vq FOR (n:VCQ) ON n.embedding" + OPTIONS);
    assertThat(constraintNames()).isEmpty();

    // nothing but the index made it part of the index: once the index is gone, the declaration is a plain property declaration
    database.command("sql", "DROP INDEX vq").close();
    assertThat(constraintNames()).containsExactly("constraint_VCQ_embedding_type");
  }

  @Test
  void aNotNullConstraintOnTheVectorPropertyIsListedButNotTheDeclarationUnderIt() {
    cypher("CREATE VECTOR INDEX vnn FOR (n:VCNN) ON n.embedding" + OPTIONS);
    cypher("CREATE CONSTRAINT nn FOR (n:VCNN) REQUIRE n.embedding IS NOT NULL");

    // what a clearing tool drops: nothing it lists is refused
    assertThat(constraintNames()).containsExactly("nn");
    cypher("DROP CONSTRAINT nn");
    assertThat(constraintNames()).isEmpty();
    cypher("DROP INDEX vnn");
    assertThat(database.getSchema().getType("VCNN").existsProperty("embedding")).isFalse();
  }

  @Test
  void aNotNullConstraintInheritsTheDeclarationWhenTheIndexIsDroppedFirst() {
    cypher("CREATE VECTOR INDEX vnf FOR (n:VCNF) ON n.embedding" + OPTIONS);
    cypher("CREATE CONSTRAINT nnf FOR (n:VCNF) REQUIRE n.embedding IS NOT NULL");

    // the existence constraint still needs the declaration: it stays, as part of that constraint, and no type constraint shows up
    cypher("DROP INDEX vnf");
    assertThat(database.getSchema().getType("VCNF").existsProperty("embedding")).isTrue();
    assertThat(constraintNames()).containsExactly("nnf");

    // nothing is left once the constraint goes, as in Neo4j
    cypher("DROP CONSTRAINT nnf");
    assertThat(constraintNames()).isEmpty();
    assertThat(database.getSchema().getType("VCNF").existsProperty("embedding")).isFalse();
  }

  @Test
  void aDeclarationWithACompressionSettingIsKeptAndListedOnceTheIndexIsDropped() {
    cypher("CREATE VECTOR INDEX vz FOR (n:VCZ) ON n.embedding" + OPTIONS);
    assertThat(constraintNames()).isEmpty();

    // a storage setting does not make the declaration a constraint: it is still the index's while the index exists
    database.getSchema().getType("VCZ").getProperty("embedding").setCompression("fast");
    assertThat(constraintNames()).isEmpty();

    // but the index cannot take it back with the setting on it: it stays, and is listed as the declaration it now is
    cypher("DROP INDEX vz");
    assertThat(constraintNames()).containsExactly("constraint_VCZ_embedding_type");
    assertThat(database.getSchema().getType("VCZ").existsProperty("embedding")).isTrue();
    assertThat(database.getSchema().getType("VCZ").getProperty("embedding").getCompression()).isEqualTo("fast");
  }

  @Test
  void aDeclarationStoredExternallyIsKeptWhenTheIndexIsDropped() {
    cypher("CREATE VECTOR INDEX vy FOR (n:VCY) ON n.embedding" + OPTIONS);
    database.getSchema().getType("VCY").getProperty("embedding").setExternal(true);

    cypher("DROP INDEX vy");
    assertThat(database.getSchema().getType("VCY").existsProperty("embedding")).isTrue();
    assertThat(database.getSchema().getType("VCY").getProperty("embedding").isExternal()).isTrue();
  }

  @Test
  void aPropertyTypeConstraintOnAnIndexFreePropertyIsListedAsBefore() {
    database.command("sql", "CREATE VERTEX TYPE VCS").close();
    database.command("sql", "CREATE PROPERTY VCS.name STRING").close();

    assertThat(constraintNames()).containsExactly("constraint_VCS_name_type");
  }

  private void cypher(final String statement) {
    database.command("opencypher", statement).close();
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
