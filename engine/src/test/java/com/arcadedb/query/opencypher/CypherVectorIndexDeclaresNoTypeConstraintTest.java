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
 * A vector index declares its property as an array of floats; that declaration is part of the index, not a property type constraint, as in
 * Neo4j where the index creates no constraint. It was listed as {@code constraint_<Label>_<property>_type} and could not be dropped while
 * the index existed, so a tool that clears the schema by dropping every constraint and then every index (neomodel's test fixtures)
 * failed (issues #13725, #14412). The declaration goes back with the index unless the user, a constraint or a setting holds it.
 */
class CypherVectorIndexDeclaresNoTypeConstraintTest extends TestHelper {
  private static final String OPTIONS = " OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}";
  private static final String VECTOR = "CREATE VECTOR INDEX v_d FOR (n:D) ON n.e "
      + "OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}";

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

  // Regression: #13725
  @Test
  void theDeclarationOfAVectorIndexIsNotAConstraint() {
    cypher(VECTOR);

    assertThat(database.getSchema().getType("D").getProperty("e").getType()).isEqualTo(Type.ARRAY_OF_FLOATS);
    assertThat(rows("SHOW CONSTRAINTS")).isEmpty();
    assertThat(rows("SHOW INDEXES YIELD name, type")).extracting(r -> r.get("name")).containsExactly("v_d");
    // nothing listed, so nothing to drop under the name it used to be listed by
    assertThatThrownBy(() -> cypher("DROP CONSTRAINT constraint_D_e_type")).hasStackTraceContaining("No such constraint");
    assertThat(database.getSchema().getType("D").existsProperty("e")).isTrue();
  }

  // Regression: #13725
  @Test
  void dropIndexTakesTheDeclarationBack() {
    cypher(VECTOR);
    cypher("DROP INDEX v_d");

    assertThat(database.getSchema().getType("D").existsProperty("e")).isFalse();
    assertThat(rows("SHOW CONSTRAINTS")).isEmpty();
    // the property is undeclared again, so any value is accepted, as in Neo4j
    cypher("CREATE (:D {e: 'x'})");
    cypher("CREATE (:D {e: 5})");
    assertThat(rows("MATCH (n:D) RETURN n.e AS e")).extracting(r -> String.valueOf(r.get("e"))).containsExactlyInAnyOrder("5", "x");
  }

  // Regression: #13725
  @Test
  void aTypeConstraintDeclaredFirstKeepsTheDeclarationAfterDropIndex() {
    cypher("CREATE CONSTRAINT vec_type FOR (n:D) REQUIRE n.e IS :: LIST<FLOAT NOT NULL>");
    cypher(VECTOR);
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).extracting(r -> r.get("name")).containsExactly("vec_type");

    cypher("DROP INDEX v_d");
    assertThat(database.getSchema().getType("D").existsProperty("e")).isTrue();
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).extracting(r -> r.get("name")).containsExactly("vec_type");
  }

  // Regression: #13725
  @Test
  void aVectorIndexOverSeveralLabelsDeclaresAndTakesBackEachProperty() {
    cypher("CREATE VECTOR INDEX mv FOR (n:M1|M2) ON n.e OPTIONS {indexConfig: {`vector.dimensions`: 3, "
        + "`vector.similarity_function`: 'cosine'}}");
    assertThat(rows("SHOW CONSTRAINTS")).isEmpty();
    assertThat(database.getSchema().getType("M1").existsProperty("e")).isTrue();

    cypher("DROP INDEX mv");
    assertThat(database.getSchema().getType("M1").existsProperty("e")).isFalse();
    assertThat(database.getSchema().getType("M2").existsProperty("e")).isFalse();
    assertThat(rows("SHOW CONSTRAINTS")).isEmpty();
  }

  // Regression: #13725
  @Test
  void aPlainIndexDeclaresNothingAndNothingChanges() {
    cypher("CREATE INDEX idx_a FOR (n:A) ON (n.p)");
    assertThat(rows("SHOW CONSTRAINTS")).isEmpty();
    cypher("DROP INDEX idx_a");
    assertThat(rows("SHOW CONSTRAINTS")).isEmpty();
  }

  // Regression: #13725
  @Test
  void aMarkerLeftByASqlDropIsNotRevivedByAnIndexOfTheSameNameOnAnotherType() {
    cypher(VECTOR);
    // a drop outside Cypher leaves the declaration (and the marker) behind: the declaration is the user's from now on
    database.command("sql", "DROP INDEX `v_d`");
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).extracting(r -> r.get("name")).containsExactly("constraint_D_e_type");

    cypher("CREATE VECTOR INDEX v_d FOR (n:E) ON n.e "
        + "OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}");
    // the new index is on E: the marker D kept from the old one claims nothing
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).extracting(r -> r.get("name")).containsExactly("constraint_D_e_type");

    cypher("DROP INDEX v_d");
    assertThat(database.getSchema().getType("E").existsProperty("e")).isFalse();
    assertThat(database.getSchema().getType("D").existsProperty("e")).isTrue();
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).extracting(r -> r.get("name")).containsExactly("constraint_D_e_type");
  }

  // Regression: #13725
  @Test
  void aMarkerLeftByASqlDropIsClearedByTheNextIndexOfTheType() {
    cypher(VECTOR);
    database.command("sql", "DROP INDEX `v_d`");
    cypher("CREATE VECTOR INDEX v_d2 FOR (n:D) ON n.f "
        + "OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}");

    assertThat(database.getSchema().getType("D").getCustomKeys()).containsExactly(
        "cypher.index.declared.v_d2");
  }

  // Regression: #13725
  @Test
  void aDeclarationThatCarriesMoreThanItsTypeStaysAfterDropIndex() {
    cypher(VECTOR);
    database.command("sql", "ALTER PROPERTY D.e MANDATORY true");

    cypher("DROP INDEX v_d");
    assertThat(database.getSchema().getType("D").existsProperty("e")).isTrue();
    assertThat(database.getSchema().getType("D").getProperty("e").isMandatory()).isTrue();
  }

  // Regression: #13725
  @Test
  void aFailedVectorIndexOverSeveralLabelsLeavesNoMarker() {
    database.command("sql", "CREATE VERTEX TYPE F2");
    // an index of another shape on the second label: the first label's index is built, then the statement is refused
    database.command("sql", "CREATE PROPERTY F2.e ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON F2 (e) LSM_VECTOR METADATA {dimensions: 4, similarity: 'COSINE'}");

    assertThatThrownBy(() -> cypher("CREATE VECTOR INDEX fv FOR (n:F1|F2) ON n.e OPTIONS {indexConfig: {"
        + "`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}")).isInstanceOf(RuntimeException.class);

    assertThat(database.getSchema().existsType("F1")).isTrue();
    assertThat(database.getSchema().getType("F1").existsProperty("e")).isFalse();
    assertThat(database.getSchema().getType("F1").getCustomKeys()).noneMatch(k -> k.startsWith("cypher.index.declared."));
  }

  // Regression: #13725
  @Test
  void anIndexRecreatedOverTheDeclarationASqlDropLeftDoesNotTakeItOver() {
    cypher(VECTOR);
    database.command("sql", "DROP INDEX `v_d`");
    // the property is declared already, so the new index declares nothing: the old marker must not count for it
    cypher(VECTOR);
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).extracting(r -> r.get("name")).containsExactly("constraint_D_e_type");

    cypher("DROP INDEX v_d");
    assertThat(database.getSchema().getType("D").existsProperty("e")).isTrue();
  }

  // Regression: #13725
  @Test
  void aFailedIfNotExistsOverSeveralLabelsKeepsTheMarkerOfTheIndexItReused() {
    cypher("CREATE VECTOR INDEX v1 FOR (n:R1) ON n.e "
        + "OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}");
    database.command("sql", "CREATE VERTEX TYPE R2");
    database.command("sql", "CREATE PROPERTY R2.e ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON R2 (e) LSM_VECTOR METADATA {dimensions: 4, similarity: 'COSINE'}");

    assertThatThrownBy(() -> cypher("CREATE VECTOR INDEX rv IF NOT EXISTS FOR (n:R1|R2) ON n.e OPTIONS {indexConfig: {"
        + "`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}")).isInstanceOf(RuntimeException.class);

    // v1 is still there, so its declaration is still part of it
    assertThat(database.getSchema().existsIndex("v1")).isTrue();
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).extracting(r -> r.get("name")).containsExactly("constraint_R2_e_type");
    cypher("DROP INDEX v1");
    assertThat(database.getSchema().getType("R1").existsProperty("e")).isFalse();
  }

  // Regression: #13725
  @Test
  void aDeclarationWithCustomMetadataStaysAfterDropIndex() {
    cypher(VECTOR);
    database.command("sql", "ALTER PROPERTY D.e CUSTOM note = 'kept'");

    cypher("DROP INDEX v_d");
    assertThat(database.getSchema().getType("D").existsProperty("e")).isTrue();
    assertThat(database.getSchema().getType("D").getProperty("e").getCustomValue("note")).isEqualTo("kept");
  }

  // Regression: #13725
  @Test
  void aMultiLabelDropFindsTheMarkerOfAMemberIndexAlreadyGone() {
    cypher("CREATE VECTOR INDEX mv FOR (n:M1|M2) ON n.e OPTIONS {indexConfig: {`vector.dimensions`: 3, "
        + "`vector.similarity_function`: 'cosine'}}");
    final String member = database.getSchema().getType("M1").getIndexesByProperties("e").iterator().next().getName();
    // what a drop that failed half-way leaves: one member index gone, the logical index still registered
    database.getSchema().dropIndex(member);

    cypher("DROP INDEX mv");
    assertThat(database.getSchema().getType("M1").existsProperty("e")).isFalse();
    assertThat(database.getSchema().getType("M2").existsProperty("e")).isFalse();
  }

  // Regression: #13725
  @Test
  void aNewIndexKeepsTheMarkerAHalfDoneMultiLabelDropStillNeeds() {
    cypher("CREATE VECTOR INDEX mv FOR (n:M1|M2) ON n.e OPTIONS {indexConfig: {`vector.dimensions`: 3, "
        + "`vector.similarity_function`: 'cosine'}}");
    final String member = database.getSchema().getType("M1").getIndexesByProperties("e").iterator().next().getName();
    database.getSchema().dropIndex(member);
    cypher("CREATE INDEX idx_m1 FOR (n:M1) ON (n.p)");

    cypher("DROP INDEX mv");
    assertThat(database.getSchema().getType("M1").existsProperty("e")).isFalse();
  }

  // Regression: #13725
  @Test
  void aPropertyDeclaredAgainWithAnotherTypeIsNotTakenBack() {
    cypher("CREATE VECTOR INDEX mv FOR (n:M1|M2) ON n.e OPTIONS {indexConfig: {`vector.dimensions`: 3, "
        + "`vector.similarity_function`: 'cosine'}}");
    final String member = database.getSchema().getType("M1").getIndexesByProperties("e").iterator().next().getName();
    database.getSchema().dropIndex(member);
    database.command("sql", "DROP PROPERTY M1.e");
    database.command("sql", "CREATE PROPERTY M1.e STRING");

    cypher("DROP INDEX mv");
    assertThat(database.getSchema().getType("M1").getProperty("e").getType()).isEqualTo(Type.STRING);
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
