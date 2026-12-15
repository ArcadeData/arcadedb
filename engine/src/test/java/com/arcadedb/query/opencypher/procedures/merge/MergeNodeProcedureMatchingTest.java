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
package com.arcadedb.query.opencypher.procedures.merge;

import com.arcadedb.TestHelper;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code merge.node} finds the node a MERGE clause finds: values are compared by type, and a node carrying the requested labels is
 * a match whatever other labels it carries.
 * <ul>
 * <li>#14797: the lookup was SQL {@code =}, which converts between types, so {@code {k:'1'}} merged onto {@code {k:1}},
 * {@code {k:7}} onto {@code {k:[7]}}, a text onto a DATE and {@code {k:1.5}} onto {@code {k:'1.5'}}, where MERGE creates a
 * node;</li>
 * <li>#14798: the lookup read the composite type of the requested labels only, so {@code ['X','Y']} missed a
 * {@code (:X:Y:Z)} node (its type's supertypes are X, Y and Z, not {@code X~Y}) and created a duplicate.</li>
 * </ul>
 */
class MergeNodeProcedureMatchingTest extends TestHelper {
  // Regression: #14797
  @Test
  void aValueOfAnotherTypeOfAnUndeclaredPropertyIsNotAMatch() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:A14797 {k:1}), (:B14797 {k:[7]}), (:C14797 {k:date('2020-01-01')}), (:D14797 {k:'1.5'})").close());

    assertThat(merge("['A14797'], {k:'1'}").get("k")).isEqualTo("1");
    assertThat(merge("['B14797'], {k:7}").get("k")).isInstanceOf(Number.class);
    assertThat(merge("['C14797'], {k:'2020-01-01'}").get("k")).isEqualTo("2020-01-01");
    assertThat(merge("['D14797'], {k:1.5}").get("k")).isEqualTo(1.5);

    for (final String type : List.of("A14797", "B14797", "C14797", "D14797"))
      assertThat(database.countType(type, true)).as(type).isEqualTo(2L);
  }

  // Regression: #14797
  @Test
  void theSameValueIsStillAMatchAndNoDuplicateIsCreated() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:E14797 {k:1}), (:F14797 {k:[7]}), (:H14797 {k:'1.5'})").close());

    merge("['E14797'], {k:1}");
    merge("['E14797'], {k:1.0}");
    merge("['F14797'], {k:[7]}");
    merge("['H14797'], {k:'1.5'}");

    for (final String type : List.of("E14797", "F14797", "H14797"))
      assertThat(database.countType(type, true)).as(type).isEqualTo(1L);
  }

  // Regression: #14797
  @Test
  void aConvertingCandidateBeforeTheRealMatchDoesNotHideIt() {
    database.transaction(() -> database.command("opencypher", "CREATE (:I14797 {k:1})").close());
    database.transaction(() -> database.command("opencypher", "CREATE (:I14797 {k:'1'})").close());

    final Vertex node = merge("['I14797'], {k:'1'}");

    assertThat(node.get("k")).isEqualTo("1");
    assertThat(database.countType("I14797", true)).isEqualTo(2L);
  }

  // Regression: #14797
  @Test
  void aDeclaredPropertyMatchesTheValueAWriteConvertsIntoIt() {
    database.getSchema().createVertexType("Int14797").createProperty("k", Type.INTEGER);
    database.getSchema().createVertexType("Str14797").createProperty("k", Type.STRING);
    database.transaction(() -> database.command("opencypher", "CREATE (:Int14797 {k:5}), (:Str14797 {k:'1'})").close());

    merge("['Int14797'], {k:'5'}");
    merge("['Str14797'], {k:1}");

    assertThat(database.countType("Int14797", true)).isEqualTo(1L);
    assertThat(database.countType("Str14797", true)).isEqualTo(1L);
  }

  // Regression: #14797
  @Test
  void anIndexedPropertyStillMatchesByType() {
    final VertexType type = database.getSchema().createVertexType("Idx14797");
    type.createProperty("k", Type.STRING);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k");
    database.transaction(() -> database.command("opencypher", "CREATE (:Idx14797 {k:'a'}), (:Idx14797 {k:'b'})").close());

    assertThat(merge("['Idx14797'], {k:'b'}").get("k")).isEqualTo("b");
    assertThat(database.countType("Idx14797", true)).isEqualTo(2L);
  }

  // Regression: #14798
  @Test
  void aNodeCarryingMoreLabelsIsAMatch() {
    database.transaction(() -> database.command("opencypher", "CREATE (:X14798:Y14798:Z14798 {k:1})").close());

    final Vertex node = merge("['X14798', 'Y14798'], {k:1}");
    assertThat(Labels.getLabels(node)).containsExactlyInAnyOrder("X14798", "Y14798", "Z14798");

    merge("['Y14798', 'X14798'], {k:1}");
    assertThat(database.countType("X14798", true)).isEqualTo(1L);
  }

  // Regression: #14798
  @Test
  void aNodeMissingOneOfTheLabelsIsNotAMatch() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P14798 {k:1}), (:Q14798 {k:1})").close());

    final Vertex node = merge("['P14798', 'Q14798'], {k:1}");

    assertThat(Labels.getLabels(node)).containsExactlyInAnyOrder("P14798", "Q14798");
    assertThat(database.countType("P14798", true)).isEqualTo(2L);
    assertThat(database.countType("Q14798", true)).isEqualTo(2L);
  }

  // Regression: #14798
  /** The node with exactly the requested labels and one carrying more both exist: one of them is returned, none is created. */
  @Test
  void aNodeIsFoundInEveryTypeCarryingTheLabels() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:M14798:N14798 {k:1}), (:M14798:N14798:O14798 {k:2}), (:M14798:N14798:R14798 {k:3}), (:M14798 {k:4})").close());

    assertThat(Labels.getLabels(merge("['M14798', 'N14798'], {k:1}"))).containsExactlyInAnyOrder("M14798", "N14798");
    assertThat(Labels.getLabels(merge("['M14798', 'N14798'], {k:2}"))).containsExactlyInAnyOrder("M14798", "N14798", "O14798");
    assertThat(Labels.getLabels(merge("['N14798', 'M14798'], {k:3}"))).containsExactlyInAnyOrder("M14798", "N14798", "R14798");
    assertThat(database.countType("M14798", true)).isEqualTo(4L);

    // k:4 is carried by a node with the first label only: not a match
    assertThat(Labels.getLabels(merge("['M14798', 'N14798'], {k:4}"))).containsExactlyInAnyOrder("M14798", "N14798");
    assertThat(database.countType("M14798", true)).isEqualTo(5L);
  }

  // Regression: #14798
  /** A type declared as extending the composite type is reached by the query of the composite, and read once. */
  @Test
  void aNodeOfATypeExtendingTheCompositeTypeIsAMatch() {
    database.transaction(() -> database.command("opencypher", "CREATE (:S14798:T14798 {k:0})").close());
    database.command("sql", "CREATE VERTEX TYPE Sub14798 EXTENDS `S14798~T14798`").close();
    database.transaction(() -> database.newVertex("Sub14798").set("k", 1).save());

    final Vertex node = merge("['T14798', 'S14798'], {k:1}");

    assertThat(node.getTypeName()).isEqualTo("Sub14798");
    assertThat(database.countType("S14798", true)).isEqualTo(2L);
  }

  // Regression: #14798
  /** The index of the second label, and the one of a wider composite type, answer whatever the order of the labels. */
  @Test
  void anIndexOnAnyOfTheLabelsStillFindsTheNode() {
    final VertexType second = database.getSchema().createVertexType("V14798");
    second.createProperty("k", Type.INTEGER);
    second.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "k");
    database.getSchema().createVertexType("U14798");
    database.transaction(() -> database.command("opencypher",
        "CREATE (:U14798:V14798 {k:1}), (:U14798:V14798:W14798 {k:2}), (:U14798 {k:2})").close());

    assertThat(Labels.getLabels(merge("['U14798', 'V14798'], {k:1}"))).containsExactlyInAnyOrder("U14798", "V14798");
    assertThat(Labels.getLabels(merge("['U14798', 'V14798'], {k:2}"))).containsExactlyInAnyOrder("U14798", "V14798", "W14798");
    assertThat(Labels.getLabels(merge("['V14798', 'U14798'], {k:2}"))).containsExactlyInAnyOrder("U14798", "V14798", "W14798");
    // a unique index on V14798.k: a duplicate would have been refused, a new key is created
    assertThat(Labels.getLabels(merge("['U14798', 'V14798'], {k:3}"))).containsExactlyInAnyOrder("U14798", "V14798");
    assertThat(database.countType("V14798", true)).isEqualTo(3L);
    assertThat(database.countType("U14798", true)).isEqualTo(4L);
  }

  private Vertex merge(final String arguments) {
    try (final ResultSet resultSet = database.command("opencypher", "CALL merge.node(" + arguments + ") YIELD node RETURN node")) {
      assertThat(resultSet.hasNext()).isTrue();
      return resultSet.next().getProperty("node");
    }
  }
}
