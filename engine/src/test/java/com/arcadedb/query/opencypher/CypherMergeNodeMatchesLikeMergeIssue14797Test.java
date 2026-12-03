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
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for {@code merge.node} finding the node a MERGE clause finds:
 * <ul>
 * <li>issue #14797: the lookup was SQL {@code =}, which converts between types, so {@code {k:'1'}} merged onto {@code {k:1}},
 * {@code {k:7}} onto {@code {k:[7]}}, a text onto a DATE and {@code {k:1.5}} onto {@code {k:'1.5'}}, where MERGE creates a
 * node;</li>
 * <li>issue #14798: the lookup read the composite type of the requested labels only, so {@code ['X','Y']} missed a
 * {@code (:X:Y:Z)} node (its type's supertypes are X, Y and Z, not {@code X~Y}) and created a duplicate.</li>
 * </ul>
 */
class CypherMergeNodeMatchesLikeMergeIssue14797Test extends TestHelper {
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

  @Test
  void aConvertingCandidateBeforeTheRealMatchDoesNotHideIt() {
    database.transaction(() -> database.command("opencypher", "CREATE (:I14797 {k:1})").close());
    database.transaction(() -> database.command("opencypher", "CREATE (:I14797 {k:'1'})").close());

    final Vertex node = merge("['I14797'], {k:'1'}");

    assertThat(node.get("k")).isEqualTo("1");
    assertThat(database.countType("I14797", true)).isEqualTo(2L);
  }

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

  @Test
  void anIndexedPropertyStillMatchesByType() {
    final VertexType type = database.getSchema().createVertexType("Idx14797");
    type.createProperty("k", Type.STRING);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k");
    database.transaction(() -> database.command("opencypher", "CREATE (:Idx14797 {k:'a'}), (:Idx14797 {k:'b'})").close());

    assertThat(merge("['Idx14797'], {k:'b'}").get("k")).isEqualTo("b");
    assertThat(database.countType("Idx14797", true)).isEqualTo(2L);
  }

  @Test
  void aNodeCarryingMoreLabelsIsAMatch() {
    database.transaction(() -> database.command("opencypher", "CREATE (:X14798:Y14798:Z14798 {k:1})").close());

    final Vertex node = merge("['X14798', 'Y14798'], {k:1}");
    assertThat(Labels.getLabels(node)).containsExactlyInAnyOrder("X14798", "Y14798", "Z14798");

    merge("['Y14798', 'X14798'], {k:1}");
    assertThat(database.countType("X14798", true)).isEqualTo(1L);
  }

  @Test
  void aNodeMissingOneOfTheLabelsIsNotAMatch() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P14798 {k:1}), (:Q14798 {k:1})").close());

    final Vertex node = merge("['P14798', 'Q14798'], {k:1}");

    assertThat(Labels.getLabels(node)).containsExactlyInAnyOrder("P14798", "Q14798");
    assertThat(database.countType("P14798", true)).isEqualTo(2L);
    assertThat(database.countType("Q14798", true)).isEqualTo(2L);
  }

  private Vertex merge(final String arguments) {
    try (final ResultSet resultSet = database.command("opencypher", "CALL merge.node(" + arguments + ") YIELD node RETURN node")) {
      assertThat(resultSet.hasNext()).isTrue();
      return resultSet.next().getProperty("node");
    }
  }
}
