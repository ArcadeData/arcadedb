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
package com.arcadedb.function.node;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code apoc.node.labels(n)} answers the labels of the node, as {@code labels(n)} does: a node with several labels is stored under a
 * synthetic composite type ({@code Employee~Person}) that encodes the labels and is not one of them, and a virtual node
 * ({@code apoc.create.vNode}) has no schema type at all. Neo4j 5.26 with APOC 5.26.34 answers {@code ['Person','Employee']} for the first
 * and {@code ['A','B']} for the second.
 */
class NodeLabelsMultiLabelTest extends TestHelper {

  @SuppressWarnings("unchecked")
  private List<String> labelsOf(final String cypher, final String column) {
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      assertThat(rs.hasNext()).isTrue();
      return (List<String>) rs.next().getProperty(column);
    }
  }

  @Test
  void multiLabelNodeAnswersItsLabelsNotTheCompositeTypeName() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Person:Employee {name: 'C'})").close());

    final List<String> labels = labelsOf("MATCH (n:Employee) RETURN apoc.node.labels(n) AS l", "l");

    assertThat(labels).containsExactlyInAnyOrder("Employee", "Person");
    assertThat(labels).isEqualTo(labelsOf("MATCH (n:Employee) RETURN labels(n) AS l", "l"));
  }

  @Test
  void nodeOfASubtypeAnswersTheSameLabelsAsLabels() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Animal").close();
      database.command("sql", "CREATE VERTEX TYPE Dog EXTENDS Animal").close();
      database.command("opencypher", "CREATE (:Dog {name: 'rex'})").close();
    });

    final List<String> labels = labelsOf("MATCH (n:Dog) RETURN apoc.node.labels(n) AS l", "l");

    assertThat(labels).containsExactlyInAnyOrder("Animal", "Dog");
    assertThat(labels).isEqualTo(labelsOf("MATCH (n:Dog) RETURN labels(n) AS l", "l"));
  }

  @Test
  void virtualNodeAnswersItsLabels() {
    assertThat(labelsOf("RETURN apoc.node.labels(apoc.create.vNode(['A', 'B'], {k: 1})) AS l", "l")).containsExactlyInAnyOrder("A", "B");
  }
}
