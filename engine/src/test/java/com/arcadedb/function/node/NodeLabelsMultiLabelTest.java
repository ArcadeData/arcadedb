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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14657: {@code apoc.node.labels(n)} read the type of the vertex and its direct supertypes, so a node with several
 * labels answered the synthetic composite type name ({@code Employee~Person}) as a label, and a virtual node, which has no
 * type, failed with a {@code NullPointerException}. It answers what {@code labels(n)} answers.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class NodeLabelsMultiLabelTest {
  private Database database;

  @BeforeEach
  void setup() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/test-issue14657-node-labels");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Animal").close();
      database.command("sql", "CREATE VERTEX TYPE Mammal EXTENDS Animal").close();
      database.command("sql", "CREATE VERTEX TYPE Dog EXTENDS Mammal").close();
      database.command("opencypher", "CREATE (:Person:Employee {name: 'C'}), (:Dog {name: 'rex'}), (:Solo {name: 's'})").close();
    });
  }

  @AfterEach
  void teardown() {
    if (database != null)
      database.drop();
  }

  @Test
  void aNodeWithSeveralLabelsAnswersItsLabelsAndNotTheCompositeTypeName() {
    assertThat(labels("MATCH (n:Employee) RETURN apoc.node.labels(n) AS l")).containsExactly("Employee", "Person");
    assertThat(labels("MATCH (n:Employee) RETURN node.labels(n) AS l")).isEqualTo(labels("MATCH (n:Employee) RETURN labels(n) AS l"));
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (n:Employee) RETURN size([l IN apoc.node.labels(n) WHERE l <> 'Person']) AS others")) {
      assertThat(rs.next().<Number>getProperty("others").intValue()).isEqualTo(1);
    }
  }

  @Test
  void anInheritedLabelIsAnsweredAtEveryDepth() {
    assertThat(labels("MATCH (n:Dog) RETURN apoc.node.labels(n) AS l")).containsExactly("Animal", "Dog", "Mammal");
    assertThat(labels("MATCH (n:Solo) RETURN apoc.node.labels(n) AS l")).containsExactly("Solo");
  }

  @Test
  void aVirtualNodeAnswersItsOwnLabels() {
    assertThat(labels("RETURN apoc.node.labels(apoc.create.vNode(['A', 'B'], {k: 1})) AS l")).containsExactly("A", "B");
  }

  @Test
  void theSqlFormAgrees() {
    try (final ResultSet rs = database.query("sql", "SELECT node.labels(@this) AS l FROM `Employee~Person`")) {
      assertThat(rs.next().<List<String>>getProperty("l")).containsExactly("Employee", "Person");
    }
  }

  private List<String> labels(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().getProperty("l");
    }
  }
}
