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
 * Issue #13881: a CREATE that follows a label write used a node as the end of the relationship it created through the record the row
 * read, which the label write of a LATER row had already replaced (ArcadeDB rewrites a vertex under the type of its new label
 * set, so the original is deleted): the statement failed with "Cannot create an edge whose source vertex ... was deleted in
 * this transaction", while Neo4j creates the relationships. The MERGE, SET, REMOVE, FOREACH, DELETE and RETURN steps follow a
 * replaced record to its live copy; the CREATE step did not.
 */
class CypherCreateAfterLaterRowLabelWriteIssue13881Test extends TestHelper {

  /** The first row creates the node, the second one matches it and relabels it: the first row's node is replaced after the fact. */
  @Test
  void mergeOnMatchLabelThenCreateRelationshipFromTheNode() {
    final long created = count("UNWIND [0, 0] AS i MERGE (m:C {id: i}) ON MATCH SET m:B CREATE (m)-[:R]->(:X) RETURN count(*) AS c");

    assertThat(created).isEqualTo(2);
    assertThat(labelsOf("MATCH (m {id: 0}) RETURN labels(m) AS l")).containsExactly("B", "C");
    assertThat(count("MATCH (m:C {id: 0})-[:R]->(:X) RETURN count(*) AS c")).isEqualTo(2);
    assertThat(count("MATCH (n:C) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n:X) RETURN count(*) AS c")).isEqualTo(2);
  }

  @Test
  void mergeOnMatchLabelThenCreateRelationshipToTheNode() {
    final long created = count("UNWIND [0, 0] AS i MERGE (m:C {id: i}) ON MATCH SET m:B CREATE (:X)-[:R]->(m) RETURN count(*) AS c");

    assertThat(created).isEqualTo(2);
    assertThat(count("MATCH (:X)-[:R]->(m:B:C {id: 0}) RETURN count(*) AS c")).isEqualTo(2);
    assertThat(count("MATCH (n:C) RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void mergeOnMatchLabelThenCreateRelationshipWithoutAReturn() {
    database.transaction(() -> database.command("opencypher",
        "UNWIND [0, 0] AS i MERGE (m:C {id: i}) ON MATCH SET m:B CREATE (m)-[:R]->(:X)").close());

    assertThat(count("MATCH (m:B:C {id: 0})-[:R]->(:X) RETURN count(*) AS c")).isEqualTo(2);
  }

  /** The node is relabelled by the second row only: a SET with a dynamic label that does not write for the first row. */
  @Test
  void setLabelOfTheSecondRowOnlyThenCreateRelationship() {
    database.transaction(() -> database.command("opencypher", "CREATE (:C {id: 9})").close());

    final long created = count("UNWIND [0, 1] AS i MATCH (m:C {id: 9}) SET m:$(CASE WHEN i = 1 THEN 'B' ELSE 'C' END) "
        + "CREATE (m)-[:R]->(:X) RETURN count(*) AS c");

    assertThat(created).isEqualTo(2);
    assertThat(labelsOf("MATCH (m {id: 9}) RETURN labels(m) AS l")).containsExactly("B", "C");
    assertThat(count("MATCH (m:B:C {id: 9})-[:R]->(:X) RETURN count(*) AS c")).isEqualTo(2);
  }

  @Test
  void setLabelOfTheSecondRowOnlyThenWithThenCreateRelationship() {
    database.transaction(() -> database.command("opencypher", "CREATE (:C {id: 9})").close());

    final long created = count("UNWIND [0, 1] AS i MATCH (m:C {id: 9}) SET m:$(CASE WHEN i = 1 THEN 'B' ELSE 'C' END) "
        + "WITH m CREATE (m)-[:R]->(:X) RETURN count(*) AS c");

    assertThat(created).isEqualTo(2);
    assertThat(count("MATCH (m:B:C {id: 9})-[:R]->(:X) RETURN count(*) AS c")).isEqualTo(2);
  }

  /** Control: a node that no later row relabels, and a label every row writes, were never a problem. */
  @Test
  void relabelledByEveryRowThenCreateRelationship() {
    database.transaction(() -> database.command("opencypher", "CREATE (:C {id: 9})").close());

    final long created = count("UNWIND [0, 1] AS i MATCH (m:C {id: 9}) SET m:B CREATE (m)-[:R]->(:X) RETURN count(*) AS c");

    assertThat(created).isEqualTo(2);
    assertThat(count("MATCH (m:B:C {id: 9})-[:R]->(:X) RETURN count(*) AS c")).isEqualTo(2);
  }

  private long count(final String query) {
    final List<Long> counts = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          counts.add(((Number) rs.next().getProperty("c")).longValue());
      }
    });
    return counts.isEmpty() ? 0 : counts.getFirst();
  }

  private List<String> labelsOf(final String query) {
    final List<String> labels = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      final Result row = rs.next();
      for (final Object label : (List<?>) row.getProperty("l"))
        labels.add(label.toString());
    }
    labels.sort(String::compareTo);
    return labels;
  }
}
