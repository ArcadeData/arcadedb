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
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13994: {@code apoc.meta.subGraph(config)} is the meta graph narrowed by the config, as APOC 5.26 answers it (read from a live Neo4j 5.26.33 with
 * APOC): {@code includeLabels} / {@code excludeLabels} keep labels and the relationships between kept labels, {@code includeRels} keeps the listed
 * relationship types, {@code excludeRels} and {@code sample} do not narrow.
 */
class Issue13994ApocMetaSubGraphTest extends TestHelper {
  private static final String CALL =
      "CALL apoc.meta.subGraph(%s) YIELD nodes, relationships RETURN [n IN nodes | apoc.any.property(n, 'name')] AS names, "
          + "[r IN relationships | apoc.any.property(r, 'type')] AS rels, [n IN nodes | apoc.any.property(n, 'count')] AS counts";

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:SGX {a: 1})-[:SGR {w: 1}]->(:SGY {b: 'x'}), (:SGX)-[:SGQ]->(:SGZ)"));
  }

  @Test
  void includeLabelsKeepsTheLabelsAndTheRelationshipsBetweenThem() {
    assertThat(sorted(names("{includeLabels: ['SGX', 'SGY']}"))).containsExactly("SGX", "SGY");
    assertThat(rels("{includeLabels: ['SGX', 'SGY']}")).containsExactly("SGR");
    assertThat(names("{includeLabels: ['SGX']}")).containsExactly("SGX");
    assertThat(rels("{includeLabels: ['SGX']}")).isEmpty();
    assertThat(sorted(names("{labels: ['SGX', 'SGZ']}"))).containsExactly("SGX", "SGZ");
    assertThat(rels("{labels: ['SGX', 'SGZ']}")).containsExactly("SGQ");
  }

  @Test
  void excludeLabelsDropsTheLabelsAndTheirRelationships() {
    assertThat(sorted(names("{excludeLabels: ['SGX']}"))).containsExactly("SGY", "SGZ");
    assertThat(rels("{excludeLabels: ['SGX']}")).isEmpty();
    assertThat(sorted(names("{excludes: ['SGZ']}"))).containsExactly("SGX", "SGY");
    assertThat(rels("{excludes: ['SGZ']}")).containsExactly("SGR");
  }

  @Test
  void includeRelsKeepsTheTypesAndEveryNodeAndExcludeRelsDoesNotNarrow() {
    assertThat(sorted(names("{includeRels: ['SGQ']}"))).containsExactly("SGX", "SGY", "SGZ");
    assertThat(rels("{includeRels: ['SGQ']}")).containsExactly("SGQ");
    assertThat(rels("{rels: ['SGR']}")).containsExactly("SGR");
    assertThat(sorted(rels("{excludeRels: ['SGR']}"))).containsExactly("SGQ", "SGR");
    assertThat(sorted(rels("{sample: 1}"))).containsExactly("SGQ", "SGR");
  }

  @Test
  void anEmptyOrAbsentConfigIsTheWholeMetaGraphWithTheCountsOfMetaGraph() {
    assertThat(sorted(names("{}"))).containsExactly("SGX", "SGY", "SGZ");
    assertThat(sorted(rels("{}"))).containsExactly("SGQ", "SGR");
    assertThat(value("CALL apoc.meta.subGraph() YIELD nodes RETURN size(nodes) AS v")).isEqualTo(3L);
    assertThat(value("CALL apoc.meta.subGraph({}) YIELD nodes RETURN [n IN nodes WHERE apoc.any.property(n, 'name') = 'SGX' | apoc.any.property(n, 'count')][0] AS v"))
        .isEqualTo(2L);
    // meta.graph still ignores the config, as APOC does
    assertThat(value("CALL apoc.meta.graph({includeLabels: ['SGX']}) YIELD nodes RETURN size(nodes) AS v")).isEqualTo(3L);
  }

  private List<Object> names(final String config) {
    return row(config).getProperty("names");
  }

  private List<Object> rels(final String config) {
    return row(config).getProperty("rels");
  }

  private com.arcadedb.query.sql.executor.Result row(final String config) {
    try (final ResultSet rs = database.query("opencypher", CALL.formatted(config))) {
      return rs.next();
    }
  }

  private static List<Object> sorted(final List<Object> list) {
    return list.stream().sorted().toList();
  }

  private Object value(final String query) {
    try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
      return rs.next().getProperty("v");
    }
  }
}
