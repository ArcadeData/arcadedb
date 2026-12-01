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

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13983: a dynamic label {@code $(expr)} that is null, or a list with a null entry, is a type error in CREATE, MERGE, SET and REMOVE, as it
 * is in Neo4j 5.26.33 and on the read paths (#12338). It contributed no label: a missing parameter created an unlabelled node and made
 * {@code MERGE (n:$($label) {id: 5})} match a node of any label.
 */
class CypherDynamicLabelNullWriteIssue13983Test extends TestHelper {
  private static final Map<String, Object> NULL_LABEL = Collections.singletonMap("l", null);
  private static final Map<String, Object> NULL_ENTRY = Map.of("l", Arrays.asList("DNW1", null));

  @Test
  void createRefusesANullAndCreatesNothing() {
    database.command("opencypher", "CREATE (:DNW0 {id: 5})").close();
    assertThatThrownBy(() -> run("CREATE (n:$($l)) RETURN labels(n) AS v", NULL_LABEL)).hasMessageContaining("null");
    assertThatThrownBy(() -> run("CREATE (n:$($l)) RETURN labels(n) AS v", NULL_ENTRY)).hasMessageContaining("null");
    assertThat(count("MATCH (n) RETURN count(n) AS v")).isEqualTo(1L);
  }

  @Test
  void mergeRefusesANullInsteadOfMatchingANodeOfAnyLabel() {
    database.command("opencypher", "CREATE (:DNW0 {id: 5})").close();
    assertThatThrownBy(() -> run("MERGE (n:$($l) {id: 5}) RETURN labels(n) AS v", NULL_LABEL)).hasMessageContaining("null");
    assertThatThrownBy(() -> run("MERGE (n:$($l) {id: 5}) RETURN labels(n) AS v", Map.of("l", Arrays.asList("DNW0", null))))
        .hasMessageContaining("null");
    assertThat(run("MATCH (n) RETURN labels(n) AS v", Map.of())).containsExactly(List.of("DNW0"));
    assertThat(count("MATCH (n) RETURN count(n) AS v")).isEqualTo(1L);
  }

  @Test
  void setAndRemoveRefuseANullAndChangeNothing() {
    database.command("opencypher", "CREATE (:DNW0 {id: 5})").close();
    assertThatThrownBy(() -> run("MATCH (n:DNW0) SET n:$($l) RETURN labels(n) AS v", NULL_LABEL)).hasMessageContaining("null");
    assertThatThrownBy(() -> run("MATCH (n:DNW0) SET n:$($l) RETURN labels(n) AS v", NULL_ENTRY)).hasMessageContaining("null");
    assertThatThrownBy(() -> run("MATCH (n:DNW0) REMOVE n:$($l) RETURN labels(n) AS v", NULL_LABEL)).hasMessageContaining("null");
    assertThatThrownBy(() -> run("MATCH (n:DNW0) REMOVE n:$($l) RETURN labels(n) AS v", Map.of("l", Arrays.asList("DNW0", null)))).hasMessageContaining("null");
    assertThat(run("MATCH (n) RETURN labels(n) AS v", Map.of())).containsExactly(List.of("DNW0"));
  }

  @Test
  void validValuesAndTheEmptyListStillWork() {
    assertThat(run("CREATE (n:$($l)) RETURN labels(n) AS v", Map.of("l", "DNW2"))).containsExactly(List.of("DNW2"));
    assertThat(run("CREATE (n:$($l)) RETURN labels(n) AS v", Map.of("l", List.of("DNW3", "DNW4")))).hasSize(1);
    assertThat(run("CREATE (n:DNW5:$($l)) RETURN size(labels(n)) AS v", Map.of("l", List.of()))).containsExactly(1L);
    assertThat(run("MATCH (n:DNW2) SET n:$($l) RETURN size(labels(n)) AS v", Map.of("l", List.of()))).containsExactly(1L);
  }

  private long count(final String query) {
    return ((Number) run(query, Map.of()).getFirst()).longValue();
  }

  private List<Object> run(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.command("opencypher", query, params)) {
      return rs.stream().map(row -> row.<Object>getProperty("v")).toList();
    }
  }
}
