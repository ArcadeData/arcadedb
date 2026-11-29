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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13808: an unknown namespaced function inside an EXISTS/COUNT/COLLECT body was refused with "cannot contain
 * update clauses" instead of the "Unknown function" Neo4j answers.
 */
class CypherExistsUnknownNamespacedFunctionIssue13808Test extends TestHelper {

  @Test
  void anUnknownNamespacedFunctionInsideExistsIsReportedAsUnknown() {
    assertThatThrownBy(() -> drain("RETURN EXISTS { MATCH (x) WHERE no.such.fn(1) = 1 } AS e"))
        .hasMessageContaining("Unknown function 'no.such.fn'")
        .hasMessageNotContaining("cannot contain update clauses");
  }

  @Test
  void anUnknownApocFunctionInsideExistsIsReportedAsUnknown() {
    assertThatThrownBy(() -> drain("RETURN EXISTS { MATCH (x) WHERE apoc.math.abs(-1) = 1 } AS e"))
        .hasMessageContaining("Unknown function 'apoc.math.abs'")
        .hasMessageNotContaining("cannot contain update clauses");
  }

  @Test
  void anUnknownNamespacedFunctionInsideCountIsReportedAsUnknown() {
    assertThatThrownBy(() -> drain("RETURN COUNT { MATCH (x) WHERE no.such.fn(1) = 1 } AS c"))
        .hasMessageContaining("Unknown function 'no.such.fn'")
        .hasMessageNotContaining("cannot contain update clauses");
  }

  @Test
  void anUnknownNamespacedFunctionInsideCollectIsReportedAsUnknown() {
    assertThatThrownBy(() -> drain("RETURN COLLECT { MATCH (x) WHERE no.such.fn(1) = 1 RETURN x } AS c"))
        .hasMessageContaining("Unknown function 'no.such.fn'")
        .hasMessageNotContaining("cannot contain update clauses");
  }

  /**
   * A {@code CALL} clause target keeps the conservative treatment: a name that resolves to no registered procedure may
   * be a {@code DEFINE FUNCTION} body that writes (issue #6418), and the engine resolves procedure names later than the
   * guard does, so the guard cannot tell an unknown procedure from a write-capable one. The function case is the one
   * this issue is about.
   */
  @Test
  void aCallClauseTargetKeepsTheConservativeTreatment() {
    assertThatThrownBy(() -> drain("RETURN EXISTS { MATCH (x) CALL apoc.no.such.proc() } AS e"))
        .hasMessageContaining("cannot contain update clauses");
  }

  /**
   * The guard is still there for a body that writes: the update clauses it rejects are the ones it must.
   */
  @Test
  void aBodyWithAnUpdateClauseIsStillRefused() {
    for (final String body : new String[] {
        "MATCH (x) WHERE x.id = 1 CREATE (y)",
        "MATCH (x) SET x.v = 1",
        "MATCH (x) DELETE x",
        "MATCH (x) MERGE (y:Issue13808T)",
        "MATCH (x) REMOVE x.v",
        "MATCH (x) FOREACH (y IN [1] | SET x.v = 1)" }) {
      assertThatThrownBy(() -> drain("RETURN EXISTS { " + body + " } AS e"))
          .as("%s must be refused as an update clause", body)
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("cannot contain update clauses");
    }
  }

  private void drain(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext())
        rs.next();
    }
  }
}
