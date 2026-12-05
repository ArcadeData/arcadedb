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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * apoc.bitwise.op, apoc.scoring.existence/pareto and
 * apoc.label.exists, each answer taken from Neo4j 5.26.33 with APOC (cases Neo4j refuses by its static types, which ArcadeDB coerces, are left
 * out).
 */
class CypherApocScoringBitwiseLabelTest extends TestHelper {
  private static final Object[][] VALUES = {
        { "apoc.bitwise.op(6, '&', 3)", 2L },
        { "apoc.bitwise.op(-1, '&', 1)", 1L },
        { "apoc.bitwise.op(1, '&', 64)", 0L },
        { "apoc.bitwise.op(5, '&', null)", null },
        { "apoc.bitwise.op(null, '&', 5)", null },
        { "apoc.bitwise.op(-8, '&', 1)", 0L },
        { "apoc.bitwise.op(6, '|', 3)", 7L },
        { "apoc.bitwise.op(-1, '|', 1)", -1L },
        { "apoc.bitwise.op(1, '|', 64)", 65L },
        { "apoc.bitwise.op(5, '|', null)", null },
        { "apoc.bitwise.op(null, '|', 5)", null },
        { "apoc.bitwise.op(-8, '|', 1)", -7L },
        { "apoc.bitwise.op(6, '^', 3)", 5L },
        { "apoc.bitwise.op(-1, '^', 1)", -2L },
        { "apoc.bitwise.op(1, '^', 64)", 65L },
        { "apoc.bitwise.op(5, '^', null)", null },
        { "apoc.bitwise.op(null, '^', 5)", null },
        { "apoc.bitwise.op(-8, '^', 1)", -7L },
        { "apoc.bitwise.op(6, '~', 3)", -7L },
        { "apoc.bitwise.op(-1, '~', 1)", 0L },
        { "apoc.bitwise.op(1, '~', 64)", -2L },
        { "apoc.bitwise.op(5, '~', null)", -6L },
        { "apoc.bitwise.op(null, '~', 5)", null },
        { "apoc.bitwise.op(-8, '~', 1)", 7L },
        { "apoc.bitwise.op(6, '<<', 3)", 48L },
        { "apoc.bitwise.op(-1, '<<', 1)", -2L },
        { "apoc.bitwise.op(1, '<<', 64)", 1L },
        { "apoc.bitwise.op(5, '<<', null)", null },
        { "apoc.bitwise.op(null, '<<', 5)", null },
        { "apoc.bitwise.op(-8, '<<', 1)", -16L },
        { "apoc.bitwise.op(6, '>>', 3)", 0L },
        { "apoc.bitwise.op(-1, '>>', 1)", -1L },
        { "apoc.bitwise.op(1, '>>', 64)", 1L },
        { "apoc.bitwise.op(5, '>>', null)", null },
        { "apoc.bitwise.op(null, '>>', 5)", null },
        { "apoc.bitwise.op(-8, '>>', 1)", -4L },
        { "apoc.bitwise.op(6, '>>>', 3)", 0L },
        { "apoc.bitwise.op(-1, '>>>', 1)", 9223372036854775807L },
        { "apoc.bitwise.op(1, '>>>', 64)", 1L },
        { "apoc.bitwise.op(5, '>>>', null)", null },
        { "apoc.bitwise.op(null, '>>>', 5)", null },
        { "apoc.bitwise.op(-8, '>>>', 1)", 9223372036854775804L },
        { "apoc.bitwise.op(5, 'x', null)", null },
        { "apoc.bitwise.op(null, 'x', 5)", null },
        { "apoc.bitwise.op(6, null, 3)", null },
        { "apoc.bitwise.op(-1, null, 1)", null },
        { "apoc.bitwise.op(1, null, 64)", null },
        { "apoc.bitwise.op(5, null, null)", null },
        { "apoc.bitwise.op(null, null, 5)", null },
        { "apoc.bitwise.op(-8, null, 1)", null },
        { "apoc.scoring.existence(5, true)", 5.0D },
        { "apoc.scoring.existence(5, false)", 0.0D },
        { "apoc.scoring.existence(0, true)", 0.0D },
        { "apoc.scoring.existence(-3, true)", -3.0D },
        { "apoc.scoring.pareto(10, 20, 100, 0)", 0.0D },
        { "apoc.scoring.pareto(10, 20, 100, 1)", 0.0D },
        { "apoc.scoring.pareto(10, 20, 100, 5)", 0.0D },
        { "apoc.scoring.pareto(10, 20, 100, 10)", 55.278640450004204D },
        { "apoc.scoring.pareto(10, 20, 100, 20)", 80.0D },
        { "apoc.scoring.pareto(10, 20, 100, 50)", 98.21114561800017D },
        { "apoc.scoring.pareto(10, 20, 100, 100)", 99.968D },
        { "apoc.scoring.pareto(10, 20, 100, -5)", 0.0D },
        { "apoc.scoring.pareto(0, 20, 100, 25)", 86.62519390047156D },
        { "apoc.scoring.pareto(20, 10, 100, 25)", 98.21114561800017D },
        { "apoc.scoring.pareto(10, 20, 15, 25)", 12.993779085070734D }
  };

  private static final String[] REFUSED = {
      "apoc.bitwise.op(6, 'x', 3)",
      "apoc.bitwise.op(-1, 'x', 1)",
      "apoc.bitwise.op(1, 'x', 64)",
      "apoc.bitwise.op(-8, 'x', 1)",
      "apoc.scoring.existence(null, true)",
      "apoc.scoring.existence(5, null)",
      "apoc.scoring.pareto(10, 20, 100, null)"
  };

  private static final Object[][] LABEL_VALUES = {
        { "apoc.label.exists(a, 'LX')", Boolean.TRUE },
        { "apoc.label.exists(a, 'LZ')", Boolean.FALSE },
        { "apoc.label.exists(null, 'LX')", Boolean.FALSE },
        { "apoc.label.exists(r, 'LREL')", Boolean.TRUE },
        { "apoc.label.exists(r, 'LX')", Boolean.FALSE },
        { "apoc.label.exists(1, 'LX')", Boolean.FALSE },
        { "apoc.label.exists('a', 'LX')", Boolean.FALSE },
        { "apoc.label.exists(a, '')", Boolean.FALSE },
        { "apoc.label.exists(a, 'lx')", Boolean.FALSE },
        { "apoc.label.exists(b, 'LZ')", Boolean.TRUE },
        { "apoc.label.exists([a], 'LX')", Boolean.FALSE }
  };

  private static final String[] LABEL_REFUSED = {
      "apoc.label.exists(a, null)"
  };

  @Test
  void everyAnswerIsNeo4jsAnswer() {
    for (final Object[] row : VALUES) {
      final Object got = single("RETURN " + row[0] + " AS v");
      assertThat(got).as((String) row[0]).isEqualTo(row[1]);
    }
  }

  @Test
  void whatNeo4jRefusesIsRefused() {
    for (final String expression : REFUSED)
      assertThatThrownBy(() -> single("RETURN " + expression + " AS v")).as(expression).isInstanceOf(RuntimeException.class);
  }

  @Test
  void labelExistsAnswersForNodesAndRelationshipTypes() {
    database.command("opencypher", "CREATE (a:LX:LY {id: 1})-[r:LREL]->(b:LZ {id: 2})").close();
    for (final Object[] row : LABEL_VALUES) {
      final Object got = single("MATCH (a:LX)-[r:LREL]->(b:LZ) RETURN " + row[0] + " AS v");
      assertThat(got).as((String) row[0]).isEqualTo(row[1]);
    }
    for (final String expression : LABEL_REFUSED)
      assertThatThrownBy(() -> single("MATCH (a:LX)-[r:LREL]->(b:LZ) RETURN " + expression + " AS v")).as(expression)
          .isInstanceOf(RuntimeException.class);
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }

  @Test
  void aFractionalScoreIsRefusedWhateverTheFlag() {
    assertThatThrownBy(() -> single("RETURN apoc.scoring.existence(0.5, false) AS v")).isInstanceOf(RuntimeException.class);
    assertThatThrownBy(() -> single("RETURN apoc.scoring.existence(0.5, true) AS v")).isInstanceOf(RuntimeException.class);
    assertThat(single("RETURN apoc.scoring.existence(5, false) AS v")).isEqualTo(0.0D);
  }

  @Test
  void labelExistsReadsTheTypeOfAVirtualRelationshipAndTheLabelsOfAVirtualNode() {
    database.command("opencypher", "CREATE (a:LA {id: 1}), (b:LB {id: 2})").close();
    final String match = "MATCH (a:LA), (b:LB) ";
    assertThat(single(match + "WITH apoc.create.vRelationship(a, 'LVREL', {}, b) AS r RETURN apoc.label.exists(r, 'LVREL') AS v")).isEqualTo(Boolean.TRUE);
    assertThat(single(match + "WITH apoc.create.vRelationship(a, 'LVREL', {}, b) AS r RETURN apoc.label.exists(r, 'OTHER') AS v")).isEqualTo(Boolean.FALSE);
    assertThat(single("WITH apoc.create.vNode(['LVN', 'LVM'], {id: 3}) AS n RETURN apoc.label.exists(n, 'LVM') AS v")).isEqualTo(Boolean.TRUE);
    assertThat(single("WITH apoc.create.vNode(['LVN'], {id: 3}) AS n RETURN apoc.label.exists(n, 'LVM') AS v")).isEqualTo(Boolean.FALSE);
  }
}
