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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14551
 * <p>
 * {@code CREATE ... SET} and {@code MERGE ... ON CREATE SET} of a READONLY property on the node the clause creates are accepted
 * when another property of the type has a DEFAULT, as they are without one. With a DEFAULT the node is saved before the SET, and the
 * SET was refused as an update of the READONLY property.
 */
class Issue14551ReadonlyCreateSetWithDefaultTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE PROPERTY V.r STRING (READONLY)");
    database.command("sql", "CREATE PROPERTY V.d STRING (DEFAULT 'dflt')");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "CREATE (v:V {k: 'a'}) SET v.r = 'x' RETURN v.r AS r, v.d AS d",
      "MERGE (v:V {k: 'a'}) ON CREATE SET v.r = 'x' RETURN v.r AS r, v.d AS d" })
  void aReadonlyPropertySetOnTheCreatedNodeIsAccepted(final String cypher) {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        final var row = rs.next();
        assertThat(row.<String>getProperty("r")).isEqualTo("x");
        assertThat(row.<String>getProperty("d")).isEqualTo("dflt");
      }
    });
    assertThat(stored()).isEqualTo("x");
  }

  @Test
  void aLaterUpdateOfTheReadonlyPropertyIsStillRefused() {
    database.transaction(() -> database.command("opencypher", "CREATE (v:V {k: 'a'}) SET v.r = 'x'").close());

    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (v:V) SET v.r = 'y'").close()))
        .hasStackTraceContaining("immutable");
    assertThat(stored()).isEqualTo("x");
  }

  @Test
  void anUpdateOfAnExistingNodeByMergeOnMatchIsStillRefused() {
    database.transaction(() -> database.command("opencypher", "CREATE (v:V {k: 'a'}) SET v.r = 'x'").close());

    assertThatThrownBy(() -> database.transaction(
        () -> database.command("opencypher", "MERGE (v:V {k: 'a'}) ON CREATE SET v.r = 'z' ON MATCH SET v.r = 'y'").close()))
        .hasStackTraceContaining("immutable");
    assertThat(stored()).isEqualTo("x");
  }

  private String stored() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (v:V) RETURN v.r AS r")) {
      return rs.next().getProperty("r");
    }
  }
}
