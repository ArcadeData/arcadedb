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
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.executor.EdgeIndexSeedPlanner;
import com.arcadedb.query.opencypher.executor.operators.EdgeIndexSeek;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14060: a plan that seeks the relationships of a type through an index the schema no longer offers is refused with the
 * {@link StaleIndexException} that plans the statement again, not with the {@code SchemaException} the schema's lookup of a missing
 * name raises, which no retry recognizes.
 */
class CypherEdgeIndexSeekStaleIndexIssue14060Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE Entity");
    database.command("sql", "CREATE EDGE TYPE REL");
    database.command("sql", "CREATE PROPERTY REL.k INTEGER");
  }

  @Test
  void anEdgeIndexNoLongerOfferedIsRefusedAsStale() {
    final EdgeIndexSeek seek = new EdgeIndexSeek(
        List.of(new EdgeIndexSeedPlanner.TypeSeek("REL", "no_such_index", new String[] { "k" }, new Object[] { 2 }, false)),
        Direction.OUT, "s", "r", "o", EdgeIndexSeedPlanner.EndpointFilter.NONE, EdgeIndexSeedPlanner.EndpointFilter.NONE,
        database.getSchema(), 1.0, 1L);
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);

    assertThatThrownBy(() -> seek.execute(context, 10).hasNext()).isInstanceOf(StaleIndexException.class)
        .hasMessageContaining("no_such_index");
  }
}
