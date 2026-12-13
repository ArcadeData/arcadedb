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
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13984: {@code db.index.fulltext.queryNodes} and {@code db.index.vector.queryNodes} with a null argument name it as an invalid argument, as
 * {@code db.index.fulltext.queryRelationships} does (#12809), instead of dereferencing it into a {@code NullPointerException} reported as an internal error.
 */
class CypherIndexQueryNodesNullArgumentIssue13984Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.command("opencypher", "CREATE FULLTEXT INDEX qnx_idx FOR (n:QNX) ON EACH [n.t]").close();
  }

  @Test
  void aNullFullTextIndexNameOrQueryIsAnInvalidArgument() {
    assertThatThrownBy(() -> run("CALL db.index.fulltext.queryNodes(null, 'x') YIELD node RETURN count(node) AS c"))
        .hasRootCauseInstanceOf(InvalidArgumentException.class).hasMessageContaining("indexName cannot be null");
    assertThatThrownBy(() -> run("CALL db.index.fulltext.queryNodes('qnx_idx', null) YIELD node RETURN count(node) AS c"))
        .hasRootCauseInstanceOf(InvalidArgumentException.class).hasMessageContaining("queryString cannot be null");
  }

  @Test
  void aNullVectorIndexNameIsAnInvalidArgument() {
    assertThatThrownBy(() -> run("CALL db.index.vector.queryNodes(null, 3, [1.0, 2.0]) YIELD node RETURN count(node) AS c"))
        .hasRootCauseInstanceOf(InvalidArgumentException.class).hasMessageContaining("indexName cannot be null");
  }

  @Test
  void theRelationshipsVariantStaysTheReference() {
    assertThatThrownBy(() -> run("CALL db.index.fulltext.queryRelationships(null, 'x') YIELD relationship RETURN count(relationship) AS c"))
        .hasMessageContaining("indexName cannot be null");
  }

  private void run(final String query) {
    // the procedure runs as the rows are read
    try (final ResultSet rs = database.command("opencypher", query)) {
      rs.stream().count();
    }
  }
}
