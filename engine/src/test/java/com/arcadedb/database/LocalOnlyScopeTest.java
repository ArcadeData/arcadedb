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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.SqlAstInspector;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * @author lvca (l.garulli@arcadedata.com)
 */
class LocalOnlyScopeTest extends TestHelper {

  @Test
  void leavingAnInnerLevelKeepsTheOuterOne() {
    assertThatCode(() -> LocalOnlyScope.check("LOAD CSV")).doesNotThrowAnyException();

    final boolean outer = LocalOnlyScope.enter();
    try {
      final boolean inner = LocalOnlyScope.enter();
      LocalOnlyScope.exit(inner);

      assertThatThrownBy(() -> LocalOnlyScope.check("LOAD CSV")).isInstanceOf(LocalOnlyScope.RefusedException.class)
          .hasMessageContaining("LOAD CSV").hasMessageContaining("POST");
    } finally {
      LocalOnlyScope.exit(outer);
    }

    assertThatCode(() -> LocalOnlyScope.check("LOAD CSV")).doesNotThrowAnyException();
  }

  @Test
  void aNestedBackupIsEvaluatedOnTheCallingThread() {
    assertThat(isParallelSafe("SELECT FROM V WHERE n IN (SELECT n FROM V)")).isTrue();
    assertThat(isParallelSafe("SELECT FROM V WHERE n = (BACKUP DATABASE)")).isFalse();
    assertThat(isParallelSafe("SELECT FROM V WHERE (PROFILE BACKUP DATABASE) IS NOT NULL")).isFalse();
  }

  private boolean isParallelSafe(final String sql) {
    return SqlAstInspector.isParallelSafe(((DatabaseInternal) database).getStatementCache().get(sql));
  }
}
