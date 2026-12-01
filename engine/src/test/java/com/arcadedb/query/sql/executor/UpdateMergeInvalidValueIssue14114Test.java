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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.InvalidArgumentException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #14114: {@code UPDATE ... MERGE <value>} with a value that is not a map is the caller's mistake, refused before anything
 * changes. It was a plain command failure, which every protocol answered as a server fault (HTTP 500).
 */
class UpdateMergeInvalidValueIssue14114Test extends TestHelper {

  @Test
  void aValueThatIsNotAMapIsAnInvalidArgumentAndChangesNothing() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.transaction(() -> database.command("sql", "INSERT INTO P SET a = 1").close());

    for (final String payload : new String[] { "5", "'x'", "[1, 2]", "[{\"a\": 1}, {\"a\": 2}]" }) {
      final Throwable refusal = catchThrowable(() -> database.transaction(() -> database.command("sql", "UPDATE P MERGE " + payload).close()));

      assertThat(refusal).as(payload).isNotNull();
      assertThat(CauseChain.contains(refusal, InvalidArgumentException.class)).as(payload).isTrue();
      assertThat(ErrorCategory.of(refusal)).as(payload).isEqualTo(ErrorCategory.VALIDATION);
      assertThat(refusal).hasMessageContaining("UPDATE MERGE");
    }

    database.transaction(() -> database.command("sql", "UPDATE P MERGE {\"b\": 2}").close());
    try (final ResultSet rs = database.query("sql", "SELECT a, b FROM P")) {
      final Result row = rs.next();
      assertThat(row.<Integer>getProperty("a")).isEqualTo(1);
      assertThat(row.<Integer>getProperty("b")).isEqualTo(2);
    }
  }
}
