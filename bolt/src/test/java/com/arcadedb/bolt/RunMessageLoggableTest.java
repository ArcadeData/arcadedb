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
package com.arcadedb.bolt;

import com.arcadedb.bolt.message.RunMessage;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a RUN may write to a log: a {@code CREATE USER} / {@code ALTER USER} that sets a password is logged without its text and without its parameter
 * values, whatever the statement looks like (issue #13593): no redaction of the text is attempted, so no quote in a comment or in a backquoted name can
 * make one.
 */
class RunMessageLoggableTest {
  @Test
  void everyPasswordStatementIsOmittedWhateverItLooksLike() {
    for (final String statement : new String[] { "CREATE USER alice SET PASSWORD 'secret-pw'", "CREATE USER alice SET PASSWORD   \"secret-pw\"", "CREATE USER alice SET PASSWORD\n'secret-pw' CHANGE NOT REQUIRED",
        "ALTER CURRENT USER SET PASSWORD FROM 'old-pw' TO 'secret-pw'", "CREATE USER alice SET PASSWORD /* rotation */ 'secret-pw'", "CREATE USER alice SET PASSWORD // note\n 'secret-pw'",
        "CREATE USER a /*'*/ SET PASSWORD 'secret-pw' /*'*/", "CREATE USER a -- '\n SET PASSWORD 'secret-pw' --'", "CREATE USER `a'` SET PASSWORD 'secret-pw' SET HOME DATABASE `'b`",
        "create user alice set password 'secret-pw", "CREATE OR REPLACE USER alice SET PASSWORD 'secret-pw'" })
      assertThat(RunMessage.loggable(statement, Map.of("p", "secret-pw"))).as(statement).doesNotContain("secret-pw").doesNotContain("alice")
          .contains("omitted").contains("{p: ***}");
  }

  @Test
  void aPasswordStatementTooLongToBeClassifiedByThePatternIsOmittedToo() {
    final String padded = " ".repeat(5000) + "CREATE USER alice SET PASSWORD $password";
    assertThat(RunMessage.loggable(padded, Map.of("password", "secret-pw"))).doesNotContain("secret-pw").doesNotContain("CREATE USER").contains("omitted");
  }

  @Test
  void anOrdinaryStatementIsLoggedAsItIs() {
    assertThat(RunMessage.loggable("MATCH (n:Person {name: $name}) RETURN n", Map.of("name", "Bob")))
        .isEqualTo("query='MATCH (n:Person {name: $name}) RETURN n', parameters={name=Bob}");
    // a long statement that has nothing to do with users is not hidden
    final String longQuery = "RETURN 1 AS one" + " ".repeat(5000);
    assertThat(RunMessage.loggable(longQuery, Map.of())).contains("RETURN 1 AS one");
  }
}
