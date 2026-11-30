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
 * What a RUN may write to a log: the password of a {@code CREATE USER} / {@code ALTER USER} never reaches it, whatever separates {@code PASSWORD} from
 * its literal and however long the statement is (issue #13593).
 */
class RunMessageLoggableTest {
  @Test
  void aPasswordLiteralIsRedactedWhateverSeparatesItFromTheKeyword() {
    for (final String statement : new String[] { "CREATE USER alice SET PASSWORD 'secret-pw'", "CREATE USER alice SET PASSWORD   \"secret-pw\"",
        "CREATE USER alice SET PASSWORD /* rotation */ 'secret-pw'", "CREATE USER alice SET PASSWORD // note\n 'secret-pw' CHANGE NOT REQUIRED",
        "ALTER USER alice SET PASSWORD /* a */ /* b */ 'secret-pw'" })
      assertThat(RunMessage.loggable(statement, Map.of())).as(statement).doesNotContain("secret-pw").contains("***");
  }

  @Test
  void theParametersOfAPasswordStatementAreNeverLogged() {
    final String logged = RunMessage.loggable("CREATE USER alice SET PASSWORD $password", Map.of("password", "secret-pw"));
    assertThat(logged).doesNotContain("secret-pw").contains("password");
  }

  @Test
  void aStatementTooLongToBeCheckedIsNotLoggedAtAll() {
    final String padded = " ".repeat(5000) + "CREATE USER alice SET PASSWORD $password";
    final String logged = RunMessage.loggable(padded, Map.of("password", "secret-pw"));
    assertThat(logged).doesNotContain("secret-pw").doesNotContain("CREATE USER").contains("omitted");
  }

  @Test
  void everyLiteralOfAPasswordStatementIsRedactedNotOnlyTheOneAfterTheKeyword() {
    final String logged = RunMessage.loggable("ALTER CURRENT USER SET PASSWORD FROM 'old-pw' TO 'new-pw'", Map.of());
    assertThat(logged).doesNotContain("old-pw").doesNotContain("new-pw").contains("***");
    assertThat(RunMessage.loggable("CREATE USER 'alice' SET PASSWORD \"secret-pw\" CHANGE NOT REQUIRED", Map.of())).doesNotContain("secret-pw");
  }

  @Test
  void aPasswordStatementWithAStringTheLogCannotCheckIsNotLoggedAtAll() {
    // an unterminated literal, and an apostrophe in a comment, leave a quote that no redaction accounts for
    for (final String statement : new String[] { "CREATE USER alice SET PASSWORD 'secret-pw", "CREATE USER alice /* alice's */ SET PASSWORD 'secret-pw'" })
      assertThat(RunMessage.loggable(statement, Map.of("p", "secret-pw"))).as(statement).doesNotContain("secret-pw").contains("omitted");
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
