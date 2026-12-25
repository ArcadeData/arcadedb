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
package com.arcadedb.server.http.handler;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #15052: the keyword of a server command ends where the text ends or at a whitespace, so a
 * plural, a typo or a punctuation mark glued to the keyword is not that command with the leftover as its argument. Covers the
 * grammar itself and the two predicates that decide the forwarding to the leader in HA, which have to agree with the dispatch,
 * without a running server. The end-to-end symptom is in {@code ServerCommandKeywordBoundaryIT}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ServerCommandKeywordBoundaryTest {
  private static final String[] KEYWORDS = { "shutdown", "create database", "drop database", "close database", "open database",
      "create user", "drop user", "connect cluster", "set database setting", "set server setting", "get server events",
      "align database", "list backups", "trigger backup", "restore backup", "delete backup", "restore database",
      "import database", "profiler", "list queries", "terminate query", "terminate queries", "list transactions",
      "terminate transaction" };

  @Test
  void aKeywordIsTheCommandAtTheEndOfTheTextOrBeforeAWhitespace() {
    for (final String keyword : KEYWORDS) {
      assertThat(PostServerCommandHandler.isCommand(keyword, keyword)).as(keyword).isTrue();
      assertThat(PostServerCommandHandler.isCommand(keyword + " x", keyword)).as(keyword + " x").isTrue();
      assertThat(PostServerCommandHandler.isCommand(keyword + "\tx", keyword)).as(keyword + "\\tx").isTrue();
      assertThat(PostServerCommandHandler.isCommand(keyword + "\nx", keyword)).as(keyword + "\\nx").isTrue();
    }
  }

  @Test
  void aKeywordFollowedByAnythingElseIsNotTheCommand() {
    for (final String keyword : KEYWORDS)
      for (final String glued : new String[] { "s", "1", "_x", "-s", ".s", "\"s", "'s", "/s", ":s", ";", "{}", "(x)", "=x" })
        assertThat(PostServerCommandHandler.isCommand(keyword + glued, keyword)).as(keyword + glued).isFalse();

    assertThat(PostServerCommandHandler.isCommand("create", "create database")).isFalse();
    assertThat(PostServerCommandHandler.isCommand("", "create database")).isFalse();
    assertThat(PostServerCommandHandler.isCommand("x create database y", "create database")).isFalse();
  }

  @Test
  void terminateQueryAndTerminateQueriesAreTwoCommands() {
    assertThat(PostServerCommandHandler.isCommand("terminate queries tag x", "terminate queries")).isTrue();
    assertThat(PostServerCommandHandler.isCommand("terminate queries tag x", "terminate query")).isFalse();
    assertThat(PostServerCommandHandler.isCommand("terminate query 42", "terminate query")).isTrue();
    assertThat(PostServerCommandHandler.isCommand("terminate query 42", "terminate queries")).isFalse();
  }

  /**
   * {@code create user} takes a JSON object, and the object was always accepted right after the keyword: the plain prefix test
   * this replaced read <code>create user{"name":...}</code> as the command, so that spelling stays valid. No other command
   * takes one.
   */
  @Test
  void createUserKeepsAcceptingItsJsonObjectWithoutASpace() {
    assertThat(PostServerCommandHandler.isCreateUser("create user")).isTrue();
    assertThat(PostServerCommandHandler.isCreateUser("create user {\"name\":\"bob\"}")).isTrue();
    assertThat(PostServerCommandHandler.isCreateUser("create user{\"name\":\"bob\"}")).isTrue();

    assertThat(PostServerCommandHandler.isCreateUser("create users {\"name\":\"bob\"}")).isFalse();
    assertThat(PostServerCommandHandler.isCreateUser("create user-{\"name\":\"bob\"}")).isFalse();
    assertThat(PostServerCommandHandler.isCreateUser("create user[]")).isFalse();
  }

  @Test
  void aCommandThatIsNotRecognisedIsNotForwardedToTheLeader() {
    for (final String command : new String[] { "create database mydb", "drop database mydb", "create user {\"name\":\"bob\"}",
        "create user{\"name\":\"bob\"}", "drop user bob", "restore backup mydb b.zip", "restore database mydb",
        "import database file:///data.csv", "trigger backup mydb", "list backups", "list backups mydb",
        "delete backup mydb b.zip" })
      assertThat(PostServerCommandHandler.isForwardedToLeader(command)).as(command).isTrue();

    for (final String command : new String[] { "create databases mydb", "create database1", "drop databases", "drop database-s",
        "drop database.s", "drop database\"s", "create users {\"name\":\"bob\"}", "drop users bob", "restore backups mydb b.zip",
        "restore databases mydb", "import databases file:///data.csv", "trigger backups mydb", "list backupss",
        "delete backups mydb b.zip", "drop database{}" })
      assertThat(PostServerCommandHandler.isForwardedToLeader(command)).as(command).isFalse();
  }

  @Test
  void aCommandThatIsNotRecognisedDoesNotClaimTheLongForwardDeadline() {
    for (final String command : new String[] { "restore backup mydb b.zip", "restore database mydb",
        "import database file:///data.csv", "trigger backup mydb" })
      assertThat(PostServerCommandHandler.isLongRunningForwardedCommand(command)).as(command).isTrue();

    for (final String command : new String[] { "restore backups mydb b.zip", "restore database-mydb",
        "import databases file:///data.csv", "import database:file:///data.csv", "trigger backup.mydb", "trigger backup2" })
      assertThat(PostServerCommandHandler.isLongRunningForwardedCommand(command)).as(command).isFalse();
  }
}
