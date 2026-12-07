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
package com.arcadedb.postgres;

import com.arcadedb.database.Database;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the settings of a connection do with the identity and transaction parameters of the startup packet: they are
 * recorded while the packet is read, before the user is known, and checked once the user is authenticated and the
 * database is open. A request this server cannot honour is refused with {@code 0A000}, as the same {@code SET} is; a
 * harmless preference that cannot be applied is still ignored.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostgresStartupRequestTest {
  private static final String LOGIN_USER = "alice";

  @ParameterizedTest
  @ValueSource(strings = { "role", "ROLE", "session_authorization", "Session_Authorization" })
  void aRequestForAnotherUserIsRefusedOnceTheUserIsKnown(final String name) {
    final PostgresSessionSettings settings = settingsOf(LOGIN_USER);

    assertThatCode(() -> settings.setFromStartup(name, "bob")).as("nothing is decided while the packet is read").doesNotThrowAnyException();

    assertRefused(settings);
  }

  @ParameterizedTest
  @ValueSource(strings = { "role", "session_authorization" })
  void aRequestForTheUserTheConnectionRunsAsIsAccepted(final String name) {
    final PostgresSessionSettings settings = settingsOf(LOGIN_USER);
    settings.setFromStartup(name, LOGIN_USER);

    assertThatCode(settings::checkStartupRequests).doesNotThrowAnyException();
  }

  @Test
  void aRequestForTheUserIsComparedExactly() {
    final PostgresSessionSettings settings = settingsOf(LOGIN_USER);
    settings.setFromStartup("role", "Alice");
    assertRefused(settings);

    final PostgresSessionSettings padded = settingsOf(LOGIN_USER);
    padded.setFromStartup("session_authorization", " alice");
    assertRefused(padded);
  }

  @Test
  void aRequestForNoRoleIsAccepted() {
    final PostgresSessionSettings settings = settingsOf(LOGIN_USER);
    settings.setFromStartup("role", "none");
    settings.setFromStartup("role", "NONE");

    assertThatCode(settings::checkStartupRequests).doesNotThrowAnyException();
  }

  @Test
  void aRequestWithNoUserKnownIsNotMistakenForTheUser() {
    final PostgresSessionSettings settings = new PostgresSessionSettings();
    settings.setFromStartup("role", "");

    assertRefused(settings);
  }

  @ParameterizedTest
  @CsvSource({ "role,bob", "session_authorization,bob", "transaction_read_only,on", "default_transaction_read_only,true",
      "transaction_isolation,serializable", "default_transaction_isolation,serializable" })
  void theSwitchesOfTheOptionsParameterAreRefusedLikeTheParametersOfThePacket(final String name, final String value) {
    for (final String form : new String[] { "-c " + name + "=" + value, "-c" + name + "=" + value, "--" + name.replace('_', '-') + "=" + value }) {
      final PostgresSessionSettings settings = settingsOf(LOGIN_USER);
      settings.setFromStartupOptions("-c application_name=app " + form);

      assertRefused(settings);
    }
  }

  @Test
  void anEscapedSpaceKeepsTheValueOfASwitchWhole() {
    // Whole, "repeatable read" is a level the database does not run at: refused. Cut at the space it would be "repeatable",
    // which is no level at all and would be ignored
    final PostgresSessionSettings escaped = settingsOf(LOGIN_USER, Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    escaped.setFromStartupOptions("-c default_transaction_isolation=repeatable\\ read");
    assertRefused(escaped);

    final PostgresSessionSettings cut = settingsOf(LOGIN_USER, Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    cut.setFromStartupOptions("-c default_transaction_isolation=repeatable read");
    assertThatCode(cut::checkStartupRequests).doesNotThrowAnyException();
  }

  @ParameterizedTest
  @ValueSource(strings = { "on", "ON", "true", "TRUE", "t", "yes", "y", "1" })
  void aRequestForReadOnlyTransactionsIsRefused(final String value) {
    for (final String name : new String[] { "transaction_read_only", "default_transaction_read_only" }) {
      final PostgresSessionSettings settings = settingsOf(LOGIN_USER);
      settings.setFromStartup(name, value);

      assertRefused(settings);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = { "off", "false", "no", "0" })
  void aRequestForWritableTransactionsIsAccepted(final String value) {
    final PostgresSessionSettings settings = settingsOf(LOGIN_USER);
    settings.setFromStartup("transaction_read_only", value);
    settings.setFromStartup("default_transaction_read_only", value);

    assertThatCode(settings::checkStartupRequests).doesNotThrowAnyException();
  }

  @ParameterizedTest
  @ValueSource(strings = { "transaction_isolation", "default_transaction_isolation" })
  void aRequestForAnIsolationLevelTheTransactionsDoNotRunAtIsRefused(final String name) {
    final PostgresSessionSettings settings = settingsOf(LOGIN_USER, Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    settings.setFromStartup(name, "serializable");
    assertRefused(settings);

    final PostgresSessionSettings repeatable = settingsOf(LOGIN_USER, Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    repeatable.setFromStartup(name, "Repeatable  Read");
    assertRefused(repeatable);
  }

  @ParameterizedTest
  @ValueSource(strings = { "transaction_isolation", "default_transaction_isolation" })
  void aRequestForTheIsolationLevelOfTheDatabaseIsAccepted(final String name) {
    final PostgresSessionSettings committed = settingsOf(LOGIN_USER, Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    committed.setFromStartup(name, "read committed");
    assertThatCode(committed::checkStartupRequests).doesNotThrowAnyException();

    final PostgresSessionSettings repeatable = settingsOf(LOGIN_USER, Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    repeatable.setFromStartup(name, "repeatable read");
    assertThatCode(repeatable::checkStartupRequests).doesNotThrowAnyException();
  }

  @Test
  void theIsolationLevelIsComparedWithTheOneOfTheDatabaseNotWithTheDefaultOfAConnectionWithNoDatabaseYet() {
    // The packet is read before the database is open, when the level the settings know is the default one: a request that
    // is true for the database must not be refused by that, and one that is not true for it must not pass by it
    final PostgresSessionSettings trueForTheDatabase = new PostgresSessionSettings();
    trueForTheDatabase.setSessionUser(LOGIN_USER);
    trueForTheDatabase.setFromStartup("default_transaction_isolation", "repeatable read");
    trueForTheDatabase.setIsolationLevels(() -> Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ,
        () -> Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertThatCode(trueForTheDatabase::checkStartupRequests).doesNotThrowAnyException();

    final PostgresSessionSettings falseForTheDatabase = new PostgresSessionSettings();
    falseForTheDatabase.setSessionUser(LOGIN_USER);
    falseForTheDatabase.setFromStartup("default_transaction_isolation", "read committed");
    falseForTheDatabase.setIsolationLevels(() -> Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ,
        () -> Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertRefused(falseForTheDatabase);
  }

  @Test
  void theFirstRequestThatIsRefusedIsTheOneReported() {
    final PostgresSessionSettings settings = settingsOf(LOGIN_USER);
    settings.setFromStartup("role", "none");
    settings.setFromStartup("default_transaction_read_only", "on");
    settings.setFromStartup("role", "bob");

    assertThatThrownBy(settings::checkStartupRequests).isInstanceOf(PostgresSessionSettings.SettingException.class)
        .hasMessageContaining("read-only");
  }

  @Test
  void theRequestsAreCheckedOnce() {
    final PostgresSessionSettings settings = settingsOf(LOGIN_USER);
    settings.setFromStartup("role", "bob");
    assertRefused(settings);

    assertThatCode(settings::checkStartupRequests).doesNotThrowAnyException();
  }

  @Test
  void aRefusedRequestSetsNothing() {
    final PostgresSessionSettings settings = settingsOf(LOGIN_USER);
    settings.setFromStartup("role", "bob");
    settings.setFromStartup("default_transaction_read_only", "on");

    assertThat(settings.show("role")).isEqualTo("none");
    assertThat(settings.show("session_authorization")).isEqualTo(LOGIN_USER);
    assertThat(settings.show("default_transaction_read_only")).isEqualTo("off");
  }

  @Test
  void aPreferenceThatCannotBeAppliedIsStillIgnored() {
    final PostgresSessionSettings settings = settingsOf(LOGIN_USER);
    settings.setFromStartup("DateStyle", "nonsense");
    settings.setFromStartup("server_version", "99");
    settings.setFromStartup("client_encoding", "LATIN1");
    settings.setFromStartup("application_name", "pgjdbc");
    settings.setFromStartupOptions("-c server_version=1 -c statement_timeout=5s");
    // A value that is no Boolean or no isolation level asks for nothing this server can fail to do
    settings.setFromStartup("default_transaction_read_only", "maybe");
    settings.setFromStartup("transaction_isolation", "nonsense");

    assertThatCode(settings::checkStartupRequests).doesNotThrowAnyException();
    assertThat(settings.show("application_name")).isEqualTo("pgjdbc");
    assertThat(settings.show("statement_timeout")).isEqualTo("5s");
  }

  @Test
  void aPacketWithNoRequestHasNothingToCheck() {
    final PostgresSessionSettings settings = settingsOf(LOGIN_USER);
    settings.setFromStartup("DateStyle", "ISO, DMY");

    assertThatCode(settings::checkStartupRequests).doesNotThrowAnyException();
  }

  private static PostgresSessionSettings settingsOf(final String user) {
    return settingsOf(user, Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
  }

  private static PostgresSessionSettings settingsOf(final String user, final Database.TRANSACTION_ISOLATION_LEVEL level) {
    final PostgresSessionSettings settings = new PostgresSessionSettings();
    settings.setSessionUser(user);
    settings.setIsolationLevels(() -> level, () -> level);
    return settings;
  }

  private static void assertRefused(final PostgresSessionSettings settings) {
    assertThatThrownBy(settings::checkStartupRequests).isInstanceOf(PostgresSessionSettings.SettingException.class)
        .satisfies(e -> assertThat(((PostgresSessionSettings.SettingException) e).sqlState).isEqualTo("0A000"));
  }
}
