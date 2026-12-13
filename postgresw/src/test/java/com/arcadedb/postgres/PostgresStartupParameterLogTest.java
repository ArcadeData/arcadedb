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

import com.arcadedb.index.columnar.LogCapture;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * What the settings of a connection write to the log about the texts a client sends in its startup packet: one line per
 * record, a bounded length, and no more than one record for a whole {@code DateStyle} value.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostgresStartupParameterLogTest {
  private static final Level[] LEVELS = { Level.SEVERE, Level.WARNING, Level.INFO, Level.CONFIG, Level.FINE, Level.FINER, Level.FINEST };

  // The characters that end a line or rewrite a terminal, spelled by code so that none of them sits in this source file
  private static final char   LINE_SEPARATOR = (char) 0x2028;
  private static final char   NEXT_LINE      = (char) 0x0085;
  private static final char   ESCAPE         = (char) 0x001B;
  private static final char[] LINE_BREAKS    = { '\n', '\r', LINE_SEPARATOR, NEXT_LINE, ESCAPE };

  @Test
  void aRefusedValueIsLoggedOnOneLine() {
    final PostgresSessionSettings settings = new PostgresSessionSettings();

    final List<String> records;
    try (final LogCapture capture = new LogCapture()) {
      settings.setFromStartup("server_version",
          "marker-line-one\r\nmarker-line-two" + LINE_SEPARATOR + "marker-line-three" + NEXT_LINE + "marker-line-four" + ESCAPE + "[0m");
      records = recordsContaining(capture, "marker-line-one");
    }

    assertThat(records).as("the refusal is still reported").isNotEmpty();
    for (final String record : records) {
      assertOneLine(record);
      assertThat(record).as("each character that ended a line is replaced, not dropped")
          .contains("marker-line-one  marker-line-two marker-line-three marker-line-four [0m");
    }
  }

  @Test
  void aRefusedValueOfAnOptionsSwitchIsLoggedOnOneLine() {
    final PostgresSessionSettings settings = new PostgresSessionSettings();

    final List<String> records;
    try (final LogCapture capture = new LogCapture()) {
      settings.setFromStartupOptions("-c server_version=marker-option-one\\\nmarker-option-two");
      records = recordsContaining(capture, "marker-option-one");
    }

    assertThat(records).isNotEmpty();
    for (final String record : records)
      assertOneLine(record);
  }

  @Test
  void aLongRefusedValueIsLoggedCut() {
    final PostgresSessionSettings settings = new PostgresSessionSettings();

    final List<String> records;
    try (final LogCapture capture = new LogCapture()) {
      settings.setFromStartup("DateStyle", "marker-long-value" + "x".repeat(9_000));
      records = recordsContaining(capture, "marker-long-value");
    }

    assertThat(records).isNotEmpty();
    for (final String record : records)
      assertThat(record.length()).as("a record carries a bounded part of the value").isLessThan(1_024);
  }

  @Test
  void aLoggedTextNeverExceedsTheLimitTheCutMarkIncluded() {
    final String atTheLimit = "x".repeat(PostgresSessionSettings.MAX_LOGGED_TEXT);
    assertThat(PostgresSessionSettings.loggedText(atTheLimit)).isSameAs(atTheLimit);

    final String cut = PostgresSessionSettings.loggedText(atTheLimit + "x");
    assertThat(cut).hasSize(PostgresSessionSettings.MAX_LOGGED_TEXT).endsWith("...").startsWith("xxx");

    // The cut falls between the two halves of a surrogate pair: the pair is dropped whole
    final String pair = new String(Character.toChars(0x1F600));
    final String pairs = "x".repeat(PostgresSessionSettings.MAX_LOGGED_TEXT - 4) + pair + pair + pair;
    final String cutBeforePair = PostgresSessionSettings.loggedText(pairs);
    assertThat(cutBeforePair.length()).isLessThanOrEqualTo(PostgresSessionSettings.MAX_LOGGED_TEXT);
    assertThat(cutBeforePair).endsWith("x...");

    assertThat(PostgresSessionSettings.loggedText(null)).isNull();
    assertThat(PostgresSessionSettings.loggedText("a\r\nb")).isEqualTo("a  b");
  }

  @Test
  void aDateStyleWithManyOutputStylesIsNotedOnceFromTheStartupPacket() {
    final PostgresSessionSettings settings = new PostgresSessionSettings();
    final String value = String.join(",", Collections.nCopies(2_500, "SQL"));

    final List<String> records;
    try (final LogCapture capture = new LogCapture()) {
      settings.setFromStartup("DateStyle", value);
      records = recordsContaining(capture, "DateStyle output");
    }

    assertThat(records).hasSize(1);
  }

  @Test
  void aDateStyleWithManyOutputStylesIsNotedOnceFromASet() {
    final PostgresSessionSettings settings = new PostgresSessionSettings();
    final String value = String.join(", ", Collections.nCopies(2_500, "German"));

    final List<String> records;
    try (final LogCapture capture = new LogCapture()) {
      settings.set("DateStyle", value);
      records = recordsContaining(capture, "DateStyle output");
    }

    assertThat(records).hasSize(1);
    assertThat(settings.show("datestyle")).as("the value is still applied").isEqualTo("ISO, DMY");
  }

  @Test
  void refusedStartupParametersAreNotLoggedAtTheDefaultLevels() {
    final PostgresSessionSettings settings = new PostgresSessionSettings();
    final StringBuilder options = new StringBuilder();
    for (int i = 0; i < 500; i++)
      options.append("-c server_version=marker-switch-").append(i).append(' ');

    final List<String> records = new ArrayList<>();
    try (final LogCapture capture = new LogCapture()) {
      settings.setFromStartupOptions(options.toString());
      settings.setFromStartup("DateStyle", "marker-switch-value");
      settings.setFromStartup("DateStyle", "SQL, ISO");
      for (final Level level : new Level[] { Level.SEVERE, Level.WARNING, Level.INFO })
        records.addAll(capture.messages(level, "marker-switch-"));
      records.addAll(capture.messages(Level.INFO, "DateStyle output"));
    }

    assertThat(records).isEmpty();
  }

  @Test
  void aRefusedIdentityRequestNeitherLogsNorEchoesTheTextTheClientSent() {
    final PostgresSessionSettings settings = new PostgresSessionSettings();
    settings.setSessionUser("marker-user");

    final List<String> records;
    final PostgresSessionSettings.SettingException refusal;
    try (final LogCapture capture = new LogCapture()) {
      settings.setFromStartup("role", "marker-identity-one\r\nmarker-identity-two");
      settings.setFromStartupOptions("-c session_authorization=marker-identity-three");
      settings.setFromStartup("default_transaction_isolation", "marker-identity-four");
      refusal = catchThrowableOfType(PostgresSessionSettings.SettingException.class, settings::checkStartupRequests);
      records = recordsContaining(capture, "marker-identity-");
    }

    assertThat(refusal).isNotNull();
    assertThat(refusal.getMessage()).isNotEmpty().doesNotContain("marker-identity-");
    assertThat(records).isEmpty();
  }

  @Test
  void aStartupParameterThatIsAcceptedStillSetsItsValue() {
    final PostgresSessionSettings settings = new PostgresSessionSettings();

    settings.setFromStartup("DateStyle", "ISO, DMY");
    settings.setFromStartupOptions("-c application_name=marker-accepted");

    assertThat(settings.show("datestyle")).isEqualTo("ISO, DMY");
    assertThat(settings.show("application_name")).isEqualTo("marker-accepted");
  }

  private static void assertOneLine(final String record) {
    for (final char c : LINE_BREAKS)
      assertThat(record.indexOf(c)).as("the record holds the character U+%04X: %s", (int) c, record).isNegative();
  }

  private static List<String> recordsContaining(final LogCapture capture, final String text) {
    final List<String> records = new ArrayList<>();
    for (final Level level : LEVELS)
      records.addAll(capture.messages(level, text));
    return records;
  }
}
