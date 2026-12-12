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
package com.arcadedb.server.backup;

import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A database that has its own entry in {@code backup.json}, or its own {@code databases/<name>/backup.json}, inherits from the
 * {@code defaults} what it does not say, as one with no entry at all gets all of it. {@code enabled} and {@code runOnServer} were
 * the two fields that did not: they started out as {@code true} and {@code "$leader"} in every entry, so an entry that only changed
 * the schedule could not be told from one that asked for them, and overrode a default of {@code "enabled": false} or of
 * {@code "runOnServer": "replica1"}.
 */
class BackupConfigInheritanceTest {
  private static final String CONFIG = """
      {
        "version": 1,
        "defaults": {
          "enabled": false,
          "runOnServer": "replica1",
          "schedule": { "type": "cron", "expression": "0 0 2 * * *" },
          "retention": { "maxFiles": 3 }
        },
        "databases": {
          "scheduleOnly": { "schedule": { "type": "frequency", "frequencyMinutes": 30 } },
          "says": { "enabled": true, "runOnServer": "$leader", "schedule": { "type": "frequency", "frequencyMinutes": 45 } }
        }
      }
      """;

  @Test
  void anEntryThatDoesNotSayInheritsEnabledAndRunOnServerFromTheDefaults() {
    final AutoBackupConfig config = AutoBackupConfig.fromJSON(new JSONObject(CONFIG));

    final DatabaseBackupConfig unlisted = config.getEffectiveConfig("unlisted");
    final DatabaseBackupConfig scheduleOnly = config.getEffectiveConfig("scheduleOnly");

    assertThat(unlisted.isEnabled()).isFalse();
    assertThat(unlisted.getRunOnServer()).isEqualTo("replica1");

    assertThat(scheduleOnly.getSchedule().getFrequencyMinutes()).as("its own schedule").isEqualTo(30);
    assertThat(scheduleOnly.isEnabled()).as("enabled, inherited as for a database with no entry").isFalse();
    assertThat(scheduleOnly.getRunOnServer()).as("runOnServer, inherited as for a database with no entry").isEqualTo("replica1");
  }

  @Test
  void anEntryThatSaysKeepsItsOwnValues() {
    final DatabaseBackupConfig says = AutoBackupConfig.fromJSON(new JSONObject(CONFIG)).getEffectiveConfig("says");

    assertThat(says.isEnabled()).isTrue();
    assertThat(says.getRunOnServer()).isEqualTo("$leader");
    assertThat(says.getSchedule().getFrequencyMinutes()).isEqualTo(45);
  }

  @Test
  void withNoDefaultEitherTheBuiltInValuesApply() {
    final AutoBackupConfig config = AutoBackupConfig.fromJSON(new JSONObject("""
        { "version": 1, "databases": { "mydb": { "schedule": { "type": "frequency", "frequencyMinutes": 30 } } } }
        """));

    final DatabaseBackupConfig mydb = config.getEffectiveConfig("mydb");

    assertThat(mydb.isEnabled()).isTrue();
    assertThat(mydb.getRunOnServer()).isEqualTo("$leader");
  }

  @Test
  void aDatabaseFileInheritsFromTheDefaultsToo(@TempDir final Path tempDir) throws Exception {
    final Path databases = Files.createDirectories(tempDir.resolve("databases"));
    Files.writeString(Files.createDirectories(databases.resolve("filedb")).resolve(AutoBackupConfig.CONFIG_FILE_NAME),
        "{ \"schedule\": { \"type\": \"frequency\", \"frequencyMinutes\": 5 } }");

    final BackupConfigLoader loader = new BackupConfigLoader(tempDir.resolve("config").toString(), databases.toString());
    final DatabaseBackupConfig effective = loader.getEffectiveConfig(AutoBackupConfig.fromJSON(new JSONObject(CONFIG)), "filedb");

    assertThat(effective.getSchedule().getFrequencyMinutes()).isEqualTo(5);
    assertThat(effective.isEnabled()).isFalse();
    assertThat(effective.getRunOnServer()).isEqualTo("replica1");
  }
}
