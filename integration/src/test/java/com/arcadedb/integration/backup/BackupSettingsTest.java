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
package com.arcadedb.integration.backup;

import com.arcadedb.GlobalConfiguration;

import org.junit.jupiter.api.Test;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Command-line surface of the compression settings added by issue #6072. A bad value has to be rejected where the user
 * typed it, not several frames later inside the JDK's {@code Deflater}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class BackupSettingsTest {
  @Test
  void parsesTheCompressionParameters() {
    final BackupSettings settings = new BackupSettings();
    settings.parseParameter("compressionLevel", "9");
    settings.parseParameter("compressionThreads", "4");
    settings.parseParameter("maxMBPerSecond", "50");

    assertThat(settings.compressionLevel).isEqualTo(9);
    assertThat(settings.compressionThreads).isEqualTo(4);
    assertThat(settings.maxMBPerSecond).isEqualTo(50);
  }

  @Test
  void leavesThemUnsetSoTheGlobalConfigurationApplies() {
    final BackupSettings settings = new BackupSettings();

    assertThat(settings.compressionLevel).isNull();
    assertThat(settings.compressionThreads).isNull();
    assertThat(settings.maxMBPerSecond).isNull();
  }

  @Test
  void acceptsTheTwoSpecialThreadValues() {
    final BackupSettings settings = new BackupSettings();
    settings.parseParameter("compressionThreads", "0");
    assertThat(settings.compressionThreads).isZero();

    settings.parseParameter("compressionThreads", "-1");
    assertThat(settings.compressionThreads).isEqualTo(-1);
  }

  @Test
  void rejectsOutOfRangeAndNonNumericValues() {
    final BackupSettings settings = new BackupSettings();

    assertThatThrownBy(() -> settings.parseParameter("compressionLevel", "10"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("compressionLevel");
    assertThatThrownBy(() -> settings.parseParameter("compressionLevel", "-1"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("compressionLevel");
    assertThatThrownBy(() -> settings.parseParameter("compressionThreads", "-2"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("compressionThreads");
    assertThatThrownBy(() -> settings.parseParameter("maxMBPerSecond", "-1"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("maxMBPerSecond");
    assertThatThrownBy(() -> settings.parseParameter("compressionLevel", "fastest"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("integer");
  }

  @Test
  void parsesTheWholeCommandLine() {
    final Backup backup = new Backup(
        "-f target/x.zip -d target/db -o -compressionLevel 6 -compressionThreads 2 -maxMBPerSecond 20".split(" "));

    assertThat(backup.settings.compressionLevel).isEqualTo(6);
    assertThat(backup.settings.compressionThreads).isEqualTo(2);
    assertThat(backup.settings.maxMBPerSecond).isEqualTo(20);
  }

  /**
   * The CLI, the API and SQL all validate, but a value can also arrive straight from a system property, a
   * configuration file or {@code setValue}. Those bypass every one of those paths, so the bound has to live on the
   * setting itself - otherwise an out-of-range level first surfaces as an opaque {@code IllegalArgumentException} out
   * of the JDK's {@code Deflater}, far from where it was set.
   */
  @Test
  void globalConfigurationRejectsOutOfRangeValues() {
    final int oldLevel = GlobalConfiguration.BACKUP_COMPRESSION_LEVEL.getValueAsInteger();
    final int oldThreads = GlobalConfiguration.BACKUP_COMPRESSION_THREADS.getValueAsInteger();
    try {
      assertThatThrownBy(() -> GlobalConfiguration.BACKUP_COMPRESSION_LEVEL.setValue(10))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("arcadedb.backup.compressionLevel");
      assertThatThrownBy(() -> GlobalConfiguration.BACKUP_COMPRESSION_THREADS.setValue(-2))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("arcadedb.backup.compressionThreads");

      // A REJECTED VALUE MUST NOT BE LEFT BEHIND
      assertThat(GlobalConfiguration.BACKUP_COMPRESSION_LEVEL.getValueAsInteger()).isEqualTo(oldLevel);
      assertThat(GlobalConfiguration.BACKUP_COMPRESSION_THREADS.getValueAsInteger()).isEqualTo(oldThreads);

      GlobalConfiguration.BACKUP_COMPRESSION_LEVEL.setValue(9);
      assertThat(GlobalConfiguration.BACKUP_COMPRESSION_LEVEL.getValueAsInteger()).isEqualTo(9);
      GlobalConfiguration.BACKUP_COMPRESSION_THREADS.setValue(0);
      assertThat(GlobalConfiguration.BACKUP_COMPRESSION_THREADS.getValueAsInteger()).isZero();
    } finally {
      GlobalConfiguration.BACKUP_COMPRESSION_LEVEL.setValue(oldLevel);
      GlobalConfiguration.BACKUP_COMPRESSION_THREADS.setValue(oldThreads);
    }
  }

  /**
   * The thread bound exists twice - {@link BackupSettings#MAX_COMPRESSION_THREADS} for the CLI, the API and SQL, and a
   * repeated literal in {@code GlobalConfiguration} because the engine module cannot depend on this one. A comment
   * asking the next editor to change both is not enforcement; this is. It fails the moment they drift.
   */
  @Test
  void backupThreadBoundMatchesTheGlobalConfiguration() {
    final int oldThreads = GlobalConfiguration.BACKUP_COMPRESSION_THREADS.getValueAsInteger();
    try {
      GlobalConfiguration.BACKUP_COMPRESSION_THREADS.setValue(BackupSettings.MAX_COMPRESSION_THREADS);
      assertThat(GlobalConfiguration.BACKUP_COMPRESSION_THREADS.getValueAsInteger())
          .isEqualTo(BackupSettings.MAX_COMPRESSION_THREADS);

      assertThatThrownBy(
          () -> GlobalConfiguration.BACKUP_COMPRESSION_THREADS.setValue(BackupSettings.MAX_COMPRESSION_THREADS + 1))
          .isInstanceOf(IllegalArgumentException.class);
    } finally {
      GlobalConfiguration.BACKUP_COMPRESSION_THREADS.setValue(oldThreads);
    }
  }

  @Test
  void throttlerIsDisabledForNonPositiveRates() {
    assertThat(new IoThrottler(0).isEnabled()).isFalse();
    assertThat(new IoThrottler(-5).isEnabled()).isFalse();
    assertThat(new IoThrottler(1).isEnabled()).isTrue();
  }

  /**
   * Issue #7586, defect A: with a {@code directory} pinned (as SQL's {@code BACKUP DATABASE} always does, so the
   * archive cannot be steered outside the server's configured backup directory), the guard against a path change in
   * {@code file} checked only {@code File.separator} - '\\' on Windows, '/' everywhere else - so a path built with
   * the other convention slipped through validation and only failed later, several frames away, as a confusing
   * {@code InvalidPathException} out of {@code java.io.File}. Checked here with both roles reversed on this JVM's
   * own platform, so the gap is exercised on every platform this test runs on: a '\\'-separated value must be
   * rejected exactly like a '/'-separated one, independent of {@link File#separator}.
   */
  @Test
  void rejectsAFileArgumentContainingEitherPathSeparatorWhenADirectoryIsPinned() {
    final BackupSettings forwardSlash = new BackupSettings();
    forwardSlash.directory = "backups" + File.separator;
    forwardSlash.file = "some/where/backup.zip";
    assertThatThrownBy(forwardSlash::validateSettings).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("path change");

    final BackupSettings backSlash = new BackupSettings();
    backSlash.directory = "backups" + File.separator;
    backSlash.file = "some\\where\\backup.zip";
    assertThatThrownBy(backSlash::validateSettings).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("path change");

    final BackupSettings fileUrlBackSlash = new BackupSettings();
    fileUrlBackSlash.directory = "backups" + File.separator;
    fileUrlBackSlash.file = "file://C:\\Users\\test\\backup.zip";
    assertThatThrownBy(fileUrlBackSlash::validateSettings).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("path change");
  }

  /**
   * A drive-qualified value such as {@code C:} or {@code C:backup.zip} carries no {@code /} or {@code \} at all -
   * {@code checkValidName} lets it straight through - yet on Windows it is still not a bare file name: it is a
   * drive-relative path (or, with nothing after the colon, just the drive itself), and once
   * {@code FullBackupFormat} concatenates it onto the pinned {@code directory} the colon makes the combined path
   * invalid, which is the same class of confusing, far-away failure this PR's separator fix already replaced with
   * a clear rejection here (CodeRabbit finding on PR #7587).
   */
  @Test
  void rejectsADriveQualifiedFileArgumentWhenADirectoryIsPinned() {
    final BackupSettings driveOnly = new BackupSettings();
    driveOnly.directory = "backups" + File.separator;
    driveOnly.file = "C:";
    assertThatThrownBy(driveOnly::validateSettings).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("path change");

    final BackupSettings driveRelative = new BackupSettings();
    driveRelative.directory = "backups" + File.separator;
    driveRelative.file = "C:backup.zip";
    assertThatThrownBy(driveRelative::validateSettings).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("path change");

    final BackupSettings fileUrlDriveRelative = new BackupSettings();
    fileUrlDriveRelative.directory = "backups" + File.separator;
    fileUrlDriveRelative.file = "file://C:backup.zip";
    assertThatThrownBy(fileUrlDriveRelative::validateSettings).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("path change");
  }

  @Test
  void acceptsABareFileNameWhenADirectoryIsPinned() {
    final BackupSettings settings = new BackupSettings();
    settings.directory = "backups" + File.separator;
    settings.file = "backup.zip";
    settings.databaseName = "test";

    assertThatCode(settings::validateSettings).doesNotThrowAnyException();
  }

  /**
   * Issue #15387: a backup writes its archive under {@code <name>.partial} until it is complete and the stale-partial
   * sweep deletes every {@code *.partial} file it finds, so a caller name that itself ends in the suffix would be swept
   * as soon as it is old enough.
   */
  @Test
  void rejectsAFileNameEndingInThePartialSuffix() {
    final BackupSettings pinned = new BackupSettings();
    pinned.directory = "backups" + File.separator;
    pinned.file = "weekly.partial";
    pinned.databaseName = "test";
    assertThatThrownBy(pinned::validateSettings).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(".partial");

    final BackupSettings fileUrl = new BackupSettings();
    fileUrl.file = "file://backups/weekly.zip.partial";
    fileUrl.databaseName = "test";
    assertThatThrownBy(fileUrl::validateSettings).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(".partial");

    final BackupSettings trailingSeparator = new BackupSettings();
    trailingSeparator.file = "weekly.partial" + File.separator;
    trailingSeparator.databaseName = "test";
    assertThatThrownBy(trailingSeparator::validateSettings).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(".partial");

    final BackupSettings fileUrlTrailingSeparator = new BackupSettings();
    fileUrlTrailingSeparator.file = "file://backups/weekly.partial" + File.separator;
    fileUrlTrailingSeparator.databaseName = "test";
    assertThatThrownBy(fileUrlTrailingSeparator::validateSettings).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(".partial");

    final BackupSettings inTheMiddle = new BackupSettings();
    inTheMiddle.directory = "backups" + File.separator;
    inTheMiddle.file = "weekly.partial.zip";
    inTheMiddle.databaseName = "test";
    assertThatCode(inTheMiddle::validateSettings).doesNotThrowAnyException();
  }
}
