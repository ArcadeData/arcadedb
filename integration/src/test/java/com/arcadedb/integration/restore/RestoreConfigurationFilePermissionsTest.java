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
package com.arcadedb.integration.restore;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.integration.backup.Backup;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * Issue #15541: a restore wrote {@code configuration.json} with the permissions of any new file, so the backup of a database
 * whose file was private because it holds a secret came back with the secret readable by every user.
 */
class RestoreConfigurationFilePermissionsTest {
  // Relative: a backup file is not accepted under an absolute path
  private final Path directory = Path.of("target", "restore-configuration-permissions");

  @BeforeEach
  void setUp() throws IOException {
    clean();
    Files.createDirectories(directory);
    assumeThat(FileSystems.getDefault().supportedFileAttributeViews()).contains("posix");
  }

  @AfterEach
  void clean() {
    FileUtils.deleteRecursively(directory.toFile());
  }

  /** 0 is the sequential walk, 4 the parallel extractor. */
  @ParameterizedTest
  @ValueSource(ints = { 0, 4 })
  void aRestoredFileHoldingASecretIsPrivate(final int threads) throws IOException {
    final Path restored = backupAndRestore(GlobalConfiguration.NETWORK_SSL_KEYSTORE_PASSWORD.getKey(), "secret15541", threads);

    assertThat(Files.readString(restored)).contains("secret15541");
    assertThat(PosixFilePermissions.toString(Files.getPosixFilePermissions(restored))).isEqualTo("rw-------");
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 4 })
  void aRestoredFileWithoutSecretsIsShared(final int threads) throws IOException {
    final Path restored = backupAndRestore(GlobalConfiguration.TX_RETRIES.getKey(), 7, threads);

    assertThat(Files.readString(restored)).isEqualTo(Files.readString(directory.resolve("db/configuration.json")));
    assertThat(Files.getPosixFilePermissions(restored)).isEqualTo(
        Files.getPosixFilePermissions(Files.createFile(directory.resolve("reference"))));
    try (final DatabaseFactory factory = new DatabaseFactory(restored.getParent().toString()); final Database db = factory.open()) {
      assertThat(db.getConfiguration().getValueAsInteger(GlobalConfiguration.TX_RETRIES)).isEqualTo(7);
    }
  }

  private Path backupAndRestore(final String key, final Object value, final int threads) {
    final String archive = directory.resolve("backup.zip").toString();
    try (final DatabaseFactory factory = new DatabaseFactory(directory.resolve("db").toString())) {
      factory.getContextConfiguration().setValue(key, value);
      try (final Database database = factory.create()) {
        new Backup(database, archive).setVerboseLevel(0).backupDatabase();
      }
    }
    final Path restored = directory.resolve("restored");
    new Restore(archive, restored.toString()).setRestoreThreads(threads).setVerboseLevel(0).restoreDatabase();
    return restored.resolve(LocalDatabase.CONFIGURATION_FILE_NAME);
  }
}
