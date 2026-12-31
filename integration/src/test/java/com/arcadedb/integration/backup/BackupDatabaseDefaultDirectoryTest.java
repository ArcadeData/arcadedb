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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The default of {@code arcadedb.server.backupDirectory} is {@code ${arcadedb.server.rootPath}/backups}. An embedded process has no
 * server to set the root path, so the placeholder expanded to nothing and the default to {@code /backups}: the first
 * {@code BACKUP DATABASE} of such an application tried to write into the root of the file system (and failed with an access error for
 * any user but root). The root path defaults to the current directory, as it does for the console and the server.
 */
class BackupDatabaseDefaultDirectoryTest {
  private static final String DATABASE_PATH = "target/databases/backup-default-directory";
  private static final String BACKUPS       = "backups";

  private Object rootPath;

  @BeforeEach
  void noRootPath() {
    TestHelper.checkActiveDatabases();
    rootPath = GlobalConfiguration.SERVER_ROOT_PATH.getValue();
    GlobalConfiguration.SERVER_ROOT_PATH.reset();
    GlobalConfiguration.SERVER_BACKUP_DIRECTORY.reset();
    clean();
  }

  @AfterEach
  void restore() {
    clean();
    if (rootPath != null)
      GlobalConfiguration.SERVER_ROOT_PATH.setValue(rootPath);
  }

  private static void clean() {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    FileUtils.deleteRecursively(new File(BACKUPS, "backup-default-directory"));
    new File(BACKUPS).delete();
  }

  @Test
  void withNoRootPathTheBackupLandsUnderTheWorkingDirectory() {
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      database.getSchema().createDocumentType("D");

      try (final ResultSet resultSet = database.command("sql", "BACKUP DATABASE file://default-directory.zip")) {
        assertThat(resultSet.next().<String>getProperty("result")).isEqualTo("OK");
      }
    }

    assertThat(new File(BACKUPS + "/backup-default-directory/default-directory.zip")).as("under ./backups/<database>").isFile();
  }

  @Test
  void aBackupDirectoryTheApplicationConfiguredIsKept() {
    final File configured = new File("target/backup-default-directory-configured");
    GlobalConfiguration.SERVER_BACKUP_DIRECTORY.setValue(configured.getAbsolutePath());
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      database.getSchema().createDocumentType("D");

      database.command("sql", "BACKUP DATABASE file://configured.zip").close();
    } finally {
      GlobalConfiguration.SERVER_BACKUP_DIRECTORY.reset();
    }

    try {
      assertThat(new File(configured, "backup-default-directory/configured.zip")).isFile();
      assertThat(new File(BACKUPS)).doesNotExist();
    } finally {
      FileUtils.deleteRecursively(configured);
    }
  }
}
