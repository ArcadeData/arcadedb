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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.engine.PageManager;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.integration.restore.Restore;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15918: a backup taken while a committed page could not be written completed without that page. It fails instead, on both the
 * snapshot path and the frozen-files one, and contains the page once the disk accepts it.
 */
class BackupRefusesAFailedPageTest {
  private static final String DATABASE_PATH = "target/databases/backup-failed-page";
  private static final String RESTORED_PATH = "target/databases/backup-failed-page-restored";
  private static final String BACKUP_DIR    = "target/backup-failed-page";
  private static final String BACKUP_FILE   = BACKUP_DIR + "/backup.zip";

  @BeforeEach
  @AfterEach
  void clean() {
    PageManager.setPageWriteFaultInjector(null);
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.reset();
    for (final String path : new String[] { DATABASE_PATH, RESTORED_PATH, BACKUP_DIR })
      FileUtils.deleteRecursively(new File(path));
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void theBackupFailsUntilThePageIsWritten(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    final RID[] rid = new RID[1];
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      final DatabaseInternal db = (DatabaseInternal) database;
      database.transaction(() -> {
        database.getSchema().createDocumentType("Doc", 1);
        rid[0] = database.newDocument("Doc").set("v", 0).save().getIdentity();
      });
      db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db);

      final AtomicBoolean diskBroken = new AtomicBoolean(true);
      PageManager.setPageWriteFaultInjector(id -> {
        if (diskBroken.get() && db.equals(id.getDatabase()))
          throw new IOException("simulated disk failure");
      });
      database.transaction(() -> rid[0].asDocument(true).modify().set("v", 1).save());

      assertThatThrownBy(() -> new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase())
          .hasStackTraceContaining("could not be written to its file");
      assertThat(new File(BACKUP_FILE)).as("a refused backup must leave no archive").doesNotExist();

      diskBroken.set(false);
      new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();
    }

    new Restore(BACKUP_FILE, RESTORED_PATH).setVerboseLevel(0).restoreDatabase();
    try (final Database restored = new DatabaseFactory(RESTORED_PATH).open()) {
      assertThat(restored.iterateType("Doc", false).next().asDocument().getInteger("v")).as("the last commit is in the backup")
          .isEqualTo(1);
    }
    TestHelper.checkActiveDatabases();
  }
}
