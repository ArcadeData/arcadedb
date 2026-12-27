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
package com.arcadedb.integration.importer;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.utility.FileUtils;
import org.assertj.core.util.Throwables;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

class SQLRemoteImporterIT {
  private static final String  DATABASE_PATH = "./target/databases/importedFromOrientDB";
  private static final String  SOURCE        = "https://github.com/ArcadeData/arcadedb-datasets/raw/main/orientdb/GratefulDeadConcerts.gz";
  private static final Pattern SERVER_ERROR  = Pattern.compile("received HTTP 5\\d\\d ");
  private static final int     ATTEMPTS      = 5;

  @Test
  void importOrientDB() throws InterruptedException {
    for (int attempt = 1; !importedFromSource(attempt == ATTEMPTS); attempt++)
      Thread.sleep(attempt * 5_000L);

    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
  }

  /**
   * Imports into a new database, so that nothing is left of an attempt that failed.
   *
   * @return false when the site of the source answered with an HTTP 5xx, which says nothing about the importer, and it is not the
   *     last attempt. Any other error fails the test
   */
  private static boolean importedFromSource(final boolean lastAttempt) {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));

    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      try {
        database.command("sql", "import database " + SOURCE);
      } catch (final CommandExecutionException e) {
        if (lastAttempt || !SERVER_ERROR.matcher(Throwables.getStackTrace(e)).find())
          throw e;
        return false;
      }

      assertThat(database.countType("V", false)).isEqualTo(809);
      assertThat(database.countType("followed_by", false)).isEqualTo(7047);
      assertThat(database.countType("sung_by", false)).isEqualTo(501);
      assertThat(database.countType("written_by", false)).isEqualTo(501);
      return true;
    }
  }
}
