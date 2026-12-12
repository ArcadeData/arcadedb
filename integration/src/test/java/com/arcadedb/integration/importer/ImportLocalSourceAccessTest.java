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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Which local files {@code IMPORT DATABASE} opens: with no list of permitted directories a user that is not the server
 * administrator gets none, whichever of the sources of the statement names it, and with a list every user is held to it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ImportLocalSourceAccessTest {
  private static final String DB_PATH  = "target/databases/test-import-local-source-access";
  private static final String DATA_DIR = "target/test-data/import-local-source-access";

  private DatabaseFactory factory;
  private Database        database;
  private Path            permittedDir;
  private Path            otherDir;
  private Path            insideFile;
  private Path            outsideFile;

  @BeforeEach
  void setUp() throws IOException {
    FileUtils.deleteRecursively(new File(DATA_DIR));
    factory = new DatabaseFactory(DB_PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    permittedDir = Path.of(DATA_DIR, "permitted").toAbsolutePath();
    otherDir = Path.of(DATA_DIR, "other").toAbsolutePath();
    Files.createDirectories(permittedDir);
    Files.createDirectories(otherDir);
    insideFile = permittedDir.resolve("inside.csv");
    outsideFile = otherDir.resolve("outside.csv");
    Files.writeString(insideFile, "id,name\n1,Alice\n2,Bob\n");
    Files.writeString(outsideFile, "id,name\n3,Carol\n");
  }

  @AfterEach
  void tearDown() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS.reset();
    if (database != null && database.isOpen())
      database.drop();
    factory.close();
    FileUtils.deleteRecursively(new File(DATA_DIR));
    TestHelper.checkActiveDatabases();
  }

  @Test
  void aUserThatIsNotTheServerAdministratorGetsNoLocalFileWhenNoDirectoryIsListed() {
    bindUser(false);

    assertThatThrownBy(() -> importDatabase("IMPORT DATABASE file://" + insideFile)).isInstanceOf(SecurityException.class)
        .hasMessageContaining(GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS.getKey());
    assertThat(documentsImported()).isZero();
  }

  @Test
  void aBareLocalPathIsRefusedLikeAFileUrl() {
    bindUser(false);

    assertThatThrownBy(() -> importDatabase("IMPORT DATABASE \"" + insideFile + "\"")).isInstanceOf(SecurityException.class);
    assertThat(documentsImported()).isZero();
  }

  @Test
  void everySourceOfTheStatementIsHeldToTheSameRule() {
    bindUser(false);

    assertThatThrownBy(() -> importDatabase("IMPORT DATABASE WITH documents = 'file://" + insideFile + "', documentsFileType = 'csv'"))
        .isInstanceOf(SecurityException.class);
    assertThatThrownBy(
        () -> importDatabase("IMPORT DATABASE WITH vertices = 'file://" + insideFile + "', verticesFileType = 'csv', vertexType = 'V'"))
        .isInstanceOf(SecurityException.class);
    assertThat(documentsImported()).isZero();
  }

  @Test
  void theServerAdministratorKeepsLocalFilesWhenNoDirectoryIsListed() {
    bindUser(true);

    importDatabase("IMPORT DATABASE file://" + insideFile);

    assertThat(documentsImported()).isEqualTo(2);
  }

  @Test
  void anEmbeddedCallerWithNoUserKeepsLocalFiles() {
    importDatabase("IMPORT DATABASE file://" + insideFile);

    assertThat(documentsImported()).isEqualTo(2);
  }

  @Test
  void classpathResourcesStayAvailableToEveryUser() {
    bindUser(false);

    importDatabase("IMPORT DATABASE classpath://importer-vertices.csv");

    assertThat(documentsImported()).isEqualTo(6);
  }

  @Test
  void aListedDirectoryIsAvailableToAUserThatIsNotTheServerAdministrator() {
    GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS.setValue(permittedDir.toString());
    bindUser(false);

    importDatabase("IMPORT DATABASE file://" + insideFile);

    assertThat(documentsImported()).isEqualTo(2);
  }

  @Test
  void aFileOutsideTheListedDirectoriesIsRefusedToEveryUser() {
    GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS.setValue(permittedDir.toString());

    bindUser(false);
    assertThatThrownBy(() -> importDatabase("IMPORT DATABASE file://" + outsideFile)).isInstanceOf(SecurityException.class)
        .hasMessageContaining("not allowed");

    bindUser(true);
    assertThatThrownBy(() -> importDatabase("IMPORT DATABASE file://" + outsideFile)).isInstanceOf(SecurityException.class)
        .hasMessageContaining("not allowed");

    assertThat(documentsImported()).isZero();
  }

  @Test
  void theListedDirectoriesOfTheCommandConfigurationApply() {
    // WHAT THE SERVER HANDS EVERY COMMAND: ITS OWN CONFIGURATION, WHICH A DATABASE IT OPENS DOES NOT INHERIT
    final ContextConfiguration serverConfiguration = new ContextConfiguration();
    serverConfiguration.setValue(GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS, permittedDir.toString());
    bindUser(false);

    assertThatThrownBy(() -> database.command("sql", "IMPORT DATABASE file://" + outsideFile, serverConfiguration).close())
        .isInstanceOf(SecurityException.class);
    assertThat(documentsImported()).isZero();

    database.command("sql", "IMPORT DATABASE file://" + insideFile, serverConfiguration).close();
    assertThat(documentsImported()).isEqualTo(2);
  }

  private void importDatabase(final String sql) {
    try (final ResultSet rs = database.command("sql", sql)) {
      while (rs.hasNext())
        rs.next();
    }
  }

  private long documentsImported() {
    return database.getSchema().existsType("Document") ? database.countType("Document", true) : 0;
  }

  /** A user holding every database permission, as the administrator of one database does; only the flag tells the two apart. */
  private void bindUser(final boolean serverAdministrator) {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "dbadmin";
      }

      @Override
      public boolean isServerAdministrator() {
        return serverAdministrator;
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return true;
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    });
  }
}
