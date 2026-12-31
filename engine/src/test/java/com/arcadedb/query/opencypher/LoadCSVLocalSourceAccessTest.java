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
package com.arcadedb.query.opencypher;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.sql.executor.Result;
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
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Which local files {@code LOAD CSV} opens: with no list of permitted directories a user that is not the server
 * administrator gets none, and with a list every user is held to it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class LoadCSVLocalSourceAccessTest {
  private static final String DB_PATH  = "target/databases/LoadCSVLocalSourceAccessTest";
  private static final String DATA_DIR = "target/test-data/LoadCSVLocalSourceAccessTest";

  private DatabaseFactory factory;
  private Database        database;
  private Path            permittedDir;
  private Path            otherDir;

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
    Files.writeString(permittedDir.resolve("inside.csv"), "a,b\n");
    Files.writeString(otherDir.resolve("outside.csv"), "c,d\n");
  }

  @AfterEach
  void tearDown() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS.reset();
    if (database != null && database.isOpen())
      database.drop();
    factory.close();
    FileUtils.deleteRecursively(new File(DATA_DIR));
  }

  @Test
  void aUserThatIsNotTheServerAdministratorGetsNoLocalFileWhenNoDirectoryIsListed() {
    bindUser(false);

    assertThatThrownBy(() -> loadCsv(permittedDir.resolve("inside.csv").toUri().toString()))
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining(GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS.getKey());
  }

  @Test
  void aBareLocalPathIsRefusedLikeAFileUrl() {
    bindUser(false);

    assertThatThrownBy(() -> loadCsv(permittedDir.resolve("inside.csv").toString())).isInstanceOf(SecurityException.class);
  }

  @Test
  void theRefusalDoesNotDependOnTheFileExisting() {
    bindUser(false);

    final SecurityException missing = catchSecurityException(permittedDir.resolve("missing.csv").toUri().toString());
    final SecurityException present = catchSecurityException(permittedDir.resolve("inside.csv").toUri().toString());

    assertThat(missing).isNotNull();
    assertThat(present).isNotNull();
    assertThat(missing.getMessage().replace("missing.csv", "inside.csv")).isEqualTo(present.getMessage());
  }

  @Test
  void theServerAdministratorKeepsLocalFilesWhenNoDirectoryIsListed() {
    bindUser(true);

    assertThat(loadCsv(permittedDir.resolve("inside.csv").toUri().toString())).hasSize(1);
  }

  @Test
  void anEmbeddedCallerWithNoUserKeepsLocalFiles() {
    assertThat(loadCsv(permittedDir.resolve("inside.csv").toUri().toString())).hasSize(1);
  }

  @Test
  void aListedDirectoryIsAvailableToAUserThatIsNotTheServerAdministrator() {
    bindUser(false);

    assertThat(loadCsv(permittedDir.resolve("inside.csv").toUri().toString(), listing(permittedDir))).hasSize(1);
  }

  @Test
  void aFileOutsideTheListedDirectoriesIsRefusedToEveryUser() {
    final ContextConfiguration serverConfiguration = listing(permittedDir);
    final String outside = otherDir.resolve("outside.csv").toUri().toString();

    bindUser(false);
    assertThatThrownBy(() -> loadCsv(outside, serverConfiguration)).isInstanceOf(SecurityException.class)
        .hasMessageContaining("not allowed");

    bindUser(true);
    assertThatThrownBy(() -> loadCsv(outside, serverConfiguration)).isInstanceOf(SecurityException.class)
        .hasMessageContaining("not allowed");
  }

  @Test
  void theListOfTheServerConfigurationAppliesInsideASubquery() {
    final ContextConfiguration serverConfiguration = listing(permittedDir);
    bindUser(true);

    final String inside = permittedDir.resolve("inside.csv").toUri().toString();
    final String outside = otherDir.resolve("outside.csv").toUri().toString();
    assertThat(run("CALL { LOAD CSV FROM '" + inside + "' AS row RETURN row } RETURN row", serverConfiguration)).hasSize(1);
    assertThatThrownBy(() -> run("CALL { LOAD CSV FROM '" + outside + "' AS row RETURN row } RETURN row", serverConfiguration))
        .isInstanceOf(SecurityException.class).hasMessageContaining("not allowed");
  }

  @Test
  void aPathThatLeavesTheListedDirectoryIsRefused() {
    bindUser(true);

    final String leaving = "file://" + permittedDir + "/../other/outside.csv";
    assertThatThrownBy(() -> loadCsv(leaving, listing(permittedDir))).isInstanceOf(SecurityException.class)
        .hasMessageContaining("not allowed");
  }

  @Test
  void theListedDirectoriesAreReadFromTheProcessWideSettingToo() {
    GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS.setValue(permittedDir.toString());
    bindUser(false);

    assertThat(loadCsv(permittedDir.resolve("inside.csv").toUri().toString())).hasSize(1);
    assertThatThrownBy(() -> loadCsv(otherDir.resolve("outside.csv").toUri().toString())).isInstanceOf(SecurityException.class);
  }

  private SecurityException catchSecurityException(final String url) {
    try {
      loadCsv(url);
      return null;
    } catch (final SecurityException e) {
      return e;
    }
  }

  private List<Result> loadCsv(final String url) {
    return run("LOAD CSV FROM '" + url + "' AS row RETURN row", new ContextConfiguration());
  }

  private List<Result> loadCsv(final String url, final ContextConfiguration configuration) {
    return run("LOAD CSV FROM '" + url + "' AS row RETURN row", configuration);
  }

  /** Runs the statement the way a server does: with the configuration it holds, which the database it opened does not inherit. */
  private List<Result> run(final String cypher, final ContextConfiguration configuration) {
    final List<Result> results = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", cypher, configuration)) {
        while (rs.hasNext())
          results.add(rs.next());
      }
    });
    return results;
  }

  /** The configuration of a server whose list of permitted directories names {@code dir}: only there, not in the process-wide setting. */
  private static ContextConfiguration listing(final Path dir) {
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS, dir.toString());
    return configuration;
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
