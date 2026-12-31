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
package com.arcadedb.security;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The rule {@link LocalSourceAccess} applies to a local path, whoever the caller is.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class LocalSourceAccessTest {
  private static final String PATH = "/srv/imports/data.csv";

  @Test
  void aCallerWithNoUserKeepsEveryPathWhenNoDirectoryIsListed() {
    assertThatNoException().isThrownBy(() -> LocalSourceAccess.check("IMPORT DATABASE", PATH, null, null));
    assertThatNoException().isThrownBy(() -> LocalSourceAccess.check("IMPORT DATABASE", PATH, "", null));
    assertThatNoException().isThrownBy(() -> LocalSourceAccess.check("IMPORT DATABASE", PATH, "  ", null));
  }

  @Test
  void theServerAdministratorKeepsEveryPathWhenNoDirectoryIsListed() {
    assertThatNoException().isThrownBy(() -> LocalSourceAccess.check("LOAD CSV", PATH, "", user(true)));
  }

  @Test
  void anotherUserIsRefusedEveryPathWhenNoDirectoryIsListed() {
    assertThatThrownBy(() -> LocalSourceAccess.check("LOAD CSV", PATH, null, user(false))).isInstanceOf(SecurityException.class)
        .hasMessageContaining("LOAD CSV")
        .hasMessageContaining(PATH)
        .hasMessageContaining("'tenant'")
        .hasMessageContaining(GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS.getKey());
  }

  @Test
  void aPathInsideAListedDirectoryIsAvailableToEveryUser() {
    final String listed = new File("target/local-source-access-test").getAbsolutePath();

    assertThatNoException().isThrownBy(() -> LocalSourceAccess.check("LOAD CSV", listed + "/a/b.csv", listed, user(false)));
    assertThatNoException().isThrownBy(() -> LocalSourceAccess.check("LOAD CSV", listed + "/a/b.csv", listed, user(true)));
    assertThatNoException().isThrownBy(() -> LocalSourceAccess.check("LOAD CSV", listed + "/a/b.csv", listed, null));
  }

  @Test
  void aPathOutsideEveryListedDirectoryIsRefusedToEveryUser() {
    final String listed = new File("target/local-source-access-test").getAbsolutePath();
    final String list = "," + listed + "/one, " + listed + "/two ,";

    for (final SecurityDatabaseUser user : new SecurityDatabaseUser[] { user(false), user(true), null })
      assertThatThrownBy(() -> LocalSourceAccess.check("IMPORT DATABASE", listed + "/three/b.csv", list, user)).isInstanceOf(
          SecurityException.class).hasMessageContaining("not allowed").hasMessageContaining(list);

    assertThatNoException().isThrownBy(() -> LocalSourceAccess.check("IMPORT DATABASE", listed + "/two/b.csv", list, null));
  }

  @Test
  void listingTheFilesystemRootGivesEveryUserEveryPath() {
    assertThatNoException().isThrownBy(() -> LocalSourceAccess.check("IMPORT DATABASE", PATH, File.listRoots()[0].getPath(), user(false)));
  }

  @Test
  void aPathOrAListedEntryThatCannotBeResolvedPermitsNothing() {
    final String listed = new File("target/local-source-access-test").getAbsolutePath();

    // THE PATH CANNOT BE RESOLVED: IT IS REFUSED AS ONE OUTSIDE THE DIRECTORIES, NOT FAILED WITH AN I/O ERROR
    assertThatThrownBy(() -> LocalSourceAccess.check("IMPORT DATABASE", listed + "/a\0b.csv", listed, user(true))).isInstanceOf(
        SecurityException.class).hasMessageContaining("not allowed");

    // A LISTED ENTRY THAT CANNOT BE RESOLVED IS SKIPPED, AND THE ONES AFTER IT STILL APPLY
    assertThatNoException().isThrownBy(() -> LocalSourceAccess.check("IMPORT DATABASE", listed + "/b.csv", "bad\0entry," + listed, null));
    assertThatThrownBy(() -> LocalSourceAccess.check("IMPORT DATABASE", PATH, "bad\0entry", user(true))).isInstanceOf(
        SecurityException.class);
  }

  @Test
  void aSymbolicLinkThatLeavesTheListedDirectoryIsRefused(@TempDir final Path root) throws IOException {
    final Path listed = Files.createDirectories(root.resolve("listed"));
    final Path outside = Files.createDirectories(root.resolve("outside"));
    Files.writeString(outside.resolve("data.csv"), "a,b\n");
    Files.writeString(listed.resolve("data.csv"), "a,b\n");
    try {
      Files.createSymbolicLink(listed.resolve("link"), outside);
    } catch (final UnsupportedOperationException | IOException | SecurityException e) {
      Assumptions.abort("symbolic links are not available: " + e);
    }

    assertThatNoException().isThrownBy(() -> LocalSourceAccess.check("LOAD CSV", listed + "/data.csv", listed.toString(), user(false)));
    assertThatThrownBy(() -> LocalSourceAccess.check("LOAD CSV", listed + "/link/data.csv", listed.toString(), user(false))).isInstanceOf(
        SecurityException.class).hasMessageContaining("not allowed");
  }

  @Test
  void aPathThatLeavesTheListedDirectoryIsRefused() {
    final String listed = new File("target/local-source-access-test").getAbsolutePath();

    assertThatThrownBy(() -> LocalSourceAccess.check("IMPORT DATABASE", listed + "/../outside.csv", listed, user(true))).isInstanceOf(
        SecurityException.class);
    // A DIRECTORY WHOSE NAME ONLY STARTS WITH THE LISTED ONE IS NOT INSIDE IT
    assertThatThrownBy(() -> LocalSourceAccess.check("IMPORT DATABASE", listed + "-other/b.csv", listed, user(true))).isInstanceOf(
        SecurityException.class);
  }

  @Test
  void theUserIsTheOneBoundToTheCallingThread() {
    final DatabaseFactory factory = new DatabaseFactory("target/databases/LocalSourceAccessTest");
    if (factory.exists())
      factory.open().drop();
    final Database database = factory.create();
    try {
      assertThat(LocalSourceAccess.currentUser(database)).isNull();
      assertThat(LocalSourceAccess.currentUser(null)).isNull();

      final SecurityDatabaseUser bound = user(false);
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(bound);
      assertThat(LocalSourceAccess.currentUser(database)).isSameAs(bound);
    } finally {
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
      database.drop();
      factory.close();
    }
  }

  private static SecurityDatabaseUser user(final boolean serverAdministrator) {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "tenant";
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
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    };
  }
}
