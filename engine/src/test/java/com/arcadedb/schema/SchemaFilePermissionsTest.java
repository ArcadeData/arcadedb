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
package com.arcadedb.schema;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.ComponentFile;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * Issue #15518: {@code schema.json} and {@code schema.prev.json} were created {@code 0600}, so another OS user could not
 * open a database whose data files it could read.
 */
class SchemaFilePermissionsTest {
  @TempDir
  Path tempDir;

  @BeforeEach
  void assumePosix() {
    assumeThat(FileSystems.getDefault().supportedFileAttributeViews()).contains("posix");
  }

  @Test
  void schemaFilesGetTheSamePermissionsAsAnyOtherNewFile() throws IOException {
    final Set<PosixFilePermission> normal = normalCreatePermissions();
    final Path path = createDatabase();

    assertThat(permissions(path.resolve(LocalSchema.SCHEMA_FILE_NAME))).isEqualTo(normal);
    assertThat(permissions(path.resolve(LocalSchema.SCHEMA_PREV_FILE_NAME))).isEqualTo(normal);
  }

  /** It can hold a setting that is a secret, so it is not widened. */
  @Test
  void databaseConfigurationFileStaysPrivate() throws IOException {
    final Path path = createDatabase();

    assertThat(permissions(path.resolve(LocalDatabase.CONFIGURATION_FILE_NAME))).isEqualTo(
        PosixFilePermissions.fromString("rw-------"));
  }

  @Test
  void aSchemaChangeKeepsThePermissionsOfTheSchemaFile() throws IOException {
    final Path path = createDatabase();
    final Path schema = path.resolve(LocalSchema.SCHEMA_FILE_NAME);

    // Wider than a umask of 022 lets a new file be, and narrower: neither may be replaced by the default
    for (final String mode : new String[] { "rw-rw-r--", "rw-r-----" }) {
      Files.setPosixFilePermissions(schema, PosixFilePermissions.fromString(mode));
      try (final DatabaseFactory factory = new DatabaseFactory(path.toString()); final Database database = factory.open()) {
        database.getSchema().createDocumentType("T" + mode.replace("-", "_"));
      }

      assertThat(permissions(schema)).isEqualTo(PosixFilePermissions.fromString(mode));
      assertThat(permissions(path.resolve(LocalSchema.SCHEMA_PREV_FILE_NAME))).isEqualTo(PosixFilePermissions.fromString(mode));
    }
  }

  /** Another user cannot read the private configuration file: the read-only open must still work, on default settings. */
  @Test
  void readOnlyOpenWorksWithoutAccessToTheConfigurationFile() throws IOException {
    final Path path = createDatabase();
    final Path configuration = path.resolve(LocalDatabase.CONFIGURATION_FILE_NAME);
    Files.setPosixFilePermissions(configuration, Set.of());
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString());
        final Database database = factory.open(ComponentFile.MODE.READ_ONLY)) {
      assertThat(database.countType("Person", false)).isEqualTo(1);
    } finally {
      Files.setPosixFilePermissions(configuration, PosixFilePermissions.fromString("rw-------"));
    }
  }

  private Path createDatabase() {
    final Path path = tempDir.resolve("db");
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString()); final Database database = factory.create()) {
      database.getSchema().createDocumentType("Person");
      database.transaction(() -> database.newDocument("Person").save());
    }
    return path;
  }

  private Set<PosixFilePermission> normalCreatePermissions() throws IOException {
    return permissions(Files.createFile(tempDir.resolve("reference")));
  }

  private static Set<PosixFilePermission> permissions(final Path file) throws IOException {
    return Files.getPosixFilePermissions(file);
  }
}
