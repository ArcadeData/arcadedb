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
package com.arcadedb.database;

import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A directory that holds no schema is no database: {@code open()} answers it as it answers a path with no directory
 * ({@link DatabaseNotFoundException}), as {@code DatabaseFactory.exists()} does, and writes nothing into it. A read-write open used to
 * open an empty database there, leaving a lock file, a WAL and the dictionary in whatever directory the path named (an empty one, the
 * directory that holds the databases, an unrelated one), and a read-only open failed on the missing dictionary with a
 * {@code DatabaseMetadataException} instead of saying that no database is there.
 */
class OpenOfADirectoryWithNoDatabaseTest {
  private final Path directory = Path.of("target", "databases", "OpenOfADirectoryWithNoDatabaseTest");

  @BeforeEach
  void createDirectory() throws IOException {
    FileUtils.deleteRecursively(directory.toFile());
    Files.createDirectories(directory);
  }

  @AfterEach
  void deleteDirectory() {
    // A failed assertion can leave a database of this directory open: close it, or the next test finds it in use
    final Database stillOpen = DatabaseFactory.getActiveDatabaseInstance(directory.toString());
    if (stillOpen != null && stillOpen.isOpen())
      stillOpen.close();
    FileUtils.deleteRecursively(directory.toFile());
  }

  @Test
  void anEmptyDirectoryIsNotADatabaseInEitherMode() {
    for (final ComponentFile.MODE mode : ComponentFile.MODE.values()) {
      assertThatThrownBy(() -> new DatabaseFactory(directory.toString()).open(mode)).isInstanceOf(DatabaseNotFoundException.class)
          .hasMessageContaining("holds no database");
      assertThat(listing()).as("the directory after a refused open in %s mode", mode).isEmpty();
    }
    assertThat(new DatabaseFactory(directory.toString()).exists()).isFalse();
  }

  @Test
  void aDirectoryOfOtherThingsIsLeftAsItIs() throws IOException {
    Files.writeString(directory.resolve("notes.txt"), "hello");
    Files.createDirectory(directory.resolve("another-database"));
    final List<String> before = listing();

    for (final ComponentFile.MODE mode : ComponentFile.MODE.values()) {
      assertThatThrownBy(() -> new DatabaseFactory(directory.toString()).open(mode)).isInstanceOf(DatabaseNotFoundException.class);
      assertThat(listing()).as("the directory after a refused open in %s mode", mode).isEqualTo(before);
    }
  }

  @Test
  void aDatabaseCanStillBeCreatedInAnExistingDirectoryAndOpenedAfterwards() {
    final DatabaseFactory factory = new DatabaseFactory(directory.toString());
    final Database created = factory.create();
    created.getSchema().createDocumentType("Note");
    created.close();

    assertThat(factory.exists()).isTrue();
    for (final ComponentFile.MODE mode : ComponentFile.MODE.values()) {
      final Database opened = factory.open(mode);
      assertThat(opened.getSchema().existsType("Note")).isTrue();
      opened.close();
    }
  }

  @Test
  void aDatabaseWhoseSchemaFileWasLostStillOpensFromItsPreviousCopy() throws IOException {
    final DatabaseFactory factory = new DatabaseFactory(directory.toString());
    final Database created = factory.create();
    created.getSchema().createDocumentType("Note");
    created.getSchema().createDocumentType("Other");
    created.close();
    Files.deleteIfExists(directory.resolve("schema.json"));
    assertThat(directory.resolve("schema.prev.json")).exists();

    final Database opened = factory.open(ComponentFile.MODE.READ_ONLY);
    assertThat(opened.getSchema().existsType("Note")).isTrue();
    opened.close();
  }

  private List<String> listing() {
    final String[] names = directory.toFile().list();
    assertThat(names).isNotNull();
    return Arrays.stream(names).sorted().toList();
  }
}
