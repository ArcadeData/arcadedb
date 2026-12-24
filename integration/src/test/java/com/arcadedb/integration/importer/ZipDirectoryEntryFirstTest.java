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
import com.arcadedb.integration.TestHelper;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The archive of a folder ({@code zip -r}) starts with the entry of the folder itself, and a ZipInputStream positioned on a directory
 * entry reads as an empty file: the import was refused as "it is empty" although the archive holds the file, or imported nothing.
 */
class ZipDirectoryEntryFirstTest {
  private static final String DATABASE = "target/databases/test-import-zip-directory-first";
  private static final String CSV      = "id,name\n1,Alice\n2,Bob\n3,Carol\n";

  private File writeZip(final String name) throws Exception {
    final File file = new File("target", name);
    try (final ZipOutputStream zip = new ZipOutputStream(new FileOutputStream(file))) {
      zip.putNextEntry(new ZipEntry("data/"));
      zip.closeEntry();
      zip.putNextEntry(new ZipEntry("data/nodes.csv"));
      zip.write(CSV.getBytes(StandardCharsets.UTF_8));
      zip.closeEntry();
    }
    return file;
  }

  @Test
  void theFirstFileEntryIsImportedWhenTheArchiveStartsWithADirectory() throws Exception {
    final File zipFile = writeZip("importer-zip-directory-first.zip");
    final DatabaseFactory factory = new DatabaseFactory(DATABASE);
    if (factory.exists())
      factory.open().drop();

    final Database db = factory.create();
    try {
      db.command("sql", "IMPORT DATABASE file://" + zipFile.getAbsolutePath() + " WITH documentType = D").close();

      assertThat(db.countType("D", false)).isEqualTo(3L);
    } finally {
      db.drop();
      zipFile.delete();
    }
    TestHelper.checkActiveDatabases();
  }

  /**
   * A reset replaces the consumed stream with a new one, positioned by its own code: it has to land on the same entry as the first
   * open, not on the directory.
   */
  @Test
  void aResetLeavesTheStreamOnTheFirstFileEntry() throws Exception {
    final File zipFile = writeZip("importer-zip-directory-reset.zip");
    try (final Source source = new SourceDiscovery("file://" + zipFile.getAbsolutePath()).getSource()) {
      assertThat(new String(source.inputStream.readAllBytes(), StandardCharsets.UTF_8)).isEqualTo(CSV);

      source.reset();

      assertThat(new String(source.inputStream.readAllBytes(), StandardCharsets.UTF_8)).isEqualTo(CSV);
    } finally {
      zipFile.delete();
    }
  }

  @Test
  void anEntryNamedAfterTheSeparatorIsStillSelected() throws Exception {
    final File zipFile = writeZip("importer-zip-directory-named.zip");
    final DatabaseFactory factory = new DatabaseFactory(DATABASE);
    if (factory.exists())
      factory.open().drop();

    final Database db = factory.create();
    try {
      db.command("sql", "IMPORT DATABASE file://" + zipFile.getAbsolutePath() + ":::data/nodes.csv WITH documentType = D").close();

      assertThat(db.countType("D", false)).isEqualTo(3L);
    } finally {
      db.drop();
      zipFile.delete();
    }
    TestHelper.checkActiveDatabases();
  }
}
