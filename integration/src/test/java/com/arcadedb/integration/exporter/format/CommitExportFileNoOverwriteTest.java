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
package com.arcadedb.integration.exporter.format;

import com.arcadedb.integration.exporter.ExportException;
import com.arcadedb.integration.exporter.ExporterContext;
import com.arcadedb.integration.exporter.ExporterSettings;
import com.arcadedb.integration.importer.ConsoleLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15976 review: the no-overwrite commit must never replace a target that already exists.
 * {@code Files.move} with {@code ATOMIC_MOVE} and without {@code REPLACE_EXISTING} does not guarantee that -
 * on OpenJDK it performs a plain rename and replaces the target - so the commit publishes with
 * {@link Files#createLink(Path, Path)}, which fails atomically when the target is there.
 */
class CommitExportFileNoOverwriteTest {

  @TempDir
  Path directory;

  /**
   * A minimal concrete exporter exposing the staging helpers. The database is never touched by them.
   */
  private static class TestExporter extends AbstractExporterFormat {
    TestExporter(final boolean overwrite) {
      super(null, settings(overwrite), new ExporterContext(), new ConsoleLogger(0));
    }

    private static ExporterSettings settings(final boolean overwrite) {
      final ExporterSettings settings = new ExporterSettings();
      settings.overwriteFile = overwrite;
      return settings;
    }

    @Override
    public void exportDatabase() {
    }

    @Override
    public String getName() {
      return "test";
    }
  }

  @Test
  void noOverwriteCommitRefusesToReplaceAnExistingTarget() throws Exception {
    final TestExporter exporter = new TestExporter(false);
    final File target = directory.resolve("export.jsonl.tgz").toFile();
    final File temp = exporter.createTempExportFile(target);
    try {
      Files.writeString(temp.toPath(), "new-export", StandardCharsets.UTF_8);
      Files.writeString(target.toPath(), "previous-export", StandardCharsets.UTF_8);

      assertThatThrownBy(() -> exporter.commitExportFile(temp, target))
          .isInstanceOfAny(FileAlreadyExistsException.class, ExportException.class);

      assertThat(Files.readString(target.toPath(), StandardCharsets.UTF_8))
          .as("the existing target after a refused no-overwrite commit").isEqualTo("previous-export");
      assertThat(temp).as("the staged temp the caller must clean up after a refused commit").exists();
    } finally {
      exporter.deleteTempExportFile(temp);
    }
  }

  @Test
  void noOverwriteCommitPublishesWhenTheTargetIsAbsent() throws Exception {
    final TestExporter exporter = new TestExporter(false);
    final File target = directory.resolve("export.jsonl.tgz").toFile();
    final File temp = exporter.createTempExportFile(target);
    Files.writeString(temp.toPath(), "new-export", StandardCharsets.UTF_8);

    exporter.commitExportFile(temp, target);

    assertThat(Files.readString(target.toPath(), StandardCharsets.UTF_8)).isEqualTo("new-export");
    assertThat(temp).as("the temp name once its content is published at the target").doesNotExist();
  }

  @Test
  void stagingStaysBoundedForALongTargetName() throws Exception {
    final TestExporter exporter = new TestExporter(false);
    // 230 CHARACTERS FIT A 255-BYTE LIMIT ALONGSIDE THE .exporting LOCK, BUT NOT AS A TEMP PREFIX ON TOP OF THEM
    final File target = directory.resolve("a".repeat(230) + ".tgz").toFile();
    final File temp = exporter.createTempExportFile(target);
    try {
      assertThat(temp.getName()).startsWith(".arcadedb-export-").hasSizeLessThan(60);
      Files.writeString(temp.toPath(), "new-export", StandardCharsets.UTF_8);
      exporter.commitExportFile(temp, target);
      assertThat(Files.readString(target.toPath(), StandardCharsets.UTF_8)).isEqualTo("new-export");
    } finally {
      exporter.deleteTempExportFile(temp);
      target.delete();
    }
  }
}
