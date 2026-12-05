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

import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Setting values the importer used to take and then not honour: an unknown fileType was logged and replaced by content sniffing,
 * parallel 0 (or less) created a type with no bucket and failed on the first record, and a typeIdProperty the documents source has
 * no column for created an empty property with a unique index and answered OK.
 */
class ImporterSettingValuesTest {
  private static final String DATABASE = "target/databases/test-import-setting-values";
  private static final File   FILE     = new File("target/importer-setting-values.csv");

  @BeforeEach
  @AfterEach
  void cleanUp() {
    FILE.delete();
    final DatabaseFactory factory = new DatabaseFactory(DATABASE);
    if (factory.exists())
      factory.open().drop();
    else
      FileUtils.deleteRecursively(new File(DATABASE));
    TestHelper.checkActiveDatabases();
  }

  private void importDocuments(final String... extraArgs) throws Exception {
    importDocumentsOf("id,name\n1,A\n2,B\n", extraArgs);
  }

  private void importDocumentsOf(final String content, final String... extraArgs) throws Exception {
    Files.writeString(FILE.toPath(), content, StandardCharsets.UTF_8);
    final String[] base = { "-documents", "file://" + FILE.getAbsolutePath(), "-database", DATABASE, "-forceDatabaseCreate", "true",
        "-documentType", "Doc" };
    final String[] args = new String[base.length + extraArgs.length];
    System.arraycopy(base, 0, args, 0, base.length);
    System.arraycopy(extraArgs, 0, args, base.length, extraArgs.length);
    new Importer(args).load();
  }

  @Test
  void anUnknownFileTypeIsRefused() {
    assertThatThrownBy(() -> importDocuments("-documentsFileType", "csvx")).hasStackTraceContaining("File type 'csvx' is not supported");
  }

  @Test
  void parallelBelowOneIsRefused() {
    assertThatThrownBy(() -> importDocuments("-parallel", "0")).hasStackTraceContaining("Invalid value '0' for -parallel");
    assertThatThrownBy(() -> importDocuments("-parallel", "-2")).hasStackTraceContaining("Invalid value '-2' for -parallel");
  }

  @Test
  void aTypeIdPropertyTheDocumentsHaveNoColumnForIsRefused() {
    assertThatThrownBy(() -> importDocuments("-typeIdProperty", "nosuch")).hasStackTraceContaining("Property Id 'Doc.nosuch' is null");
  }

  @Test
  void aTypeIdPropertyOfTheHeaderStillImports() throws Exception {
    importDocuments("-typeIdProperty", "id", "-typeIdUnique", "true");

    try (final var database = new DatabaseFactory(DATABASE).open()) {
      assertThat(database.countType("Doc", false)).isEqualTo(2L);
    }
  }

  @Test
  void aHeaderOnlySourceIsCheckedAgainstItsHeader() throws Exception {
    assertThatThrownBy(() -> importDocumentsOf("id,name\n", "-typeIdProperty", "nosuch")).hasStackTraceContaining(
        "Property Id 'Doc.nosuch' is null");

    importDocumentsOf("id,name\n", "-typeIdProperty", "id");
  }

  @Test
  void aColumnTheSampledRowsLeftEmptyIsStillAColumn() throws Exception {
    // the sampled first row is short, so the analysis derives no property for "id", which the header declares
    importDocumentsOf("name,id\nA\nB,2\n", "-typeIdProperty", "id", "-analysisLimitEntries", "1");

    assertThatThrownBy(() -> importDocumentsOf("name,id\nA\nB,2\n", "-typeIdProperty", "nosuch", "-analysisLimitEntries", "1"))
        .hasStackTraceContaining("Property Id 'Doc.nosuch' is null");
  }
}
