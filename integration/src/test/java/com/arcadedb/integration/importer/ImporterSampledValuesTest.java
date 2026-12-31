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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.Dictionary;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The values an import samples go in the schema dictionary only while it has room for them: the import completes without.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ImporterSampledValuesTest {
  @Test
  void theSamplesAreRegisteredWhenTheDictionaryHasRoom() throws IOException {
    importWithLimit(0L, true);
  }

  @Test
  void theImportCompletesWhenTheDictionaryHasNoRoomForTheSamples() throws IOException {
    importWithLimit(1L, false);
  }

  private void importWithLimit(final long maxRAM, final boolean samplesRegistered) throws IOException {
    final File csvFile = new File("target/importer-sampled-values.csv");
    csvFile.getParentFile().mkdirs();
    try (final FileWriter writer = new FileWriter(csvFile)) {
      writer.write("id,color\n1,red\n2,green\n3,blue\n");
    }

    final DatabaseFactory databaseFactory = new DatabaseFactory("target/databases/ImporterSampledValuesTest");
    if (databaseFactory.exists())
      databaseFactory.open().drop();

    final Database db = databaseFactory.create();
    try {
      final Dictionary dictionary = ((DatabaseInternal) db).getSchema().getEmbedded().getDictionary();
      for (int i = 0; i < 12; i++)
        dictionary.getIdByName(i + "x".repeat(50_000), true);
      db.getConfiguration().setValue(GlobalConfiguration.DICTIONARY_MAX_RAM, maxRAM);

      db.command("sql", "IMPORT DATABASE file://" + csvFile.getAbsolutePath());

      assertThat(db.countType("Document", true)).isEqualTo(3);
      assertThat(dictionary.getIdByName("color", false)).isNotEqualTo(-1);
      assertThat(dictionary.getIdByName("green", false) > -1).isEqualTo(samplesRegistered);
    } finally {
      db.drop();
      csvFile.delete();
      databaseFactory.close();
    }
    TestHelper.checkActiveDatabases();
  }
}
