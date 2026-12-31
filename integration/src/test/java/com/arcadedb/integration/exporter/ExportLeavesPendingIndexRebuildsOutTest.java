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
package com.arcadedb.integration.exporter;

import com.arcadedb.TestHelper;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.PendingIndexRebuild;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The definitions of the indexes a truncate dropped and did not create again are internal to the database (issue #14339): an export
 * leaves them out, and the other extensions in.
 */
class ExportLeavesPendingIndexRebuildsOutTest extends TestHelper {
  private static final String EXPORT = "export-pending-index-rebuild.jsonl.gz";

  @AfterEach
  void deleteTheExport() {
    new File("exports", EXPORT).delete();
  }

  @Test
  void theExportedSchemaHasNoPendingIndexRebuild() throws IOException {
    final DocumentType type = database.getSchema().createDocumentType("Doc");
    type.createProperty("id", Type.INTEGER);
    final TypeIndex index = type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
    final LocalSchema schema = database.getSchema().getEmbedded();
    schema.setExtension("someModule", new JSONObject().put("mode", "fast"));
    schema.dropIndexesKeepingDefinitions(List.of(PendingIndexRebuild.of(index)));
    assertThat(schema.getExtension(LocalSchema.PENDING_INDEX_REBUILD)).isNotNull();

    database.command("sql", "export database file://" + EXPORT + " with `overwrite` = true").close();

    final JSONObject exported = schemaLine(new File("exports", EXPORT));
    final JSONObject extensions = exported.getJSONObject("extensions");
    assertThat(extensions.has(LocalSchema.PENDING_INDEX_REBUILD)).isFalse();
    assertThat(extensions.getJSONObject("someModule").getString("mode")).isEqualTo("fast");
    // the database keeps its own
    assertThat(schema.getExtension(LocalSchema.PENDING_INDEX_REBUILD)).isNotNull();
  }

  private static JSONObject schemaLine(final File file) throws IOException {
    try (final BufferedReader reader = new BufferedReader(
        new InputStreamReader(new GZIPInputStream(Files.newInputStream(file.toPath())), StandardCharsets.UTF_8))) {
      for (String line = reader.readLine(); line != null; line = reader.readLine()) {
        final JSONObject json = new JSONObject(line);
        if ("schema".equals(json.getString("t")))
          return json.getJSONObject("c");
      }
    }
    throw new AssertionError("no schema line in " + file);
  }
}
