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

import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseIsReopeningException;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Most of the API of a closed database says so with a {@link DatabaseIsClosedException}. The creation of a record, the counts and the
 * lookups of a type, which the close empties, said that the type "was not found", and a property created on a type kept past the close
 * failed with a NullPointerException.
 */
class ClosedDatabaseApiTest {
  private Path     directory;
  private Database database;
  private Schema   schema;
  private DocumentType type;

  @BeforeEach
  void closeADatabase() throws IOException {
    directory = Files.createTempDirectory("closed-database");
    database = new DatabaseFactory(directory.toString()).create();
    database.getSchema().createVertexType("Person");
    database.getSchema().createDocumentType("Note");
    schema = database.getSchema();
    type = schema.getType("Note");
    database.close();
  }

  @AfterEach
  void deleteDirectory() {
    FileUtils.deleteRecursively(directory.toFile());
  }

  @Test
  void creatingRecordsAndCountingAreRefusedAsClosed() {
    assertThatThrownBy(() -> database.newDocument("Note")).isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> database.newVertex("Person")).isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> database.countType("Note", true)).isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> database.countBucket("Note_0")).isInstanceOf(DatabaseIsClosedException.class);
  }

  @Test
  void aSchemaKeptPastTheCloseIsRefusedAsClosed() {
    assertThatThrownBy(() -> schema.getType("Note")).isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> type.createProperty("title", Type.STRING)).isInstanceOf(DatabaseIsClosedException.class);
  }

  @Test
  void aSchemaKeptPastTheCloseForAReopenIsRefusedAsReopening() throws IOException {
    final Path reopenDirectory = Files.createTempDirectory("reopening-database");
    try {
      final Database reopening = new DatabaseFactory(reopenDirectory.toString()).create();
      reopening.getSchema().createDocumentType("Note");
      final Schema keptSchema = reopening.getSchema();
      final DocumentType keptType = keptSchema.getType("Note");
      ((LocalDatabase) reopening).closeForReopen();

      // the retryable refusal, as the rest of the API of a handle closed to be reopened answers
      assertThatThrownBy(() -> keptSchema.getType("Note")).isInstanceOf(DatabaseIsReopeningException.class);
      assertThatThrownBy(() -> keptType.createProperty("title", Type.STRING)).isInstanceOf(DatabaseIsReopeningException.class);
      assertThatThrownBy(() -> reopening.countType("Note", true)).isInstanceOf(DatabaseIsReopeningException.class);
    } finally {
      FileUtils.deleteRecursively(reopenDirectory.toFile());
    }
  }
}
