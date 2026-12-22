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
import com.arcadedb.exception.SchemaException;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14391: most of the API of a closed database says so with a {@link DatabaseIsClosedException}. The creation of a record,
 * the counts and the lookups of a schema kept past the close, which the close empties, said that the type "was not found", and a
 * property created on a type kept past the close failed with a NullPointerException.
 */
class ClosedDatabaseApiTest {
  private static final String PATH = "target/databases/ClosedDatabaseApiTest";

  private DatabaseFactory factory;
  private LocalDatabase   database;
  private Schema          schema;
  private DocumentType    type;
  private String          bucketName;

  @BeforeEach
  void createDatabase() {
    factory = new DatabaseFactory(PATH);
    if (factory.exists())
      factory.open().drop();
    database = (LocalDatabase) factory.create();
    database.getSchema().createVertexType("Person");
    database.getSchema().createDocumentType("Note");
    schema = database.getSchema();
    type = schema.getType("Note");
    bucketName = type.getBuckets(false).getFirst().getName();
  }

  @AfterEach
  void dropDatabase() {
    if (!database.isOpen())
      database = (LocalDatabase) factory.open();
    database.drop();
    factory.close();
  }

  @Test
  void anOpenDatabaseStillSaysAMissingTypeOrBucketWasNotFound() {
    assertThatThrownBy(() -> schema.getType("Missing")).isInstanceOf(SchemaException.class)
        .isNotInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> schema.getBucketByName("Missing")).isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> schema.getIndexByName("Missing")).isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> database.countType("Missing", true)).isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> database.countBucket("Missing")).isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> database.newDocument("Missing")).isInstanceOf(SchemaException.class);
    assertThat(database.countType("Note", true)).isZero();
  }

  @Test
  void creatingRecordsAndCountingAreRefusedAsClosed() {
    database.close();

    assertThatThrownBy(() -> database.newDocument("Note")).isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> database.newEmbeddedDocument(null, "Note")).isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> database.newVertex("Person")).isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> database.countType("Note", true)).isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> database.countBucket(bucketName)).isInstanceOf(DatabaseIsClosedException.class);
  }

  @Test
  void aSchemaKeptPastTheCloseIsRefusedAsClosed() {
    database.close();

    assertThatThrownBy(() -> schema.getType("Note")).isInstanceOf(DatabaseIsClosedException.class)
        .isNotInstanceOf(DatabaseIsReopeningException.class);
    assertThatThrownBy(() -> schema.getBucketByName(bucketName)).isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> type.createProperty("title", Type.STRING)).isInstanceOf(DatabaseIsClosedException.class);
  }

  @Test
  void aSchemaChangeReachingTheWriteLockAfterTheCloseIsRefusedBeforeItRuns() {
    database.close();

    // What a schema change that waited for the write lock while a close took it finds: the check under the lock refuses it
    // before the callback reaches the dictionary the close released
    final AtomicBoolean ran = new AtomicBoolean();
    assertThatThrownBy(() -> database.recordFileChanges(() -> {
      ran.set(true);
      return null;
    })).isInstanceOf(DatabaseIsClosedException.class);
    assertThat(ran.get()).isFalse();
  }

  @Test
  void aSchemaKeptPastTheCloseForAReopenIsRefusedAsReopening() {
    database.closeForReopen();

    // The retryable refusal, as the rest of the API of a handle closed to be reopened answers
    assertThatThrownBy(() -> schema.getType("Note")).isInstanceOf(DatabaseIsReopeningException.class);
    assertThatThrownBy(() -> schema.getBucketByName(bucketName)).isInstanceOf(DatabaseIsReopeningException.class);
    assertThatThrownBy(() -> type.createProperty("title", Type.STRING)).isInstanceOf(DatabaseIsReopeningException.class);
    assertThatThrownBy(() -> database.newDocument("Note")).isInstanceOf(DatabaseIsReopeningException.class);
    assertThatThrownBy(() -> database.countType("Note", true)).isInstanceOf(DatabaseIsReopeningException.class);
  }
}
