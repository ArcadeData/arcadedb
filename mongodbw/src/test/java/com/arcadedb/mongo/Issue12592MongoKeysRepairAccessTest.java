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
package com.arcadedb.mongo;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.security.SecurityDatabaseUser;
import de.bwaldvogel.mongo.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #12592: the correction of the keys an earlier release stored covers the records of the subtypes, which can have an access of
 * their own. A user who may not update them all leaves it to one who may, whose write does it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue12592MongoKeysRepairAccessTest {
  private static final String PATH = "target/databases/Issue12592MongoKeysRepairAccessTest";

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    final MongoDBDatabaseWrapper wrapper = new MongoDBDatabaseWrapper(database, null, null);
    assertThat(wrapper).isNotNull();
    database.getSchema().createDocumentType("Parent");
    insert(1);
    database.command("sql", "CREATE DOCUMENT TYPE Child EXTENDS Parent");

    // what a release that kept no key stored
    database.getSchema().getType("Parent").setCustomValue(MongoDBCollectionWrapper.KEYS_RECONCILED, null);
    database.getSchema().getEmbedded().setDerivedPropertiesProvider(null);
    database.transaction(() -> database.newDocument("Child").set("_id", 2).save());
    MongoKeys.keepOnEveryWrite(database);
  }

  @AfterEach
  void tearDown() {
    bind(null);
    while (database.isTransactionActive())
      database.rollback();
    MongoDBCollectionWrapper.forgetIdIndexes(database);
    database.drop();
    factory.close();
  }

  @Test
  void aUserWhoMayNotUpdateASubtypeLeavesTheCorrectionToOneWhoMay() {
    assertLeftToTheNextWriter(SecurityDatabaseUser.ACCESS.UPDATE_RECORD);
  }

  @Test
  void aUserWhoMayNotReadASubtypeLeavesTheCorrectionToOneWhoMay() {
    assertLeftToTheNextWriter(SecurityDatabaseUser.ACCESS.READ_RECORD);
  }

  private void assertLeftToTheNextWriter(final SecurityDatabaseUser.ACCESS denied) {
    final DocumentType parent = database.getSchema().getType("Parent");
    bind(new UserWithoutAccessToTheSubtype(database.getSchema().getType("Child").getBucketIds(false), denied));
    insert(3);
    bind(null);
    assertThat(parent.getCustomValue(MongoDBCollectionWrapper.KEYS_RECONCILED)).isNull();

    insert(4);

    assertThat(parent.getCustomValue(MongoDBCollectionWrapper.KEYS_RECONCILED)).isEqualTo(true);
    try (final ResultSet rs = database.query("sql", "SELECT FROM Child")) {
      assertThat(rs.next().<String>getProperty(MongoKeys.ID_KEY)).isEqualTo(MongoKeys.key(2));
    }
  }

  private void insert(final int id) {
    new MongoDBCollectionWrapper(database, "Parent").insertDocuments(List.of(new Document("_id", id)));
  }

  private void bind(final SecurityDatabaseUser user) {
    DatabaseContext.INSTANCE.init((DatabaseInternal) database).setCurrentUser(user);
  }

  /** May do everything, but one access to the records of the subtype. */
  private record UserWithoutAccessToTheSubtype(List<Integer> subtype, ACCESS denied) implements SecurityDatabaseUser {
    @Override
    public String getName() {
      return "limited";
    }

    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return true;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return access != denied || !subtype.contains(fileId);
    }

    @Override
    public boolean requestAccessOnType(final String typeName, final ACCESS access) {
      return access != denied || !"Child".equals(typeName);
    }

    @Override
    public long getResultSetLimit() {
      return -1L;
    }

    @Override
    public long getReadTimeout() {
      return -1L;
    }
  }
}
