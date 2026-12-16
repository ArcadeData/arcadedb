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
package com.arcadedb.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The write rules of property privileges across the whole life of a write: a record changed after its save and before the commit,
 * the schema constraints of a record whose properties are masked, the probes of an insert that skips a duplicate, and the values a
 * write compares with the stored ones.
 */
class FineGrainedWriteLifecycleTest {
  private static final String   PATH = "target/databases/FineGrainedWriteLifecycleTest";
  private static final String[] ALL  = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };

  private static final String DENY_SSN          = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"]}";
  private static final String DENY_OWNER_UPDATE = "{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"ownerId\"]}";
  private static final String DENY_EMB          = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"emb\"]}";
  private static final String DENY_EMB_UPDATE   = "{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"emb\"]}";

  private DatabaseFactory factory;
  private Database        database;
  private RID             ridOne;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    final DocumentType type = database.getSchema().createDocumentType("Person");
    type.createProperty("name", Type.STRING);
    type.createProperty("ssn", Type.STRING);
    type.createProperty("code", Type.STRING).setReadonly(true);
    type.createProperty("ownerId", Type.INTEGER);
    type.createProperty("emb", Type.ARRAY_OF_FLOATS);
    type.createProperty("tags", Type.LIST);

    database.transaction(() -> ridOne = database.newDocument("Person").set("name", "n1").set("ssn", "1").set("code", "C1")
        .set("ownerId", 7).set("emb", new float[] { 1f, 2f, 3f }).save().getIdentity());
  }

  @AfterEach
  void tearDown() {
    if (database == null)
      return;
    PolicyTestUser.unbind(database);
    if (database.isTransactionActive())
      database.rollback();
    database.drop();
    factory.close();
  }

  private List<Result> rows(final String sql) {
    final List<Result> list = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        list.add(rs.next());
    }
    return list;
  }

  /** The record as root stores it, with no rule applied. */
  private Document stored() {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(database.getDatabasePath());
    final SecurityDatabaseUser bound = context.getCurrentUser();
    context.setCurrentUser(null);
    try {
      return database.lookupByRID(ridOne, true).asDocument();
    } finally {
      context.setCurrentUser(bound);
    }
  }

  @Test
  void aPropertyAssignedAfterTheSaveIsJudgedByTheUpdateRulesAtTheCommit() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_OWNER_UPDATE).bind();

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument d = database.lookupByRID(ridOne, true).asDocument().modify();
      d.set("name", "renamed").save();
      d.set("ownerId", 99);
    })).isInstanceOf(SecurityException.class).hasMessageContaining("ownerId");

    assertThat(database.isTransactionActive()).isFalse();
    assertThat(stored().getInteger("ownerId")).isEqualTo(7);
    assertThat(stored().getString("name")).isEqualTo("n1");
  }

  @Test
  void aHiddenPropertyAssignedAfterTheSaveIsRefusedAtTheCommit() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument d = database.lookupByRID(ridOne, true).asDocument().modify();
      d.set("name", "renamed").save();
      d.set("ssn", "guess");
    })).isInstanceOf(SecurityException.class).hasMessageContaining("ssn");

    assertThat(stored().getString("ssn")).isEqualTo("1");
    assertThat(stored().getString("name")).isEqualTo("n1");
  }

  @Test
  void aHiddenPropertyRemovedAfterTheSaveIsRefusedAtTheCommit() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument d = database.lookupByRID(ridOne, true).asDocument().modify();
      d.set("name", "renamed").save();
      d.remove("ssn");
    })).isInstanceOf(SecurityException.class);

    assertThat(stored().getString("ssn")).isEqualTo("1");
  }

  @Test
  void aRecordCreatedAndSavedAgainIsJudgedAtTheCommitToo() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_OWNER_UPDATE).bind();

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument d = database.newDocument("Person").set("name", "fresh");
      d.save();
      d.set("name", "fresh2").save();
      d.set("ownerId", 5);
    })).isInstanceOf(SecurityException.class).hasMessageContaining("ownerId");

    PolicyTestUser.unbind(database);
    assertThat(rows("SELECT FROM Person WHERE name LIKE 'fresh%'")).isEmpty();
  }

  @Test
  void aRefusedSaveOfAQueuedRecordThatTheCallerSwallowsIsRefusedAgainByTheCommit() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_OWNER_UPDATE).bind();

    database.begin();
    final MutableDocument d = database.lookupByRID(ridOne, true).asDocument().modify();
    d.set("name", "queued").save();
    d.set("ownerId", 99);
    // the save refuses the update-denied property: the record stays queued with the refused value on it
    assertThatThrownBy(d::save).isInstanceOf(SecurityException.class).hasMessageContaining("ownerId");

    // the caller handles the refusal and goes on to commit
    assertThatThrownBy(database::commit).isInstanceOf(SecurityException.class).hasMessageContaining("ownerId");

    assertThat(database.isTransactionActive()).isFalse();
    assertThat(stored().getInteger("ownerId")).isEqualTo(7);
    assertThat(stored().getString("name")).isEqualTo("n1");
  }

  @Test
  void aRefusedSaveOfAQueuedRecordLeavesTheOtherRecordsOfTheTransactionCommittable() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_OWNER_UPDATE).bind();

    database.begin();
    database.newDocument("Person").set("name", "other").save();
    final MutableDocument d = database.lookupByRID(ridOne, true).asDocument().modify();
    d.set("name", "queued").save();
    d.set("ownerId", 99);
    assertThatThrownBy(d::save).isInstanceOf(SecurityException.class);
    // the caller puts the refused value back and commits: nothing is left to refuse
    d.set("ownerId", 7);
    database.commit();

    assertThat(stored().getString("name")).isEqualTo("queued");
    assertThat(stored().getInteger("ownerId")).isEqualTo(7);
    PolicyTestUser.unbind(database);
    assertThat(rows("SELECT FROM Person WHERE name = 'other'")).hasSize(1);
  }

  @Test
  void aVisibleChangeAfterTheSaveStillCommits() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_OWNER_UPDATE).bind();

    database.transaction(() -> {
      final MutableDocument d = database.lookupByRID(ridOne, true).asDocument().modify();
      d.set("name", "renamed").save();
      d.set("name", "renamed again");
    });

    assertThat(stored().getString("name")).isEqualTo("renamed again");
    assertThat(stored().getInteger("ownerId")).isEqualTo(7);
  }

  @Test
  void aReadonlyPropertyIsStillProtectedOnARecordWhoseOtherPropertiesAreMasked() {
    // control: no mask
    assertThatThrownBy(() -> database.transaction(() -> database.lookupByRID(ridOne, true).asDocument().modify().set("code", "X").save()))
        .isInstanceOf(ValidationException.class).hasMessageContaining("code");

    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();
    assertThatThrownBy(() -> database.transaction(() -> database.lookupByRID(ridOne, true).asDocument().modify().set("code", "X").save()))
        .isInstanceOf(ValidationException.class).hasMessageContaining("code");
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE Person SET code = 'X'").close()))
        .isInstanceOf(ValidationException.class).hasMessageContaining("code");

    assertThat(stored().getString("code")).isEqualTo("C1");
  }

  @Test
  void aReadonlyPropertyChangedAfterTheSaveIsRefusedAtTheCommitOnAMaskedRecord() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument d = database.lookupByRID(ridOne, true).asDocument().modify();
      d.set("name", "renamed").save();
      d.set("code", "X");
    })).isInstanceOf(ValidationException.class).hasMessageContaining("code");

    assertThat(stored().getString("code")).isEqualTo("C1");
  }

  @Test
  void aSkippedDuplicateAnswersNothingAboutAHiddenKey() {
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "Person", "ssn");
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    for (final String guess : new String[] { "1", "nope" })
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("sql", "INSERT INTO Person SET name = 'n3', ssn = '" + guess + "' ON DUPLICATE KEY SKIP").close()))
          .as(guess).isInstanceOf(SecurityException.class).hasMessageContaining("ssn");

    PolicyTestUser.unbind(database);
    assertThat(rows("SELECT FROM Person WHERE name = 'n3'")).isEmpty();
  }

  @Test
  void aSkippedDuplicateOnAVisibleKeyStillSkips() {
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "Person", "name");
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    final List<Result> out = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "INSERT INTO Person SET name = 'n1' ON DUPLICATE KEY SKIP")) {
        while (rs.hasNext())
          out.add(rs.next());
      }
    });
    assertThat(out).hasSize(1);
    assertThat((Boolean) out.getFirst().getProperty("@skipped")).isTrue();
  }

  @Test
  void aStoredVectorOfAHiddenPropertyDoesNotMakeAnUnrelatedUpdateRefuse() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_EMB).bind();

    database.transaction(() -> database.command("sql", "UPDATE Person SET name = 'renamed'").close());
    database.transaction(() -> database.lookupByRID(ridOne, true).asDocument().modify().set("tags", List.of("a")).save());

    assertThat(stored().getString("name")).isEqualTo("renamed");
    assertThat((float[]) stored().get("emb")).containsExactly(1f, 2f, 3f);
  }

  @Test
  void aStoredVectorOfAProtectedPropertyDoesNotMakeAnUnrelatedUpdateRefuse() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_EMB_UPDATE).bind();

    database.transaction(() -> database.command("sql", "UPDATE Person SET name = 'renamed'").close());
    assertThat(stored().getString("name")).isEqualTo("renamed");
    assertThat((float[]) stored().get("emb")).containsExactly(1f, 2f, 3f);

    // an actual change of the protected vector is still refused
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE Person SET emb = [9.0, 9.0, 9.0]").close()))
        .isInstanceOf(SecurityException.class).hasMessageContaining("emb");
  }

  @Test
  void anUnchangedListOrEmbeddedValueOfAProtectedPropertyIsNotAChange() {
    database.transaction(() -> database.lookupByRID(ridOne, true).asDocument().modify().set("tags", List.of("a", "b")).save());
    PolicyTestUser.forDatabase(database).type("Person", ALL,
        "{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"tags\"]}").bind();

    database.transaction(() -> database.command("sql", "UPDATE Person SET name = 'renamed'").close());
    assertThat(stored().getString("name")).isEqualTo("renamed");
  }
}
