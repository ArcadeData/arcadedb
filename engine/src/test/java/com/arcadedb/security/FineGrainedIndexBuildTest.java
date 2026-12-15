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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.IndexBuildMode;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An index is shared by every user, and a build scans the records through the read rules of the user who runs it: a user with a
 * record or property read rule cannot create, rebuild or recompute one, so a record the rule hides is never missing from it for
 * everyone else. The refusal comes before anything is changed.
 */
class FineGrainedIndexBuildTest {
  private static final String   PATH        = "target/databases/FineGrainedIndexBuildTest";
  private static final String[] ALL         = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  private static final String   DENY_SECRET = FineGrainedRecordAccessTest.DENY_SECRET;
  private static final String   DENY_KEY    = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"key\",\"code\"]}";

  private DatabaseFactory factory;
  private Database        database;
  private RID             visible;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    final DocumentType item = database.getSchema().createDocumentType("Item");
    item.createProperty("key", Type.STRING);
    item.createProperty("code", Type.STRING);
    item.createProperty("tag", Type.STRING);
    item.createProperty("note", Type.STRING);
    item.createProperty("text", Type.STRING);
    item.createProperty("secret", Type.BOOLEAN);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Item", "key");
    database.command("sql", "CREATE INDEX ON Item (text) FULL_TEXT").close();

    database.transaction(() -> {
      visible = database.newDocument("Item").set("key", "k-visible", "code", "c-visible", "tag", "same", "text", "shared word",
          "secret", false).save().getIdentity();
      database.newDocument("Item").set("key", "k-hidden", "code", "c-hidden", "tag", "same", "text", "shared word",
          "secret", true).save();
    });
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

  private void rowRule() {
    PolicyTestUser.forDatabase(database).type("Item", ALL, DENY_SECRET).bind();
  }

  private void maskedKey() {
    PolicyTestUser.forDatabase(database).type("Item", ALL, DENY_KEY).bind();
  }

  private int entries(final String indexName, final Object key) {
    int count = 0;
    final IndexCursor cursor = database.getSchema().getIndexByName(indexName).get(new Object[] { key });
    while (cursor.hasNext()) {
      cursor.next();
      ++count;
    }
    return count;
  }

  private void assertOriginalIndexesComplete() {
    assertThat(entries("Item[key]", "k-visible")).isEqualTo(1);
    assertThat(entries("Item[key]", "k-hidden")).isEqualTo(1);
    assertThat(entries("Item[text]", "shared")).isEqualTo(2);
    assertThat(database.getSchema().existsIndex("Item[tag]")).isFalse();
    assertThat(database.getSchema().existsIndex("Item[code]")).isFalse();
  }

  private static void assertRefused(final Executable operation, final String what) {
    assertThatThrownBy(operation::execute).as(what).isInstanceOf(SecurityException.class)
        .hasMessageContaining("fine-grained read rules");
  }

  @Test
  void aUserWithReadRulesCannotBuildOrRebuildAnIndex() {
    for (final Runnable restrict : new Runnable[] { this::rowRule, this::maskedKey }) {
      restrict.run();
      assertRefused(() -> database.command("sql", "CREATE INDEX ON Item (tag) NOTUNIQUE").close(), "create");
      assertRefused(() -> database.getSchema().buildTypeIndex("Item", new String[] { "code" }).withType(Schema.INDEX_TYPE.LSM_TREE)
          .withBuildMode(IndexBuildMode.SORTED).withUnique(false).create(), "sorted create");
      assertRefused(() -> database.command("sql", "REBUILD INDEX `Item[key]`").close(), "named rebuild");
      assertRefused(() -> database.command("sql", "REBUILD INDEX *").close(), "wildcard rebuild");
      assertRefused(() -> database.command("sql", "REBUILD INDEX `Item[text]` WITH statsOnly = true").close(), "stats only");
      assertRefused(() -> database.getSchema().buildBucketIndex("Item", database.getSchema().getType("Item").getBuckets(false)
          .getFirst().getName(), new String[] { "tag" }).withType(Schema.INDEX_TYPE.LSM_TREE).create(), "bucket index");
      assertRefused(() -> database.command("sql", "CHECK DATABASE FIX").close(), "check database fix");

      PolicyTestUser.unbind(database);
      assertOriginalIndexesComplete();
    }
  }

  @Test
  void aSubtypeOrABucketWithNoRecordsCanStillBeAddedToAnIndexedType() {
    // new buckets hold no record, so there is nothing a rule could leave out of their index
    rowRule();
    database.command("sql", "CREATE DOCUMENT TYPE SubItem EXTENDS Item").close();
    database.command("sql", "CREATE BUCKET ItemExtra").close();
    database.command("sql", "ALTER TYPE Item BUCKET +ItemExtra").close();
    PolicyTestUser.unbind(database);
    assertThat(database.getSchema().existsType("SubItem")).isTrue();
    assertOriginalIndexesComplete();
  }

  @Test
  void aPopulatedTypeIsNotAttachedUnderAnIndexedSupertypeByAUserWithReadRules() {
    final DocumentType loose = database.getSchema().createDocumentType("Loose");
    loose.createProperty("key", Type.STRING);
    loose.createProperty("secret", Type.BOOLEAN);
    database.transaction(() -> {
      database.newDocument("Loose").set("key", "l-visible", "secret", false).save();
      database.newDocument("Loose").set("key", "l-hidden", "secret", true).save();
    });

    PolicyTestUser.forDatabase(database).type("Loose", ALL, DENY_SECRET).bind();
    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE Loose SUPERTYPE +Item").close()).satisfies(e -> {
      boolean refused = false;
      for (Throwable t = e; t != null; t = t.getCause())
        refused |= t instanceof SecurityException;
      assertThat(refused).as("a SecurityException in %s", e).isTrue();
    });

    PolicyTestUser.unbind(database);
    assertThat(database.getSchema().getType("Loose").isSubTypeOf("Item")).isFalse();
    assertOriginalIndexesComplete();
    // attached by a user without rules, both rows are in the supertype's index
    database.command("sql", "ALTER TYPE Loose SUPERTYPE +Item").close();
    assertThat(entries("Item[key]", "l-visible")).isEqualTo(1);
    assertThat(entries("Item[key]", "l-hidden")).isEqualTo(1);
  }

  @Test
  void aUserWithoutReadRulesStillBuildsCompleteIndexes() {
    database.command("sql", "CREATE INDEX ON Item (code) NOTUNIQUE").close();
    database.command("sql", "REBUILD INDEX `Item[key]`").close();
    database.command("sql", "REBUILD INDEX `Item[text]` WITH statsOnly = true").close();

    assertThat(entries("Item[code]", "c-visible")).isEqualTo(1);
    assertThat(entries("Item[code]", "c-hidden")).isEqualTo(1);
    assertThat(entries("Item[key]", "k-visible")).isEqualTo(1);
    assertThat(entries("Item[key]", "k-hidden")).isEqualTo(1);
    assertThat(entries("Item[text]", "shared")).isEqualTo(2);

    // the duplicate is between a row a read rule would hide and one it would not
    assertThatThrownBy(() -> database.command("sql", "CREATE INDEX ON Item (tag) UNIQUE").close()).satisfies(e -> {
      boolean duplicated = false;
      for (Throwable t = e; t != null; t = t.getCause())
        duplicated |= t instanceof DuplicatedKeyException;
      assertThat(duplicated).as("a DuplicatedKeyException in %s", e).isTrue();
    });
    assertThat(database.getSchema().existsIndex("Item[tag]")).isFalse();
  }

  @Test
  void aRestrictedTransactionCommitsIntoAnIndexCreatedMeanwhileOnAMaskedKey() throws Exception {
    maskedKey();
    database.begin();
    final var masked = database.lookupByRID(visible, true).asDocument();
    assertThat(masked.has("code")).isFalse();
    masked.modify().set("note", "changed").save();

    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread creator = new Thread(() -> {
      try {
        database.command("sql", "CREATE INDEX ON Item (code) NOTUNIQUE").close();
      } catch (final Throwable t) {
        failure.set(t);
      }
    });
    creator.start();
    // the creation may wait for this transaction to finish: commit whether it did or not
    creator.join(2_000);
    database.commit();
    creator.join();
    assertThat(failure.get()).isNull();

    PolicyTestUser.unbind(database);
    assertThat(entries("Item[code]", "c-visible")).isEqualTo(1);
    assertThat(entries("Item[code]", "c-hidden")).isEqualTo(1);
    try (final ResultSet rs = database.query("sql", "SELECT note, code FROM Item WHERE @rid = " + visible)) {
      final var row = rs.next();
      assertThat(row.<String>getProperty("note")).isEqualTo("changed");
      assertThat(row.<String>getProperty("code")).isEqualTo("c-visible");
    }
  }
}
