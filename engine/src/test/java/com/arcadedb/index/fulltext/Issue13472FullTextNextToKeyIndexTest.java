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
package com.arcadedb.index.fulltext;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.utility.RWLockContext;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13472: a FULL_TEXT index and a key index (LSM_TREE) sit side by side on the same properties, as a Neo4j TEXT or
 * FULLTEXT index does next to a RANGE one. Before, a type held one index per property list outside COLUMNAR, and the second
 * request was refused ("already exists on the same properties as LSM_TREE").
 */
class Issue13472FullTextNextToKeyIndexTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.body STRING");
  }

  @Test
  void aFullTextIndexComesNextToAKeyIndex() {
    database.command("sql", "CREATE INDEX ON Doc (body) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT");

    assertBothIndexes("Doc[body]", "Doc[body]_fulltext");
    reopenDatabase();
    assertBothIndexes("Doc[body]", "Doc[body]_fulltext");
  }

  @Test
  void aKeyIndexComesNextToAFullTextIndex() {
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT");
    database.command("sql", "CREATE INDEX ON Doc (body) NOTUNIQUE");

    assertBothIndexes("Doc[body]_lsm_tree", "Doc[body]");
    reopenDatabase();
    assertBothIndexes("Doc[body]_lsm_tree", "Doc[body]");
  }

  @Test
  void droppingOneLeavesTheOtherFoundAsBefore() {
    database.command("sql", "CREATE INDEX ON Doc (body) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT");

    database.command("sql", "DROP INDEX `Doc[body]`");
    final DocumentType type = database.getSchema().getType("Doc");
    // alone again, the FULL_TEXT index is the one the untyped lookups find, as it was before the key index came
    assertThat(type.getPolymorphicIndexByProperties("body").getName()).isEqualTo("Doc[body]_fulltext");
    assertThat(type.getIndexByProperties("body").getName()).isEqualTo("Doc[body]_fulltext");
    assertThat(type.getAllIndexes(false)).hasSize(1);
    reopenDatabase();
    assertThat(database.getSchema().getType("Doc").getPolymorphicIndexByProperties("body").getName()).isEqualTo("Doc[body]_fulltext");

    // and a key index can come back next to it
    database.command("sql", "CREATE INDEX ON Doc (body) NOTUNIQUE");
    assertBothIndexes("Doc[body]", "Doc[body]_fulltext");

    database.command("sql", "DROP INDEX `Doc[body]_fulltext`");
    assertThat(database.getSchema().getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactly("Doc[body]");
  }

  @Test
  void bothIndexesAreMaintainedByEveryWrite() {
    database.command("sql", "CREATE INDEX ON Doc (body) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Doc SET body = 'quick brown fox'");
      database.command("sql", "INSERT INTO Doc SET body = 'lazy dog'");
    });

    assertThat(count("SELECT count() AS c FROM Doc WHERE body = 'lazy dog'")).isEqualTo(1L);
    assertThat(count("SELECT count() AS c FROM Doc WHERE SEARCH_INDEX('Doc[body]_fulltext', 'brown') = true")).isEqualTo(1L);

    database.transaction(() -> database.command("sql", "UPDATE Doc SET body = 'lazy cat' WHERE body = 'lazy dog'"));
    assertThat(count("SELECT count() AS c FROM Doc WHERE body = 'lazy dog'")).isZero();
    assertThat(count("SELECT count() AS c FROM Doc WHERE body = 'lazy cat'")).isEqualTo(1L);
    assertThat(count("SELECT count() AS c FROM Doc WHERE SEARCH_INDEX('Doc[body]_fulltext', 'cat') = true")).isEqualTo(1L);
    assertThat(count("SELECT count() AS c FROM Doc WHERE SEARCH_INDEX('Doc[body]_fulltext', 'dog') = true")).isZero();
  }

  @Test
  void aSubTypeFindsBothIndexesOfItsSuperType() {
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT");
    database.command("sql", "CREATE INDEX ON Doc (body) NOTUNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE Memo EXTENDS Doc");

    final LocalDocumentType memo = (LocalDocumentType) database.getSchema().getType("Memo");
    assertThat(memo.getPolymorphicIndexByProperties(List.of("body"), Schema.INDEX_TYPE.LSM_TREE).getName())
        .isEqualTo("Doc[body]_lsm_tree");
    assertThat(memo.getPolymorphicIndexByProperties(List.of("body"), Schema.INDEX_TYPE.FULL_TEXT).getName()).isEqualTo("Doc[body]");

    database.transaction(() -> database.command("sql", "INSERT INTO Memo SET body = 'lazy dog'"));
    assertThat(count("SELECT count() AS c FROM Memo WHERE body = 'lazy dog'")).isEqualTo(1L);
    assertThat(count("SELECT count() AS c FROM Doc WHERE SEARCH_INDEX('Doc[body]', 'dog') = true")).isEqualTo(1L);
  }

  /**
   * Two unnamed builds of the two families on the same properties, both past the name they derive before the schema lock and
   * waiting for it: the second to get the lock must not publish its index under the name the first one took, or the first index
   * is no longer reachable by name. The name is decided under the lock.
   */
  @Test
  void twoFamiliesBuiltAtOnceTakeDistinctNames() throws Exception {
    final Schema schema = database.getSchema();
    final List<Throwable> failures = new CopyOnWriteArrayList<>();
    final Thread fullText = new Thread(() -> build(schema, Schema.INDEX_TYPE.FULL_TEXT, failures), "build-full-text");
    final Thread key = new Thread(() -> build(schema, Schema.INDEX_TYPE.LSM_TREE, failures), "build-key");

    ((DatabaseInternal) database).executeInWriteLock(() -> {
      fullText.start();
      key.start();
      // both builds wait for the database write lock this thread holds, so both derived their name with no index there
      awaitWaitingForTheWriteLock(fullText);
      awaitWaitingForTheWriteLock(key);
      return null;
    });
    fullText.join(30_000);
    key.join(30_000);
    assertThat(failures).isEmpty();

    final LocalDocumentType type = (LocalDocumentType) schema.getType("Doc");
    final TypeIndex keyIndex = type.getIndexByProperties(List.of("body"), Schema.INDEX_TYPE.LSM_TREE);
    final TypeIndex fullTextIndex = type.getIndexByProperties(List.of("body"), Schema.INDEX_TYPE.FULL_TEXT);
    assertThat(keyIndex).isNotNull();
    assertThat(fullTextIndex).isNotNull();
    assertThat(keyIndex.getName()).isNotEqualTo(fullTextIndex.getName());
    assertThat(schema.getIndexByName(keyIndex.getName())).isSameAs(keyIndex);
    assertThat(schema.getIndexByName(fullTextIndex.getName())).isSameAs(fullTextIndex);
  }

  /**
   * A key index replaced by a request that fails is put back by the builder, from its definition: under its own manual name,
   * not under the name an unnamed key index next to the FULL_TEXT one would get.
   */
  @Test
  void aRestoredKeyIndexKeepsItsManualName() {
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT");
    database.command("sql", "CREATE INDEX HandPicked ON Doc (body) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Doc SET body = 'same'");
      database.command("sql", "INSERT INTO Doc SET body = 'same'");
    });

    // a UNIQUE replacement cannot be built over the duplicate keys: the replaced index is restored
    assertThatThrownBy(() -> database.getSchema().buildTypeIndex("Doc", new String[] { "body" }).withType(Schema.INDEX_TYPE.LSM_TREE)
        .withUnique(true).withReplaceIfIncompatible(true).create()).isInstanceOf(RuntimeException.class);

    assertThat(database.getSchema().existsIndex("HandPicked")).isTrue();
    assertThat(database.getSchema().getIndexByName("HandPicked").isUnique()).isFalse();
    assertThat(database.getSchema().existsIndex("Doc[body]_lsm_tree")).isFalse();
    assertThat(database.getSchema().getIndexByName("Doc[body]").getType()).isEqualTo(Schema.INDEX_TYPE.FULL_TEXT);
  }

  private static void build(final Schema schema, final Schema.INDEX_TYPE indexType, final List<Throwable> failures) {
    try {
      schema.buildTypeIndex("Doc", new String[] { "body" }).withType(indexType).withUnique(false).create();
    } catch (final Throwable t) {
      failures.add(t);
    }
  }

  private static void awaitWaitingForTheWriteLock(final Thread thread) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (System.nanoTime() < deadline) {
      if (thread.getState() == Thread.State.WAITING)
        for (final StackTraceElement frame : thread.getStackTrace())
          if (frame.getClassName().equals(RWLockContext.class.getName()) && frame.getMethodName().equals("writeLock"))
            return;
      Thread.sleep(5);
    }
    throw new AssertionError(thread.getName() + " never waited for the database write lock");
  }

  /** Both indexes registered under their names, each found by its family, and the key index by the untyped lookups. */
  private void assertBothIndexes(final String keyIndexName, final String fullTextIndexName) {
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType("Doc");
    final List<String> body = List.of("body");

    final TypeIndex key = type.getIndexByProperties(body, Schema.INDEX_TYPE.LSM_TREE);
    final TypeIndex fullText = type.getIndexByProperties(body, Schema.INDEX_TYPE.FULL_TEXT);
    assertThat(key.getName()).isEqualTo(keyIndexName);
    assertThat(key.getType()).isEqualTo(Schema.INDEX_TYPE.LSM_TREE);
    assertThat(fullText.getName()).isEqualTo(fullTextIndexName);
    assertThat(fullText.getType()).isEqualTo(Schema.INDEX_TYPE.FULL_TEXT);

    assertThat(type.getIndexByProperties("body")).isSameAs(key);
    assertThat(type.getPolymorphicIndexByProperties("body")).isSameAs(key);
    assertThat(new HashSet<>(type.getAllIndexes(false))).isEqualTo(Set.of(key, fullText));
    assertThat(type.getIndexesByProperties("body")).containsExactlyInAnyOrder(key, fullText);
    assertThat(database.getSchema().getIndexByName(keyIndexName)).isSameAs(key);
    assertThat(database.getSchema().getIndexByName(fullTextIndexName)).isSameAs(fullText);
  }

  private long count(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
