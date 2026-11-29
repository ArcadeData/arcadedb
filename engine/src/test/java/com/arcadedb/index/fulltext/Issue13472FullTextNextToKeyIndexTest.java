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
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.Schema;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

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

    assertThat(count("SELECT count(*) AS c FROM Doc WHERE body = 'lazy dog'")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS c FROM Doc WHERE SEARCH_INDEX('Doc[body]_fulltext', 'brown') = true")).isEqualTo(1L);

    database.transaction(() -> database.command("sql", "UPDATE Doc SET body = 'lazy cat' WHERE body = 'lazy dog'"));
    assertThat(count("SELECT count(*) AS c FROM Doc WHERE body = 'lazy dog'")).isZero();
    assertThat(count("SELECT count(*) AS c FROM Doc WHERE body = 'lazy cat'")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS c FROM Doc WHERE SEARCH_INDEX('Doc[body]_fulltext', 'cat') = true")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS c FROM Doc WHERE SEARCH_INDEX('Doc[body]_fulltext', 'dog') = true")).isZero();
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
    assertThat(count("SELECT count(*) AS c FROM Memo WHERE body = 'lazy dog'")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS c FROM Doc WHERE SEARCH_INDEX('Doc[body]', 'dog') = true")).isEqualTo(1L);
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
