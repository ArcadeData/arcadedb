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

import com.arcadedb.TestHelper;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13573: a transaction that is armed asks the committed UNIQUE index for the keys written since the last ask, so a client that
 * answers each statement can refuse a duplicate at the statement; one that is not armed pays nothing and is refused at commit.
 */
class EarlyUniqueKeyCheckTest extends TestHelper {
  @BeforeEach
  void schema() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Euk").createProperty("k", Type.STRING);
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "Euk", "k");
      database.newVertex("Euk").set("k", "a").save();
    });
  }

  @Test
  void aKeyACommittedRecordHoldsIsRefusedWhenAsked() {
    database.begin();
    try {
      final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
      tx.armEarlyUniqueCheck();
      database.newVertex("Euk").set("k", "b").save();
      database.newVertex("Euk").set("k", "a").save();
      assertThatThrownBy(tx::checkClaimedUniqueKeys).isInstanceOf(DuplicatedKeyException.class).hasMessageContaining("a");
    } finally {
      database.rollback();
    }
  }

  @Test
  void aKeyIsAskedForOnceAndNewAndNullKeysPass() {
    database.begin();
    try {
      final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
      tx.armEarlyUniqueCheck();
      database.newVertex("Euk").set("k", "b").save();
      database.newVertex("Euk").save();
      tx.checkClaimedUniqueKeys();
      database.newVertex("Euk").set("k", "c").save();
      tx.checkClaimedUniqueKeys();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(database.countType("Euk", false)).isEqualTo(4L);
  }

  @Test
  void aKeyTheTransactionDeletedIsFree() {
    database.begin();
    try {
      final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
      tx.armEarlyUniqueCheck();
      database.query("sql", "select from Euk where k = 'a'").stream().forEach(r -> r.getRecord().get().delete());
      database.newVertex("Euk").set("k", "a").save();
      tx.checkClaimedUniqueKeys();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(database.countType("Euk", false)).isEqualTo(1L);
  }

  /**
   * {@code SET n:Label} makes the node again under the type of the new label set and deletes the first one, which held its key a moment:
   * the first write is no claim at the end of the statement (what langchain-neo4j's {@code MERGE (s:__Entity__ {id: row.id}) SET s:$(row.type)}
   * does for every entity).
   */
  @Test
  void aKeyTheStatementMovedToAnotherLabelSetIsNotADuplicateOfItself() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (b:Eu) REQUIRE b.id IS UNIQUE").close();
    database.begin();
    try {
      final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
      tx.armEarlyUniqueCheck();
      database.command("opencypher", "CREATE (n:Eu {id: 'foo'}) SET n:Ev").close();
      tx.checkClaimedUniqueKeys();
      database.command("opencypher", "MERGE (n:Eu {id: 'bar'}) SET n:Ew").close();
      database.command("opencypher", "UNWIND ['x', 'y'] AS id MERGE (n:Eu {id: id}) SET n:$(id)").close();
      tx.checkClaimedUniqueKeys();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(database.query("opencypher", "MATCH (n:Eu) RETURN count(n) AS c").next().<Long>getProperty("c")).isEqualTo(4L);
  }

  @Test
  void aKeyACommittedNodeHoldsIsStillRefusedAfterALabelChange() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (b:Eu) REQUIRE b.id IS UNIQUE").close();
    database.command("opencypher", "CREATE (:Eu {id: 'dup'})").close();
    database.begin();
    try {
      final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
      tx.armEarlyUniqueCheck();
      try {
        database.command("opencypher", "CREATE (n:Eu {id: 'dup'}) SET n:Ev").close();
      } catch (final DuplicatedKeyException e) {
        // refused at the write, as it is when no label is set
        return;
      }
      assertThatThrownBy(tx::checkClaimedUniqueKeys).isInstanceOf(DuplicatedKeyException.class).hasMessageContaining("dup");
    } finally {
      database.rollback();
    }
  }

  @Test
  void aKeyOfANonUniqueIndexIsNeverRefused() {
    database.transaction(() -> {
      database.getSchema().createVertexType("EukPlain").createProperty("k", Type.STRING);
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "EukPlain", "k");
      database.newVertex("EukPlain").set("k", "a").save();
    });
    database.begin();
    try {
      final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
      tx.armEarlyUniqueCheck();
      database.newVertex("EukPlain").set("k", "a").save();
      database.newVertex("EukPlain").set("k", "a").save();
      tx.checkClaimedUniqueKeys();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(database.countType("EukPlain", false)).isEqualTo(3L);
  }

  @Test
  void aTransactionThatIsNotArmedIsRefusedAtCommit() {
    database.begin();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    final MutableVertex duplicate = database.newVertex("Euk").set("k", "a");
    duplicate.save();
    tx.checkClaimedUniqueKeys();
    assertThatThrownBy(database::commit).isInstanceOf(DuplicatedKeyException.class);
  }
}
