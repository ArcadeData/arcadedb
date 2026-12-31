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
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13573: a transaction that is armed asks the committed UNIQUE index for a key when it writes it, so a client that answers
 * each statement can refuse a duplicate at the statement; one that is not armed pays nothing and is refused at commit.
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
  void aKeyACommittedRecordHoldsIsRefusedAtTheWrite() {
    database.begin();
    try {
      armedTransaction();
      database.newVertex("Euk").set("k", "b").save();
      assertThatThrownBy(() -> database.newVertex("Euk").set("k", "a").save()).isInstanceOf(DuplicatedKeyException.class)
          .hasMessageContaining("a");
      // the refused record is taken back whole, as one refused for a key of the same transaction is: the rest commits
      database.newVertex("Euk").set("k", "c").save();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(keysOf("Euk")).containsExactly("a", "b", "c");
  }

  @Test
  void newAndNullKeysPass() {
    database.begin();
    try {
      armedTransaction();
      database.newVertex("Euk").set("k", "b").save();
      database.newVertex("Euk").save();
      database.newVertex("Euk").save();
      database.newVertex("Euk").set("k", "c").save();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(countOf("Euk")).isEqualTo(5L);
  }

  @Test
  void aKeyTheTransactionDeletedIsFree() {
    database.begin();
    try {
      armedTransaction();
      database.query("sql", "select from Euk where k = 'a'").stream().forEach(r -> r.getRecord().get().delete());
      database.newVertex("Euk").set("k", "a").save();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(keysOf("Euk")).containsExactly("a");
  }

  /** A record written back with the key it holds, and one that leaves its key and comes back to it, are no duplicates of themselves. */
  @Test
  void aRecordKeepsAndRetakesItsOwnKey() {
    database.begin();
    try {
      armedTransaction();
      final MutableVertex holder = holderOf("a");
      holder.set("other", 1).save();
      holder.set("k", "z").save();
      holder.set("k", "a").save();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(keysOf("Euk")).containsExactly("a");
  }

  /** The order of the writes decides, as in Neo4j: the key its committed holder gave up first is free for the next record. */
  @Test
  void aKeyItsHolderGaveUpFirstIsFreeAndOneItStillHoldsIsNot() {
    database.transaction(() -> database.newVertex("Euk").set("k", "b").save());

    database.begin();
    try {
      armedTransaction();
      holderOf("a").set("k", "z").save();
      holderOf("b").set("k", "a").save();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(keysOf("Euk")).containsExactly("a", "z");

    // two records swapping their keys, the taker written first: its committed holder still has the key
    database.begin();
    try {
      armedTransaction();
      final MutableVertex taker = holderOf("z");
      assertThatThrownBy(() -> taker.set("k", "a").save()).isInstanceOf(DuplicatedKeyException.class);
    } finally {
      database.rollback();
    }
    assertThat(keysOf("Euk")).containsExactly("a", "z");
  }

  /** The index of a super type is one search space: a key held in a sub type is refused for the super type and the other way round. */
  @Test
  void aKeyHeldInAnotherTypeOfTheHierarchyIsRefused() {
    database.transaction(() -> {
      database.getSchema().createVertexType("EukSub").addSuperType("Euk");
      database.newVertex("EukSub").set("k", "sub").save();
    });
    database.begin();
    try {
      armedTransaction();
      assertThatThrownBy(() -> database.newVertex("Euk").set("k", "sub").save()).isInstanceOf(DuplicatedKeyException.class);
      assertThatThrownBy(() -> database.newVertex("EukSub").set("k", "a").save()).isInstanceOf(DuplicatedKeyException.class);
      // and a key two records of this transaction write in two types is refused as it always was
      database.newVertex("Euk").set("k", "both").save();
      assertThatThrownBy(() -> database.newVertex("EukSub").set("k", "both").save()).isInstanceOf(DuplicatedKeyException.class);
    } finally {
      database.rollback();
    }
  }

  /**
   * {@code SET n:Label} makes the node again under the type of the new label set, after it deleted the first one: the key is free when
   * the second record takes it (what langchain-neo4j's {@code MERGE (s:__Entity__ {id: row.id}) SET s:$(row.type)} does for every
   * entity), for a node of this transaction and for a committed one.
   */
  @Test
  void aKeyTheStatementMovedToAnotherLabelSetIsNotADuplicateOfItself() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (b:Eu) REQUIRE b.id IS UNIQUE").close();
    database.command("opencypher", "CREATE (:Eu {id: 'committed'})").close();
    database.begin();
    try {
      armedTransaction();
      database.command("opencypher", "CREATE (n:Eu {id: 'foo'}) SET n:Ev").close();
      database.command("opencypher", "MERGE (n:Eu {id: 'bar'}) SET n:Ew").close();
      database.command("opencypher", "UNWIND ['x', 'y'] AS id MERGE (n:Eu {id: id}) SET n:$(id)").close();
      database.command("opencypher", "MATCH (n:Eu {id: 'committed'}) SET n:Ez").close();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(database.query("opencypher", "MATCH (n:Eu) RETURN count(n) AS c").next().<Long>getProperty("c")).isEqualTo(5L);
  }

  /** A node that takes the key of a committed node is refused whatever it does with its labels next, or did before. */
  @Test
  void aKeyACommittedNodeHoldsIsRefusedForANodeThatChangesItsLabels() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (b:Eu) REQUIRE b.id IS UNIQUE").close();
    database.command("opencypher", "CREATE (:Eu {id: 'dup'})").close();
    database.begin();
    try {
      armedTransaction();
      assertThatThrownBy(() -> database.command("opencypher", "CREATE (n:Eu {id: 'dup'}) SET n:Ev").close())
          .hasRootCauseInstanceOf(DuplicatedKeyException.class).rootCause().hasMessageContaining("dup");
      assertThatThrownBy(() -> database.command("opencypher", "CREATE (n:Eu {id: 'free'}) SET n:Ev SET n.id = 'dup'").close())
          .hasRootCauseInstanceOf(DuplicatedKeyException.class).rootCause().hasMessageContaining("dup");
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
      armedTransaction();
      database.newVertex("EukPlain").set("k", "a").save();
      database.newVertex("EukPlain").set("k", "a").save();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(countOf("EukPlain")).isEqualTo(3L);
  }

  @Test
  void aTransactionThatIsNotArmedIsRefusedAtCommit() {
    database.begin();
    database.newVertex("Euk").set("k", "a").save();
    assertThatThrownBy(database::commit).isInstanceOf(DuplicatedKeyException.class);
  }

  /** The transaction object is used again by the next begin: what one transaction asked for must not be paid by the next. */
  @Test
  void theNextTransactionIsNotArmed() {
    database.begin();
    final TransactionContext tx = armedTransaction();
    assertThat(tx.isEarlyUniqueCheckArmed()).isTrue();
    database.newVertex("Euk").set("k", "b").save();
    database.commit();

    database.begin();
    assertThat(((DatabaseInternal) database).getTransaction().isEarlyUniqueCheckArmed()).isFalse();
    database.rollback();

    database.begin();
    armedTransaction();
    database.rollback();
    database.begin();
    assertThat(((DatabaseInternal) database).getTransaction().isEarlyUniqueCheckArmed()).isFalse();
    database.newVertex("Euk").set("k", "a").save();
    assertThatThrownBy(database::commit).isInstanceOf(DuplicatedKeyException.class);
  }

  /**
   * Issue #14734: a caller that arms the check for one statement of a transaction that is not its own takes it back, and the
   * writes after it are refused at commit again.
   */
  @Test
  void aDisarmedTransactionIsRefusedAtCommitAgain() {
    database.begin();
    final TransactionContext tx = armedTransaction();
    assertThatThrownBy(() -> database.newVertex("Euk").set("k", "a").save()).isInstanceOf(DuplicatedKeyException.class);

    tx.disarmEarlyUniqueCheck();
    assertThat(tx.isEarlyUniqueCheckArmed()).isFalse();
    database.newVertex("Euk").set("k", "a").save();
    assertThatThrownBy(database::commit).isInstanceOf(DuplicatedKeyException.class);
  }

  /**
   * The refusal at the write is the one the commit gives (issue #14071): a key this transaction takes off a record, which a
   * concurrent commit gave to another record meanwhile, is a conflict to retry and no duplicate.
   */
  @Test
  void aKeyAConcurrentCommitGaveToAnotherRecordIsAConflictAtTheWrite() throws Exception {
    database.begin();
    try {
      armedTransaction();
      final MutableVertex holder = holderOf("a");
      final RID holderRid = holder.getIdentity();
      holder.delete();
      commitFromAnotherThread(() -> {
        database.lookupByRID(holderRid, true).asVertex().modify().set("k", "moved").save();
        database.newVertex("Euk").set("k", "a").save();
      });

      assertThatThrownBy(() -> database.newVertex("Euk").set("k", "a").save()).isInstanceOf(ConcurrentModificationException.class)
          .isInstanceOf(NeedRetryException.class);
    } finally {
      database.rollback();
    }
    assertThat(keysOf("Euk")).containsExactly("a", "moved");
  }

  /** A key a concurrent commit took, which this transaction takes off no record, is a duplicate at the write whatever else it removes. */
  @Test
  void aKeyAConcurrentCommitTookFreshIsADuplicateAtTheWrite() throws Exception {
    database.begin();
    try {
      armedTransaction();
      holderOf("a").delete();
      commitFromAnotherThread(() -> database.newVertex("Euk").set("k", "fresh").save());

      assertThatThrownBy(() -> database.newVertex("Euk").set("k", "fresh").save()).isInstanceOf(DuplicatedKeyException.class);
    } finally {
      database.rollback();
    }
    assertThat(keysOf("Euk")).containsExactly("a", "fresh");
  }

  /**
   * A refusal at the write is thrown from inside the statement journal: the statement is taken back whole, its keys are free again,
   * and the transaction, still armed, commits the rest.
   */
  @Test
  void aStatementRefusedAtTheWriteIsTakenBackWithItsKeys() {
    database.begin();
    try {
      final TransactionContext tx = armedTransaction();
      database.newVertex("Euk").set("k", "before").save();

      final StatementSavepoint statement = tx.beginStatement();
      assertThat(statement).isNotNull();
      try {
        database.newVertex("Euk").set("k", "s1").save();
        assertThatThrownBy(() -> database.newVertex("Euk").set("k", "a").save()).isInstanceOf(DuplicatedKeyException.class);
        assertThat(tx.rollbackStatement(statement)).isTrue();
      } finally {
        tx.endStatement(statement);
      }

      assertThat(tx.isEarlyUniqueCheckArmed()).isTrue();
      assertThat(database.query("sql", "select from Euk where k = ?", "s1").hasNext()).isFalse();
      assertThat(database.query("sql", "select from Euk where k = ?", "before").hasNext()).isTrue();
      // the key the statement queued is free, and the committed one is still refused
      database.newVertex("Euk").set("k", "s1").save();
      assertThatThrownBy(() -> database.newVertex("Euk").set("k", "a").save()).isInstanceOf(DuplicatedKeyException.class);
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(keysOf("Euk")).containsExactly("a", "before", "s1");
  }

  /**
   * The same when the refusal is the conflict to retry (issue #14071): the statement that met it is taken back, the lanes hold what
   * they held before it, and the statement can run again in the same transaction.
   */
  @Test
  void aStatementRefusedAsAConflictAtTheWriteIsTakenBackAndCanRunAgain() throws Exception {
    database.begin();
    try {
      final TransactionContext tx = armedTransaction();
      database.newVertex("Euk").set("k", "before").save();
      final MutableVertex holder = holderOf("a");
      final RID holderRid = holder.getIdentity();

      final StatementSavepoint statement = tx.beginStatement();
      assertThat(statement).isNotNull();
      try {
        database.newVertex("Euk").set("k", "s1").save();
        holder.delete();
        commitFromAnotherThread(() -> {
          database.lookupByRID(holderRid, true).asVertex().modify().set("k", "moved").save();
          database.newVertex("Euk").set("k", "a").save();
        });
        assertThatThrownBy(() -> database.newVertex("Euk").set("k", "a").save()).isInstanceOf(ConcurrentModificationException.class);
        assertThat(tx.rollbackStatement(statement)).isTrue();
      } finally {
        tx.endStatement(statement);
      }

      assertThat(tx.isEarlyUniqueCheckArmed()).isTrue();
      assertThat(database.query("sql", "select from Euk where k = ?", "s1").hasNext()).isFalse();
      assertThat(database.query("sql", "select from Euk where k = ?", "before").hasNext()).isTrue();
      // the removal the statement queued went with it: the key is the other record's again, a duplicate and no conflict
      database.newVertex("Euk").set("k", "s1").save();
      assertThatThrownBy(() -> database.newVertex("Euk").set("k", "a").save()).isInstanceOf(DuplicatedKeyException.class);
    } finally {
      database.rollback();
    }
    assertThat(keysOf("Euk")).containsExactly("a", "moved");
  }

  private void commitFromAnotherThread(final Runnable work) throws InterruptedException {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread other = new Thread(() -> {
      try {
        database.transaction(work::run);
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    other.start();
    other.join();
    assertThat(failure.get()).isNull();
  }

  /** A scan, not the cached counter {@code countType} answers from. */
  private long countOf(final String typeName) {
    return database.query("sql", "select count(@rid) as c from " + typeName).next().<Long>getProperty("c");
  }

  private TransactionContext armedTransaction() {
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    tx.armEarlyUniqueCheck();
    return tx;
  }

  private MutableVertex holderOf(final String key) {
    return database.query("sql", "select from Euk where k = ?", key).next().getVertex().get().modify();
  }

  private List<String> keysOf(final String typeName) {
    final List<String> keys = new ArrayList<>();
    database.transaction(() -> database.iterateType(typeName, true).forEachRemaining(r -> {
      final String key = r.asVertex().getString("k");
      if (key != null)
        keys.add(key);
    }));
    Collections.sort(keys);
    return keys;
  }
}
