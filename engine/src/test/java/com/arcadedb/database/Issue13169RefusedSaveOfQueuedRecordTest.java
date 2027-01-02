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
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13169: a save refused on a record an earlier save of the transaction had queued leaves the refused value on the instance the
 * commit writes. A caller that handles the refusal and goes on must not store it. A property assigned before the refused save was already
 * validated again by the commit (#12612); a container changed in place, which assigns nothing, and a listener that throws were not.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13169RefusedSaveOfQueuedRecordTest extends TestHelper {
  private RID              rid;
  private RuntimeException listenerFailure;

  @BeforeEach
  void createData() {
    final DocumentType type = database.getSchema().createDocumentType("V");
    type.createProperty("w", Type.INTEGER).setMax("10");
    type.createProperty("l", Type.LIST).setMax("2");
    type.createProperty("m", Type.MAP).setMax("2");
    type.createProperty("tags", Type.LIST);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "V", "tags by item");

    database.transaction(() -> {
      rid = database.newDocument("V").set("w", 1).set("l", new ArrayList<>(List.of(1))).set("m", new HashMap<>(Map.of("a", 1)))
          .set("tags", new ArrayList<>(List.of("first"))).save().getIdentity();
      database.newDocument("V").set("w", 1).set("tags", new ArrayList<>(List.of("taken"))).save();
    });
  }

  @Test
  void aValueAssignedIsRefusedByTheCommit() {
    assertCommitRefusedAfterRefusedSave(d -> d.set("w", 100));
  }

  @Test
  void aListChangedInPlaceIsRefusedByTheCommit() {
    assertCommitRefusedAfterRefusedSave(d -> d.getList("l").addAll(List.of(2, 3, 4)));
  }

  @Test
  void aMapChangedInPlaceIsRefusedByTheCommit() {
    assertCommitRefusedAfterRefusedSave(d -> d.getMap("m").putAll(Map.of("b", 2, "c", 3)));
  }

  private void assertCommitRefusedAfterRefusedSave(final Consumer<MutableDocument> change) {
    database.begin();
    final MutableDocument d = queued();
    change.accept(d);
    assertThatThrownBy(d::save).isInstanceOf(ValidationException.class);

    assertThatThrownBy(database::commit).isInstanceOf(ValidationException.class);
    assertThat(database.isTransactionActive()).isFalse();
    assertStored(1, List.of(1));
  }

  /** The refusal of one row is not the end of the transaction: the caller puts the value right, with another save or without. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aListPutRightAfterTheRefusalIsCommitted(final boolean saveAgain) {
    database.begin();
    final MutableDocument d = queued();
    d.getList("l").addAll(List.of(2, 3));
    assertThatThrownBy(d::save).isInstanceOf(ValidationException.class);
    d.getList("l").remove(2);
    if (saveAgain)
      d.save();
    database.commit();

    assertStored(2, List.of(1, 2));
  }

  /** With no earlier save in the transaction the instance is not the one the commit writes. */
  @Test
  void aRecordTheTransactionHadNotQueuedLeavesNothing() {
    database.begin();
    final MutableDocument d = load();
    d.getList("l").addAll(List.of(2, 3));
    assertThatThrownBy(d::save).isInstanceOf(ValidationException.class);
    database.commit();

    assertStored(1, List.of(1));
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aListenerThatThrowsRefusesTheCommit(final boolean onTheType) {
    registerListener(onTheType);
    database.begin();
    final MutableDocument d = queued();
    listenerFailure = new IllegalStateException("refused by the listener");
    d.set("w", 7);
    assertThatThrownBy(d::save).isSameAs(listenerFailure);

    assertThatThrownBy(database::commit).isInstanceOf(TransactionException.class).hasMessageContaining("before-update listener failed")
        .hasMessageContaining("IllegalStateException");
    database.rollback();
    assertStored(1, List.of(1));
  }

  @Test
  void aListenerThatThrowsOnARecordNotQueuedLeavesTheTransactionUsable() {
    registerListener(true);
    database.begin();
    listenerFailure = new IllegalStateException("refused by the listener");
    final MutableDocument d = load();
    d.set("w", 7);
    assertThatThrownBy(d::save).isSameAs(listenerFailure);
    database.newDocument("V").set("w", 5).save();
    database.commit();

    assertStored(1, List.of(1));
    assertThat(database.countType("V", false)).isEqualTo(3);
  }

  /** A statement is taken back to its savepoint instead: the earlier update stands and is committed. */
  @Test
  void aStatementTheListenerFailsIsTakenBack() {
    registerListener(true);
    database.begin();
    queued();
    listenerFailure = new IllegalStateException("refused by the listener");
    assertThatThrownBy(() -> database.command("sql", "UPDATE V SET w = 7 WHERE w = 2").close()).hasStackTraceContaining(
        "refused by the listener");
    listenerFailure = null;
    database.commit();

    assertStored(2, List.of(1));
  }

  /** A statement that goes on after the refusal, handled by a function it calls, is not taken back: the commit is refused. */
  @Test
  void aListenerFailureHandledInsideAStatementRefusesTheCommit() {
    registerListener(true);
    database.begin();
    final MutableDocument d = queued();
    listenerFailure = new IllegalStateException("refused by the listener");
    runInsideAStatement(() -> {
      d.set("w", 7);
      assertThatThrownBy(d::save).isSameAs(listenerFailure);
    });

    assertThatThrownBy(database::commit).isInstanceOf(TransactionException.class).hasMessageContaining("cannot be committed");
    database.rollback();
    assertStored(1, List.of(1));
  }

  @Test
  void aConstraintRefusalHandledInsideAStatementRefusesTheCommit() {
    database.begin();
    final MutableDocument d = queued();
    runInsideAStatement(() -> {
      d.getList("l").addAll(List.of(2, 3));
      assertThatThrownBy(d::save).isInstanceOf(ValidationException.class);
    });

    assertThatThrownBy(database::commit).isInstanceOf(ValidationException.class);
    assertStored(1, List.of(1));
  }

  @Test
  void anIndexRefusalHandledInsideAStatementRefusesTheCommit() {
    database.begin();
    database.newDocument("V").set("w", 1).set("tags", new ArrayList<>(List.of("new"))).save();
    final MutableDocument d = queued();
    runInsideAStatement(() -> {
      d.getList("tags").add("new");
      assertThatThrownBy(d::save).isInstanceOf(DuplicatedKeyException.class);
    });

    assertThatThrownBy(database::commit).isInstanceOf(DuplicatedKeyException.class);
    assertStored(1, List.of(1));
  }

  private void registerListener(final boolean onTheType) {
    final BeforeRecordUpdateListener listener = record -> {
      if (listenerFailure != null)
        throw listenerFailure;
      return true;
    };
    (onTheType ? database.getSchema().getType("V").getEvents() : database.getEvents()).registerListener(listener);
  }

  private MutableDocument load() {
    return database.lookupByRID(rid, true).asDocument().modify();
  }

  /** The record as an accepted save of the running transaction queued it. */
  private MutableDocument queued() {
    return load().set("w", 2).save();
  }

  private void assertStored(final int w, final List<Integer> l) {
    database.transaction(() -> {
      final Document stored = database.lookupByRID(rid, true).asDocument();
      assertThat(stored.getInteger("w")).isEqualTo(w);
      assertThat(stored.<Integer>getList("l")).isEqualTo(l);
      assertThat(stored.<String, Integer>getMap("m")).isEqualTo(Map.of("a", 1));
      assertThat(stored.<String>getList("tags")).containsExactly("first");
    });
  }

  private void runInsideAStatement(final Runnable body) {
    final SQLFunctionRunBody function = new SQLFunctionRunBody(body);
    ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory().register(function);
    try {
      database.command("sql", "INSERT INTO V SET w = runBody13169()").close();
    } finally {
      ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory().unregister(function.getName());
    }
    assertThat(function.ran).isTrue();
  }

  private static final class SQLFunctionRunBody extends SQLFunctionAbstract {
    private final Runnable body;
    private       boolean  ran;

    private SQLFunctionRunBody(final Runnable body) {
      super("runBody13169");
      this.body = body;
    }

    @Override
    public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
        final CommandContext context) {
      if (!ran) {
        ran = true;
        body.run();
      }
      return 3;
    }

    @Override
    public String getSyntax() {
      return "runBody13169()";
    }

    @Override
    public Object getResult() {
      return null;
    }
  }
}
