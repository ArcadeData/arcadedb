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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Direct tests for the record of what a statement created that {@code READONLY} writes are asked about (issue #14551): which records
 * it remembers, what it answers for a record it does not know, the status a label write carries over to a replacement, and the scope
 * it opens for a record it does.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CreatedReadonlyRecordsTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE PROPERTY V.r STRING (READONLY)");
    database.command("sql", "CREATE VERTEX TYPE Sub EXTENDS V");
    database.command("sql", "CREATE VERTEX TYPE Plain");
    database.command("sql", "CREATE EDGE TYPE E");
    database.command("sql", "CREATE PROPERTY E.r STRING (READONLY)");
    database.command("sql", "CREATE EDGE TYPE PlainEdge");
  }

  @Test
  void onlyARecordOfATypeWithAReadonlyPropertyIsRemembered() {
    database.transaction(() -> {
      final CreatedReadonlyRecords records = new CreatedReadonlyRecords();
      final MutableVertex withReadonly = database.newVertex("V").save();
      final MutableVertex inherited = database.newVertex("Sub").save();
      final MutableVertex plain = database.newVertex("Plain").save();
      final MutableEdge edge = withReadonly.newEdge("E", plain);
      final MutableEdge plainEdge = plain.newEdge("PlainEdge", withReadonly);

      // The types alternate: the answer for the type asked last must not stand for the next one
      records.register(withReadonly);
      records.register(plain);
      records.register(inherited);
      records.register(plainEdge);
      records.register(edge);

      assertThat(records.contains(withReadonly.getIdentity())).isTrue();
      assertThat(records.contains(inherited.getIdentity())).isTrue();
      assertThat(records.contains(edge.getIdentity())).isTrue();
      assertThat(records.contains(plain.getIdentity())).isFalse();
      assertThat(records.contains(plainEdge.getIdentity())).isFalse();
    });
  }

  @Test
  void aRecordTheStatementDidNotCreateIsNotCreated() {
    database.transaction(() -> {
      final CreatedReadonlyRecords records = new CreatedReadonlyRecords();
      final MutableVertex created = database.newVertex("V").save();
      final MutableVertex other = database.newVertex("V").save();
      records.register(created);

      assertThat(records.contains(created.getIdentity())).isTrue();
      assertThat(records.contains(other.getIdentity())).isFalse();
      assertThat(records.contains(null)).isFalse();
      assertThat(records.completing(other)).isNull();
    });
  }

  @Test
  void nothingIsRememberedForARecordWithoutAnIdentityOrAnAddress() {
    database.transaction(() -> {
      final CreatedReadonlyRecords records = new CreatedReadonlyRecords();
      final MutableVertex notSaved = database.newVertex("V");
      final MutableVertex saved = database.newVertex("V").save();
      records.register(notSaved);

      // A RID that names no record (a lightweight edge: negative position) never matches a created one, whatever its bucket
      final RID noRecord = new LightEdgeRID(database, saved.getIdentity().getBucketId(), saved.getIdentity(), saved.getIdentity());
      records.register(saved);

      assertThat(records.contains(notSaved.getIdentity())).isFalse();
      assertThat(records.contains(noRecord)).isFalse();
      assertThat(records.contains(saved.getIdentity())).isTrue();
    });
  }

  @Test
  void aReplacementOfARecordTheStatementCreatedIsStillCreated() {
    database.transaction(() -> {
      final CreatedReadonlyRecords records = new CreatedReadonlyRecords();
      final MutableVertex created = database.newVertex("V").save();
      final MutableVertex replacement = database.newVertex("Sub").save();
      final MutableVertex unrelated = database.newVertex("V").save();
      final MutableVertex unrelatedReplacement = database.newVertex("Sub").save();
      records.register(created);

      records.moved(created.getIdentity(), replacement);
      records.moved(unrelated.getIdentity(), unrelatedReplacement);

      assertThat(records.contains(replacement.getIdentity())).isTrue();
      assertThat(records.contains(unrelatedReplacement.getIdentity())).isFalse();
    });
  }

  @Test
  void theScopeOfACreatedRecordAllowsItsReadonlyValueAndNothingElse() {
    final CreatedReadonlyRecords[] holder = new CreatedReadonlyRecords[1];
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      holder[0] = new CreatedReadonlyRecords();
      final MutableVertex created = database.newVertex("V").save();
      final MutableVertex other = database.newVertex("V").save();
      holder[0].register(created);
      rids[0] = created.getIdentity();
      rids[1] = other.getIdentity();
    });

    database.transaction(() -> {
      final MutableVertex created = database.lookupByRID(rids[0], true).asVertex().modify();
      try (final DocumentValidator.ReadonlyDeferral scope = holder[0].completing(created)) {
        assertThat(scope).isNotNull();
        created.set("r", "x").save();
      }
      assertThat(database.lookupByRID(rids[0], true).asVertex().<String>get("r")).isEqualTo("x");

      // A record the statement did not create is refused, with the same instance asked in the same transaction
      final MutableVertex other = database.lookupByRID(rids[1], true).asVertex().modify();
      other.set("r", "y");
      assertThat(holder[0].completing(other)).isNull();
      final Throwable thrown = catchThrowable(other::save);
      assertThat(thrown).isInstanceOf(ValidationException.class);
      assertThat(thrown.getMessage()).contains("immutable");
    });
  }

  @Test
  void theStatementsInstanceIsTheOneItsContextAndTheContextsOfItsSubqueriesAnswer() {
    final BasicCommandContext statement = new BasicCommandContext();
    final BasicCommandContext body = new BasicCommandContext();
    assertThat(CreatedReadonlyRecords.existing(statement)).isNull();
    assertThat(CreatedReadonlyRecords.existing(null)).isNull();

    final CreatedReadonlyRecords records = CreatedReadonlyRecords.of(statement);
    assertThat(CreatedReadonlyRecords.of(statement)).isSameAs(records);
    assertThat(CreatedReadonlyRecords.existing(statement)).isSameAs(records);

    CreatedReadonlyRecords.inherit(body, statement);
    assertThat(CreatedReadonlyRecords.of(body)).isSameAs(records);
    CreatedReadonlyRecords.inherit(body, null);
    CreatedReadonlyRecords.inherit(null, statement);
    assertThat(CreatedReadonlyRecords.of(null)).isNotSameAs(records);
  }
}
