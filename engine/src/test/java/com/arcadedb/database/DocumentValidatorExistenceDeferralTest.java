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
import com.arcadedb.database.DocumentValidator.ExistenceDeferral;
import com.arcadedb.exception.ValidationException;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14509: {@link DocumentValidator#deferExistenceChecks} lets a write store a record before it satisfies the existence
 * constraints of its type, and {@link DocumentValidator#requireExistenceConstraints} asks them back. The scope is for one record on the
 * thread that opened it, and for nothing else.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class DocumentValidatorExistenceDeferralTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE Holder");
    database.command("sql", "CREATE PROPERTY Holder.must STRING (mandatory true)");
    database.command("sql", "CREATE PROPERTY Holder.nn STRING (notnull true)");
  }

  @Test
  void withoutAScopeTheRecordIsRefused() {
    assertThatThrownBy(() -> database.transaction(() -> database.newDocument("Holder").set("nn", "n").save()))
        .isInstanceOf(ValidationException.class).hasMessageContaining("Holder.must");
  }

  @Test
  void theRecordOfTheScopeIsStoredWithoutTheProperty() {
    database.transaction(() -> {
      final MutableDocument doc = database.newDocument("Holder").set("nn", "n");
      try (final ExistenceDeferral ignored = DocumentValidator.deferExistenceChecks(doc)) {
        doc.save();
      }
      assertThat(doc.getIdentity()).isNotNull();
      // the write that completes it
      doc.set("must", "m").save();
    });
    assertThat(database.countType("Holder", false)).isEqualTo(1L);
  }

  /** The scope is for the instance, and for the record once it has an identity: the same record loaded again is covered too. */
  @Test
  void anotherInstanceOfTheSameRecordIsCoveredOnceItHasAnIdentity() {
    database.transaction(() -> {
      final MutableDocument doc = database.newDocument("Holder").set("nn", "n");
      try (final ExistenceDeferral ignored = DocumentValidator.deferExistenceChecks(doc)) {
        doc.save();
        final MutableDocument again = doc.getIdentity().asDocument(true).modify();
        again.set("nn", "n2").save();
      }
      doc.set("must", "m").save();
    });
    assertThat(database.countType("Holder", false)).isEqualTo(1L);
  }

  @Test
  void anotherRecordWrittenInTheScopeIsStillRefused() {
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument doc = database.newDocument("Holder").set("nn", "n");
      try (final ExistenceDeferral ignored = DocumentValidator.deferExistenceChecks(doc)) {
        database.newDocument("Holder").set("nn", "n").save();
      }
    })).isInstanceOf(ValidationException.class).hasMessageContaining("Holder.must");
    assertThat(database.countType("Holder", false)).isZero();
  }

  /** Only the existence constraints are suspended: a NOTNULL property that holds a null is not one that is missing. */
  @Test
  void theConstraintsOnTheValuesAreStillChecked() {
    database.command("sql", "CREATE PROPERTY Holder.shortText STRING (max 2)");

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument doc = database.newDocument("Holder").set("nn", "n").set("shortText", "too long");
      try (final ExistenceDeferral ignored = DocumentValidator.deferExistenceChecks(doc)) {
        doc.save();
      }
    })).isInstanceOf(ValidationException.class).hasMessageContaining("shortText");
  }

  @Test
  void theCheckIsBackWhenTheScopeEnds() {
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument doc = database.newDocument("Holder").set("nn", "n");
      try (final ExistenceDeferral ignored = DocumentValidator.deferExistenceChecks(doc)) {
        doc.save();
      }
      doc.set("nn", "n2").save();
    })).isInstanceOf(ValidationException.class).hasMessageContaining("Holder.must");
  }

  @Test
  void scopesNestAndEachEndsOnce() {
    database.transaction(() -> {
      final MutableDocument outer = database.newDocument("Holder").set("nn", "n");
      final MutableDocument inner = database.newDocument("Holder").set("nn", "n");
      final ExistenceDeferral outerScope = DocumentValidator.deferExistenceChecks(outer);
      final ExistenceDeferral innerScope = DocumentValidator.deferExistenceChecks(inner);
      innerScope.close();
      innerScope.close();
      outer.save();
      outerScope.close();

      assertThatThrownBy(inner::save).isInstanceOf(ValidationException.class);
      outer.set("must", "m").save();
    });
  }

  /** An outer scope closed before the one inside it leaves the inner one open, and the inner one's end leaves nothing behind. */
  @Test
  void aScopeClosedOutOfOrderLeavesNothingOpenWhenTheLastEnds() {
    database.transaction(() -> {
      final MutableDocument first = database.newDocument("Holder").set("nn", "n");
      final MutableDocument second = database.newDocument("Holder").set("nn", "n");
      final ExistenceDeferral firstScope = DocumentValidator.deferExistenceChecks(first);
      final ExistenceDeferral secondScope = DocumentValidator.deferExistenceChecks(second);
      firstScope.close();
      second.save();
      secondScope.close();

      final MutableDocument third = database.newDocument("Holder").set("nn", "n");
      assertThatThrownBy(third::save).isInstanceOf(ValidationException.class);
      assertThatThrownBy(first::save).isInstanceOf(ValidationException.class);
      second.set("must", "m").save();
    });
  }

  @Test
  void aScopeHasToBeClosedOnTheThreadThatOpenedIt() throws InterruptedException {
    final MutableDocument doc = database.newDocument("Holder");
    final ExistenceDeferral scope = DocumentValidator.deferExistenceChecks(doc);
    try {
      final AtomicReference<Throwable> thrown = new AtomicReference<>();
      final Thread other = new Thread(() -> {
        try {
          scope.close();
        } catch (final Throwable e) {
          thrown.set(e);
        }
      });
      other.start();
      other.join();

      assertThat(thrown.get()).isInstanceOf(IllegalStateException.class);
    } finally {
      scope.close();
    }
  }

  @Test
  void requireExistenceConstraintsRefusesTheRecordThatStillLacksThem() {
    database.transaction(() -> {
      final MutableDocument incomplete = database.newDocument("Holder").set("nn", "n");
      assertThatThrownBy(() -> DocumentValidator.requireExistenceConstraints(incomplete)).isInstanceOf(ValidationException.class)
          .hasMessageContaining("Holder.must").hasMessageContaining("mandatory");

      final MutableDocument noNull = database.newDocument("Holder").set("must", "m").set("nn", null);
      assertThatThrownBy(() -> DocumentValidator.requireExistenceConstraints(noNull)).isInstanceOf(ValidationException.class)
          .hasMessageContaining("Holder.nn");

      final MutableDocument complete = database.newDocument("Holder").set("must", "m").set("nn", "n");
      DocumentValidator.requireExistenceConstraints(complete);
    });
  }
}
