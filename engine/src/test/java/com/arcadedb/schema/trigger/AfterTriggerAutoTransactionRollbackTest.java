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
package com.arcadedb.schema.trigger;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16240: a write through the Java API in an auto-transaction is rolled back when an AFTER trigger fails.
 */
class AfterTriggerAutoTransactionRollbackTest extends TestHelper {
  @Test
  void createDocumentIsRolledBack() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    failingTrigger("CREATE", "Doc");
    database.setAutoTransaction(true);

    assertThatThrownBy(() -> database.newDocument("Doc").set("n", 1).save()).isInstanceOf(TriggerExecutionException.class);

    assertThat(database.countType("Doc", false)).isZero();
  }

  @Test
  void createVertexIsRolledBack() {
    database.command("sql", "CREATE VERTEX TYPE V");
    failingTrigger("CREATE", "V");
    database.setAutoTransaction(true);

    assertThatThrownBy(() -> database.newVertex("V").set("n", 1).save()).isInstanceOf(TriggerExecutionException.class);

    assertThat(database.countType("V", false)).isZero();
  }

  @Test
  void updateIsRolledBack() {
    final RID rid = createDocument();
    failingTrigger("UPDATE", "Doc");
    database.setAutoTransaction(true);

    final Document document = rid.asDocument();
    assertThatThrownBy(() -> document.modify().set("n", 2).save()).isInstanceOf(TriggerExecutionException.class);

    database.transaction(() -> assertThat(rid.asDocument(true).getInteger("n")).isEqualTo(1));
  }

  @Test
  void deleteIsRolledBack() {
    final RID rid = createDocument();
    failingTrigger("DELETE", "Doc");
    database.setAutoTransaction(true);

    final Document document = rid.asDocument();
    assertThatThrownBy(document::delete).isInstanceOf(TriggerExecutionException.class);

    assertThat(database.countType("Doc", false)).isEqualTo(1);
  }

  @Test
  void callerTransactionKeepsTheWrite() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    failingTrigger("CREATE", "Doc");
    database.setAutoTransaction(true);

    database.begin();
    assertThatThrownBy(() -> database.newDocument("Doc").set("n", 1).save()).isInstanceOf(TriggerExecutionException.class);
    assertThat(database.isTransactionActive()).isTrue();
    database.commit();

    assertThat(database.countType("Doc", false)).isEqualTo(1);
  }

  private RID createDocument() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Doc").set("n", 1).save().getIdentity());
    return rid[0];
  }

  private void failingTrigger(final String event, final String type) {
    database.command("sql",
        "CREATE TRIGGER t1 AFTER " + event + " ON TYPE " + type + " EXECUTE SQL 'INSERT INTO DoesNotExist SET a = 1'");
  }
}
