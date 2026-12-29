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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Record;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.ObjectInUseException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.AlterPropertyStatement;
import com.arcadedb.query.sql.parser.DropPropertyStatement;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for eager schema DDL variants (issue #7648):
 * <ul>
 *   <li>{@code ALTER PROPERTY <type>.<old> RENAME <new>} rewrites existing records (and inheriting subtypes)</li>
 *   <li>{@code DROP PROPERTY <type>.<prop> SYNC [FORCE]} removes the field from existing records (and inheriting subtypes)</li>
 * </ul>
 */
class EagerPropertyDdlTest extends TestHelper {

  @Test
  void alterPropertyRenameRewritesExistingRecordsAndPreservesLazyNameSemantics() {
    database.command("sql", "CREATE DOCUMENT TYPE Account");
    database.command("sql", "CREATE PROPERTY Account.id STRING (MANDATORY true, NOTNULL true)");
    database.command("sql", "CREATE PROPERTY Account.label STRING");

    database.transaction(() -> {
      database.newDocument("Account").set("id", "acc-1").set("label", "first").save();
      database.newDocument("Account").set("id", "acc-2").set("label", "second").save();
    });

    // Metadata-only NAME still refuses on MANDATORY when values live under old name.
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY Account.id NAME uuid"))
        .isInstanceOf(ValidationException.class);

    // Eager RENAME succeeds on MANDATORY+NOTNULL and rewrites every stored record.
    final ResultSet rs = database.command("sql", "ALTER PROPERTY Account.id RENAME uuid");
    assertThat(rs.hasNext()).isTrue();
    final Result row = rs.next();
    assertThat(row.<String>getProperty("attribute")).isEqualTo("rename");
    assertThat(row.<String>getProperty("oldValue")).isEqualTo("id");
    assertThat(row.<String>getProperty("newValue")).isEqualTo("uuid");
    assertThat(row.<Long>getProperty("recordsUpdated")).isEqualTo(2L);

    final DocumentType account = database.getSchema().getType("Account");
    assertThat(account.existsProperty("id")).isFalse();
    assertThat(account.existsProperty("uuid")).isTrue();
    assertThat(account.getProperty("uuid").isMandatory()).isTrue();
    assertThat(account.getProperty("uuid").isNotNull()).isTrue();

    final List<String> uuids = new ArrayList<>();
    database.iterateType("Account", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.has("id")).isFalse();
      assertThat(doc.has("uuid")).isTrue();
      uuids.add(doc.getString("uuid"));
    });
    assertThat(uuids).containsExactlyInAnyOrder("acc-1", "acc-2");
  }

  @Test
  void alterPropertyRenameHandlesReadonlyPropertyAndPolymorphicSubtypes() {
    database.command("sql", "CREATE VERTEX TYPE BaseNode");
    database.command("sql", "CREATE PROPERTY BaseNode.code STRING (READONLY true)");
    database.command("sql", "CREATE VERTEX TYPE ChildNode EXTENDS BaseNode");
    // A subtype can shadow a supertype property when its own declaration predates linking the supertype.
    database.command("sql", "CREATE VERTEX TYPE OverrideNode");
    database.command("sql", "CREATE PROPERTY OverrideNode.code STRING");
    database.command("sql", "ALTER TYPE OverrideNode SUPERTYPE +BaseNode");

    database.transaction(() -> {
      database.newVertex("BaseNode").set("code", "B1").save();
      database.newVertex("ChildNode").set("code", "C1").save();
      database.newVertex("OverrideNode").set("code", "O1").save();
    });

    final ResultSet rs = database.command("sql", "ALTER PROPERTY BaseNode.code RENAME serial");
    assertThat(rs.next().<Long>getProperty("recordsUpdated")).isEqualTo(2L);

    // BaseNode and inheriting ChildNode are rewritten; OverrideNode keeps its own independent `code` property.
    database.iterateType("BaseNode", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.has("code")).isFalse();
      assertThat(doc.getString("serial")).isEqualTo("B1");
    });
    database.iterateType("ChildNode", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.has("code")).isFalse();
      assertThat(doc.getString("serial")).isEqualTo("C1");
    });
    database.iterateType("OverrideNode", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.getString("code")).isEqualTo("O1");
      assertThat(doc.has("serial")).isFalse();
    });
  }

  @Test
  void alterPropertyRenameRefusesBeforeMutationWhenIndexedOrNonConformingTargetExists() {
    database.command("sql", "CREATE DOCUMENT TYPE Item");
    database.command("sql", "CREATE PROPERTY Item.code STRING");
    database.command("sql", "CREATE INDEX ON Item (code) UNIQUE");
    database.transaction(() -> database.newDocument("Item").set("code", "X").save());

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY Item.code RENAME sku"))
        .isInstanceOf(SchemaException.class)
        .hasMessageContaining("index");
    assertThat(database.getSchema().getType("Item").existsProperty("code")).isTrue();

    // Drop the index and plant a record without `code` whose schemaless `sku` violates STRING type.
    database.command("sql", "DROP INDEX `Item[code]`");
    database.transaction(() -> database.newDocument("Item").set("sku", 42).save());

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY Item.code RENAME sku"))
        .isInstanceOf(ValidationException.class);
    // Schema and existing records remain completely untouched on refusal.
    assertThat(database.getSchema().getType("Item").existsProperty("code")).isTrue();
    assertThat(database.getSchema().getType("Item").existsProperty("sku")).isFalse();
  }

  @Test
  void alterPropertyRenameRefusesWhenSubtypeHasIndexOnInheritedProperty() {
    database.command("sql", "CREATE DOCUMENT TYPE ParentIndexed");
    database.command("sql", "CREATE PROPERTY ParentIndexed.code STRING");
    database.command("sql", "CREATE DOCUMENT TYPE ChildIndexed EXTENDS ParentIndexed");
    database.command("sql", "CREATE INDEX ON ChildIndexed (code) NOTUNIQUE");

    database.transaction(() -> database.newDocument("ChildIndexed").set("code", "C1").save());

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY ParentIndexed.code RENAME serial"))
        .isInstanceOf(SchemaException.class)
        .hasMessageContaining("ChildIndexed[code]");
    assertThat(database.getSchema().getType("ParentIndexed").existsProperty("code")).isTrue();
    database.iterateType("ChildIndexed", false).forEachRemaining(r ->
        assertThat(((Document) r).getString("code")).isEqualTo("C1"));
  }

  @Test
  void alterPropertyRenameValidatesSubtypeDestinationConstraintsAndExcludedSubtypes() {
    // 1) Subtype already declares the destination property name with stricter MIN constraint.
    database.command("sql", "CREATE DOCUMENT TYPE ParentDest");
    database.command("sql", "CREATE PROPERTY ParentDest.code STRING");
    database.command("sql", "CREATE DOCUMENT TYPE ChildDest EXTENDS ParentDest");
    database.command("sql", "CREATE PROPERTY ChildDest.sku STRING (MIN 5)");

    database.transaction(() -> database.newDocument("ChildDest").set("code", "ab").save());

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY ParentDest.code RENAME sku"))
        .isInstanceOf(ValidationException.class);
    assertThat(database.getSchema().getType("ParentDest").existsProperty("code")).isTrue();
    database.iterateType("ChildDest", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.getString("code")).isEqualTo("ab");
      assertThat(doc.has("sku")).isFalse();
    });

    // 2) Excluded subtype shadows `oldName` so its records are not rewritten, yet it would inherit `Parent.newName` (MANDATORY).
    database.command("sql", "CREATE DOCUMENT TYPE ParentMand");
    database.command("sql", "CREATE PROPERTY ParentMand.code STRING (MANDATORY true)");
    database.command("sql", "CREATE DOCUMENT TYPE OverrideMand");
    database.command("sql", "CREATE PROPERTY OverrideMand.code STRING");
    database.command("sql", "ALTER TYPE OverrideMand SUPERTYPE +ParentMand");

    database.transaction(() -> {
      database.newDocument("ParentMand").set("code", "P1").save();
      database.newDocument("OverrideMand").set("code", "O1").save();
    });

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY ParentMand.code RENAME serial"))
        .isInstanceOf(ValidationException.class);
    assertThat(database.getSchema().getType("ParentMand").existsProperty("code")).isTrue();
    assertThat(database.getSchema().getType("ParentMand").existsProperty("serial")).isFalse();
  }

  @Test
  void dropPropertySyncRemovesStoredValuesAndCombinesWithForce() {
    database.command("sql", "CREATE DOCUMENT TYPE ParentDoc");
    database.command("sql", "CREATE PROPERTY ParentDoc.legacy STRING");
    database.command("sql", "CREATE PROPERTY ParentDoc.keep STRING");
    database.command("sql", "CREATE INDEX ON ParentDoc (legacy) NOTUNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE ChildDoc EXTENDS ParentDoc");
    database.command("sql", "CREATE DOCUMENT TYPE ShadowDoc");
    database.command("sql", "CREATE PROPERTY ShadowDoc.legacy STRING");
    database.command("sql", "ALTER TYPE ShadowDoc SUPERTYPE +ParentDoc");

    database.transaction(() -> {
      database.newDocument("ParentDoc").set("legacy", "p-old").set("keep", "p-ok").save();
      database.newDocument("ChildDoc").set("legacy", "c-old").set("keep", "c-ok").save();
      database.newDocument("ShadowDoc").set("legacy", "s-own").set("keep", "s-ok").save();
    });

    // Without FORCE, SYNC still refuses when an index exists on the property and leaves records intact.
    assertThatThrownBy(() -> database.command("sql", "DROP PROPERTY ParentDoc.legacy SYNC"))
        .isInstanceOf(ObjectInUseException.class);
    database.iterateType("ParentDoc", false).forEachRemaining(r ->
        assertThat(((Document) r).getString("legacy")).isEqualTo("p-old"));

    // SYNC FORCE drops the index, drops the schema property, and strips stored values from ParentDoc + ChildDoc.
    final ResultSet rs = database.command("sql", "DROP PROPERTY ParentDoc.legacy SYNC FORCE");
    Result dropRow = null;
    while (rs.hasNext()) {
      final Result next = rs.next();
      if ("drop property".equals(next.getProperty("operation")))
        dropRow = next;
    }
    assertThat(dropRow).isNotNull();
    assertThat(dropRow.<Boolean>getProperty("dropped")).isTrue();
    assertThat(dropRow.<Long>getProperty("recordsUpdated")).isEqualTo(2L);

    assertThat(database.getSchema().getType("ParentDoc").existsProperty("legacy")).isFalse();
    database.iterateType("ParentDoc", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.has("legacy")).isFalse();
      assertThat(doc.getString("keep")).isEqualTo("p-ok");
    });
    database.iterateType("ChildDoc", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.has("legacy")).isFalse();
      assertThat(doc.getString("keep")).isEqualTo("c-ok");
    });
    // ShadowDoc declared its own `legacy` property, so its records are preserved.
    database.iterateType("ShadowDoc", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.getString("legacy")).isEqualTo("s-own");
    });
  }

  @Test
  void dropPropertySyncSucceedsOnMandatoryAndReadonlyOwnProperty() {
    database.command("sql", "CREATE DOCUMENT TYPE StrictDoc");
    database.command("sql", "CREATE PROPERTY StrictDoc.secret STRING (MANDATORY true, NOTNULL true, READONLY true)");
    database.command("sql", "CREATE PROPERTY StrictDoc.title STRING (MANDATORY true)");

    database.transaction(() -> {
      database.newDocument("StrictDoc").set("secret", "s1").set("title", "t1").save();
      database.newDocument("StrictDoc").set("secret", "s2").set("title", "t2").save();
    });

    final ResultSet rs = database.command("sql", "DROP PROPERTY StrictDoc.secret SYNC");
    assertThat(rs.next().<Long>getProperty("recordsUpdated")).isEqualTo(2L);
    assertThat(database.getSchema().getType("StrictDoc").existsProperty("secret")).isFalse();

    database.iterateType("StrictDoc", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.has("secret")).isFalse();
      assertThat(doc.has("title")).isTrue();
    });
  }

  @Test
  void metadataOnlyDropPropertyLeavesStoredValuesIntactWhileSyncAndRenameIdentifiersRemainUsable() {
    // Non-reserved keywords: `rename` and `sync` still work as ordinary property names in SQL.
    database.command("sql", "CREATE DOCUMENT TYPE Job");
    database.command("sql", "CREATE PROPERTY Job.sync BOOLEAN");
    database.command("sql", "CREATE PROPERTY Job.rename STRING");

    database.transaction(() -> database.newDocument("Job").set("sync", true).set("rename", "v1").save());

    // Plain DROP PROPERTY (no SYNC) remains metadata-only.
    database.command("sql", "DROP PROPERTY Job.rename");
    database.iterateType("Job", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.getString("rename")).isEqualTo("v1");
      assertThat(doc.getBoolean("sync")).isTrue();
    });

    // DROP PROPERTY IF EXISTS SYNC on an already-dropped property is a clean no-op.
    final ResultSet noop = database.command("sql", "DROP PROPERTY Job.rename IF EXISTS SYNC");
    assertThat(noop.next().<Boolean>getProperty("dropped")).isFalse();
  }

  @Test
  void eagerDropAndRenameRefuseWhenSupertypeOrDiamondMandatoryConstraintWouldBeViolated() {
    database.command("sql", "CREATE DOCUMENT TYPE SuperReq");
    database.command("sql", "CREATE PROPERTY SuperReq.tag STRING (MANDATORY true)");
    database.command("sql", "CREATE DOCUMENT TYPE SubReq");
    database.command("sql", "CREATE PROPERTY SubReq.tag STRING");
    database.command("sql", "ALTER TYPE SubReq SUPERTYPE +SuperReq");

    database.transaction(() -> database.newDocument("SubReq").set("tag", "required").save());

    assertThatThrownBy(() -> database.command("sql", "DROP PROPERTY SubReq.tag SYNC"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("mandatory");
    assertThat(database.getSchema().getType("SubReq").existsProperty("tag")).isTrue();

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY SubReq.tag RENAME tag2"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("mandatory");
    assertThat(database.getSchema().getType("SubReq").existsProperty("tag")).isTrue();

    // Diamond inheritance: DiamondSub inherits optional `code` from BranchA and MANDATORY `code` from BranchB.
    database.command("sql", "CREATE DOCUMENT TYPE BranchA");
    database.command("sql", "CREATE PROPERTY BranchA.code STRING");
    database.command("sql", "CREATE DOCUMENT TYPE BranchB");
    database.command("sql", "CREATE PROPERTY BranchB.code STRING (MANDATORY true)");
    database.command("sql", "CREATE DOCUMENT TYPE DiamondSub EXTENDS BranchA, BranchB");

    database.transaction(() -> database.newDocument("DiamondSub").set("code", "D1").save());

    assertThatThrownBy(() -> database.command("sql", "DROP PROPERTY BranchA.code SYNC"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("BranchB.code");
    assertThat(database.getSchema().getType("BranchA").existsProperty("code")).isTrue();

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY BranchA.code RENAME code2"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("BranchB.code");
    assertThat(database.getSchema().getType("BranchA").existsProperty("code")).isTrue();
  }

  @Test
  void eagerDdlRefusesActiveCallerTransactionWithoutMutatingSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE TxDoc");
    database.command("sql", "CREATE PROPERTY TxDoc.oldName STRING");
    database.transaction(() -> database.newDocument("TxDoc").set("oldName", "v1").save());

    database.begin();
    try {
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY TxDoc.oldName RENAME newName"))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("active transaction");
      assertThatThrownBy(() -> database.command("sql", "DROP PROPERTY TxDoc.oldName SYNC"))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("active transaction");
    } finally {
      database.rollback();
    }

    assertThat(database.getSchema().getType("TxDoc").existsProperty("oldName")).isTrue();
    assertThat(database.getSchema().getType("TxDoc").existsProperty("newName")).isFalse();
    database.iterateType("TxDoc", false).forEachRemaining(r ->
        assertThat(((Document) r).getString("oldName")).isEqualTo("v1"));
  }

  @Test
  void eagerDdlMidRewriteFailureLeavesSchemaIntactAndRerunnable() {
    database.command("sql", "CREATE DOCUMENT TYPE FailDoc");
    database.command("sql", "CREATE PROPERTY FailDoc.oldKey STRING (MANDATORY true)");
    database.transaction(() -> {
      for (int i = 0; i < 6; i++)
        database.newDocument("FailDoc").set("oldKey", "val-" + i).save();
    });

    final LocalDocumentType failDoc = database.getSchema().getEmbedded().getType("FailDoc");

    // 1) Inject failure mid-copy during RENAME (after batch 1 of size 2 commits, fail on 3rd record).
    final AtomicInteger renameCalls = new AtomicInteger();
    final BeforeRecordUpdateListener failOnThird = (final Record record) -> {
      if (renameCalls.incrementAndGet() == 3)
        throw new IllegalStateException("Simulated crash on 3rd record");
      return true;
    };
    database.getEvents().registerListener(failOnThird);
    try {
      assertThatThrownBy(() -> failDoc.renamePropertyEager(database, "oldKey", "newKey", 2))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Simulated crash");
    } finally {
      database.getEvents().unregisterListener(failOnThird);
    }

    // Schema must STILL hold `oldKey` (not `newKey`), and every record must STILL carry `oldKey`.
    assertThat(failDoc.existsProperty("oldKey")).isTrue();
    assertThat(failDoc.existsProperty("newKey")).isFalse();
    database.iterateType("FailDoc", false).forEachRemaining(r ->
        assertThat(((Document) r).has("oldKey")).isTrue());

    // Re-running the exact same SQL statement recovers cleanly and finishes the rename.
    final ResultSet retryRename = database.command("sql", "ALTER PROPERTY FailDoc.oldKey RENAME newKey");
    assertThat(retryRename.next().<Long>getProperty("recordsUpdated")).isEqualTo(6L);
    assertThat(failDoc.existsProperty("oldKey")).isFalse();
    assertThat(failDoc.existsProperty("newKey")).isTrue();
    database.iterateType("FailDoc", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.has("oldKey")).isFalse();
      assertThat(doc.getString("newKey")).startsWith("val-");
    });

    // 2) Inject failure mid-strip during DROP ... SYNC FORCE (after batch 1 of size 2 commits, fail on 3rd record).
    database.command("sql", "CREATE INDEX ON FailDoc (newKey) NOTUNIQUE");
    final AtomicInteger dropCalls = new AtomicInteger();
    final BeforeRecordUpdateListener failDropOnThird = (final Record record) -> {
      if (dropCalls.incrementAndGet() == 3)
        throw new IllegalStateException("Simulated drop crash on 3rd record");
      return true;
    };
    database.getEvents().registerListener(failDropOnThird);
    try {
      assertThatThrownBy(() -> failDoc.dropPropertyEager(database, "newKey", true, 2))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Simulated drop crash");
    } finally {
      database.getEvents().unregisterListener(failDropOnThird);
    }

    // Schema property AND its index must STILL exist after mid-rewrite failure.
    assertThat(failDoc.existsProperty("newKey")).isTrue();
    assertThat(database.getSchema().existsIndex("FailDoc[newKey]")).isTrue();

    // Re-running the exact same SQL statement finishes stripping the remaining 4 records and drops schema + index.
    final ResultSet retryDrop = database.command("sql", "DROP PROPERTY FailDoc.newKey SYNC FORCE");
    Result dropRow = null;
    while (retryDrop.hasNext()) {
      final Result next = retryDrop.next();
      if ("drop property".equals(next.getProperty("operation")))
        dropRow = next;
    }
    assertThat(dropRow).isNotNull();
    assertThat(dropRow.<Long>getProperty("recordsUpdated")).isEqualTo(4L);
    assertThat(failDoc.existsProperty("newKey")).isFalse();
    assertThat(database.getSchema().existsIndex("FailDoc[newKey]")).isFalse();
    database.iterateType("FailDoc", false).forEachRemaining(r ->
        assertThat(((Document) r).has("newKey")).isFalse());
  }

  @Test
  void eagerDdlAbortsWhenBeforeUpdateListenerVetoesWrite() {
    database.command("sql", "CREATE DOCUMENT TYPE VetoDoc");
    database.command("sql", "CREATE PROPERTY VetoDoc.prop STRING");
    database.transaction(() -> database.newDocument("VetoDoc").set("prop", "v1").save());

    final BeforeRecordUpdateListener vetoAll = (final Record record) -> false;
    database.getEvents().registerListener(vetoAll);
    try {
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY VetoDoc.prop RENAME prop2"))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("vetoed");
      assertThat(database.getSchema().getType("VetoDoc").existsProperty("prop")).isTrue();
      assertThat(database.getSchema().getType("VetoDoc").existsProperty("prop2")).isFalse();

      assertThatThrownBy(() -> database.command("sql", "DROP PROPERTY VetoDoc.prop SYNC"))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("vetoed");
      assertThat(database.getSchema().getType("VetoDoc").existsProperty("prop")).isTrue();
    } finally {
      database.getEvents().unregisterListener(vetoAll);
    }
  }

  @Test
  void eagerDdlRewritesRecordsAcrossDefaultBatchBoundary() {
    database.command("sql", "CREATE DOCUMENT TYPE BulkDoc");
    database.command("sql", "CREATE PROPERTY BulkDoc.oldVal INTEGER");

    final int total = LocalDocumentType.DEFAULT_EAGER_REWRITE_BATCH_SIZE + 50;
    database.transaction(() -> {
      for (int i = 0; i < total; i++)
        database.newDocument("BulkDoc").set("oldVal", i).save();
    });

    final ResultSet renameRs = database.command("sql", "ALTER PROPERTY BulkDoc.oldVal RENAME newVal");
    assertThat(renameRs.next().<Long>getProperty("recordsUpdated")).isEqualTo((long) total);

    final int[] renamedCount = { 0 };
    database.iterateType("BulkDoc", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.has("oldVal")).isFalse();
      assertThat(doc.has("newVal")).isTrue();
      renamedCount[0]++;
    });
    assertThat(renamedCount[0]).isEqualTo(total);

    final ResultSet dropRs = database.command("sql", "DROP PROPERTY BulkDoc.newVal SYNC");
    assertThat(dropRs.next().<Long>getProperty("recordsUpdated")).isEqualTo((long) total);

    final int[] droppedCount = { 0 };
    database.iterateType("BulkDoc", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.has("newVal")).isFalse();
      droppedCount[0]++;
    });
    assertThat(droppedCount[0]).isEqualTo(total);
  }

  @Test
  void eagerStatementsOptOutOfBulkSchemaScopeAndWorkInsideSqlScript() {
    final SQLAntlrParser parser = new SQLAntlrParser(database);
    final DatabaseInternal dbInternal = (DatabaseInternal) database;

    final AlterPropertyStatement lazyName = (AlterPropertyStatement) parser.parse("ALTER PROPERTY ScriptDoc.a NAME b");
    final AlterPropertyStatement eagerRename = (AlterPropertyStatement) parser.parse("ALTER PROPERTY ScriptDoc.a RENAME b");
    final DropPropertyStatement lazyDrop = (DropPropertyStatement) parser.parse("DROP PROPERTY ScriptDoc.b");
    final DropPropertyStatement eagerDrop = (DropPropertyStatement) parser.parse("DROP PROPERTY ScriptDoc.b SYNC");

    assertThat(lazyName.isBulkSchemaScopeSafe(dbInternal)).isTrue();
    assertThat(eagerRename.isBulkSchemaScopeSafe(dbInternal)).isFalse();
    assertThat(lazyDrop.isBulkSchemaScopeSafe(dbInternal)).isTrue();
    assertThat(eagerDrop.isBulkSchemaScopeSafe(dbInternal)).isFalse();

    database.command("sqlscript", """
        CREATE DOCUMENT TYPE ScriptDoc;
        CREATE PROPERTY ScriptDoc.a STRING;
        BEGIN;
        INSERT INTO ScriptDoc SET a = 'hello';
        COMMIT;
        ALTER PROPERTY ScriptDoc.a RENAME b;
        """);

    assertThat(database.getSchema().getType("ScriptDoc").existsProperty("a")).isFalse();
    assertThat(database.getSchema().getType("ScriptDoc").existsProperty("b")).isTrue();
    database.iterateType("ScriptDoc", false).forEachRemaining(r -> {
      final Document doc = (Document) r;
      assertThat(doc.has("a")).isFalse();
      assertThat(doc.getString("b")).isEqualTo("hello");
    });

    database.command("sqlscript", "DROP PROPERTY ScriptDoc.b SYNC;");
    assertThat(database.getSchema().getType("ScriptDoc").existsProperty("b")).isFalse();
    database.iterateType("ScriptDoc", false).forEachRemaining(r ->
        assertThat(((Document) r).has("b")).isFalse());
  }

  @Test
  void eagerRenameAndDropSyncWorkOnEdgeRecordsWithoutBreakingGraphTopology() {
    database.command("sql", "CREATE VERTEX TYPE Person");
    database.command("sql", "CREATE EDGE TYPE KNOWS");
    database.command("sql", "CREATE PROPERTY KNOWS.weight INTEGER");

    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Person").save();
      final MutableVertex b = database.newVertex("Person").save();
      a.newEdge("KNOWS", b, "weight", 7).save();
    });

    final ResultSet renameRs = database.command("sql", "ALTER PROPERTY KNOWS.weight RENAME score");
    assertThat(renameRs.next().<Long>getProperty("recordsUpdated")).isEqualTo(1L);

    database.iterateType("KNOWS", false).forEachRemaining(r -> {
      final Document edge = (Document) r;
      assertThat(edge.has("weight")).isFalse();
      assertThat(edge.getInteger("score")).isEqualTo(7);
    });

    final ResultSet dropRs = database.command("sql", "DROP PROPERTY KNOWS.score SYNC");
    assertThat(dropRs.next().<Long>getProperty("recordsUpdated")).isEqualTo(1L);

    database.iterateType("KNOWS", false).forEachRemaining(r -> {
      final Document edge = (Document) r;
      assertThat(edge.has("score")).isFalse();
    });
  }
}
