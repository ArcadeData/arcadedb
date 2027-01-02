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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSQLParsingException;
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

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for eager schema DDL variants (issue #7648):
 * <ul>
 *   <li>{@code ALTER PROPERTY <type>.<old> NAME <new> SYNC} rewrites existing records (and inheriting subtypes)</li>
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

    // NAME ... SYNC succeeds on MANDATORY+NOTNULL and rewrites every stored record.
    final ResultSet rs = database.command("sql", "ALTER PROPERTY Account.id NAME uuid SYNC");
    assertThat(rs.hasNext()).isTrue();
    final Result row = rs.next();
    assertThat(row.<String>getProperty("attribute")).isEqualTo("name");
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

    final ResultSet rs = database.command("sql", "ALTER PROPERTY BaseNode.code NAME serial SYNC");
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

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY Item.code NAME sku SYNC"))
        .isInstanceOf(SchemaException.class)
        .hasMessageContaining("index");
    assertThat(database.getSchema().getType("Item").existsProperty("code")).isTrue();

    // Drop the index and plant a record without `code` whose schemaless `sku` violates STRING type.
    database.command("sql", "DROP INDEX `Item[code]`");
    database.transaction(() -> database.newDocument("Item").set("sku", 42).save());

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY Item.code NAME sku SYNC"))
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

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY ParentIndexed.code NAME serial SYNC"))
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

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY ParentDest.code NAME sku SYNC"))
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

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY ParentMand.code NAME serial SYNC"))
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

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY SubReq.tag NAME tag2 SYNC"))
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

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY BranchA.code NAME code2 SYNC"))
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
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY TxDoc.oldName NAME newName SYNC"))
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

    // 1) Inject failure mid-copy during NAME ... SYNC (after batch 1 of size 2 commits, fail on 3rd record).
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
    final ResultSet retryRename = database.command("sql", "ALTER PROPERTY FailDoc.oldKey NAME newKey SYNC");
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
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY VetoDoc.prop NAME prop2 SYNC"))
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

    final ResultSet renameRs = database.command("sql", "ALTER PROPERTY BulkDoc.oldVal NAME newVal SYNC");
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
    final AlterPropertyStatement eagerRename = (AlterPropertyStatement) parser.parse("ALTER PROPERTY ScriptDoc.a NAME b SYNC");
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
        ALTER PROPERTY ScriptDoc.a NAME b SYNC;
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

    final ResultSet renameRs = database.command("sql", "ALTER PROPERTY KNOWS.weight NAME score SYNC");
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

  @Test
  void syncIsOnlyAKeywordAfterTheName() {
    final SQLAntlrParser parser = new SQLAntlrParser(database);

    final AlterPropertyStatement toSync = (AlterPropertyStatement) parser.parse("ALTER PROPERTY T.a NAME sync");
    assertThat(toSync.sync).isFalse();
    assertThat(toSync.toString()).isEqualTo("ALTER PROPERTY T.a name sync");

    final AlterPropertyStatement toSyncSync = (AlterPropertyStatement) parser.parse("ALTER PROPERTY T.a NAME sync SYNC");
    assertThat(toSyncSync.sync).isTrue();
    assertThat(toSyncSync.toString()).isEqualTo("ALTER PROPERTY T.a name sync SYNC");
    assertThat(toSyncSync.copy()).isEqualTo(toSyncSync);
    assertThat(toSyncSync).isNotEqualTo(toSync);

    assertThat(toSync.managesItsOwnTransactions()).isFalse();
    assertThat(toSyncSync.managesItsOwnTransactions()).isTrue();
    assertThat(parser.parse("DROP PROPERTY T.a").managesItsOwnTransactions()).isFalse();
    assertThat(parser.parse("DROP PROPERTY T.a SYNC").managesItsOwnTransactions()).isTrue();

    database.command("sql", "CREATE DOCUMENT TYPE sync");
    database.command("sql", "CREATE PROPERTY sync.rename STRING");
    database.command("sql", "ALTER PROPERTY sync.rename NAME sync SYNC");
    database.transaction(() -> database.command("sql", "INSERT INTO sync SET sync = 'v'"));
    try (final ResultSet rs = database.query("sql", "SELECT sync AS rename, max(sync) AS sync FROM sync")) {
      final Result row = rs.next();
      assertThat(row.<String>getProperty("rename")).isEqualTo("v");
      assertThat(row.<String>getProperty("sync")).isEqualTo("v");
    }
  }

  @Test
  void nameSyncIsRefusedTogetherWithOtherChanges() {
    database.command("sql", "CREATE DOCUMENT TYPE Combined");
    database.command("sql", "CREATE PROPERTY Combined.a STRING");
    for (final String items : List.of("NAME b SYNC, MANDATORY true", "MANDATORY true, NAME b SYNC"))
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY Combined.a " + items))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot be combined");
    assertThat(database.getSchema().getType("Combined").getProperty("a").isMandatory()).isFalse();
  }

  @Test
  void nameSyncRefusesARecordHoldingAnotherValueUnderTheNewName() {
    database.command("sql", "CREATE DOCUMENT TYPE Taken");
    database.command("sql", "CREATE PROPERTY Taken.a STRING");
    database.transaction(() -> {
      database.newDocument("Taken").set("a", "same").set("b", "same").save();
      database.newDocument("Taken").set("a", "old").set("b", "other").save();
    });

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY Taken.a NAME b SYNC"))
        .isInstanceOf(SchemaException.class).hasMessageContaining("different value");
    assertThat(database.getSchema().getType("Taken").existsProperty("a")).isTrue();

    database.transaction(() -> database.command("sql", "UPDATE Taken REMOVE b WHERE b = 'other'"));
    assertThat(database.command("sql", "ALTER PROPERTY Taken.a NAME b SYNC").next().<Long>getProperty("recordsUpdated")).isEqualTo(2L);
    assertThat(values("Taken", "b")).containsExactlyInAnyOrder("same", "old");
  }

  @Test
  void valueWrittenByAnotherClientBetweenTheCopyAndTheSwapIsKept() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE Raced");
    database.command("sql", "CREATE PROPERTY Raced.a STRING");
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      rid[0] = database.newDocument("Raced").set("a", "first").save().getIdentity();
      database.newDocument("Raced").set("a", "second").save();
    });

    // While the second batch is copied, another thread updates the record of the first one, copied already
    final AtomicInteger updates = new AtomicInteger();
    final Thread main = Thread.currentThread();
    final BeforeRecordUpdateListener writeBehind = record -> {
      if (Thread.currentThread() == main && updates.incrementAndGet() == 2)
        inAnotherThread(() -> database.transaction(() -> rid[0].asDocument().modify().set("a", "newer").save()));
      return true;
    };
    final LocalDocumentType type = database.getSchema().getEmbedded().getType("Raced");
    database.getEvents().registerListener(writeBehind);
    try {
      type.renamePropertyEager(database, "a", "b", 1);
    } finally {
      database.getEvents().unregisterListener(writeBehind);
    }

    assertThat(values("Raced", "b")).containsExactlyInAnyOrder("newer", "second");
    assertThat(values("Raced", "a")).isEmpty();
  }

  @Test
  void valuesWrittenDuringTheCleanupAreKept() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE Cleaned");
    database.command("sql", "CREATE PROPERTY Cleaned.a STRING");
    final RID[] rids = new RID[3];
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        rids[i] = database.newDocument("Cleaned").set("a", "v" + i).save().getIdentity();
    });

    final LocalDocumentType type = database.getSchema().getEmbedded().getType("Cleaned");
    final Thread main = Thread.currentThread();
    final boolean[] written = new boolean[1];
    final BeforeRecordUpdateListener writeBehind = record -> {
      if (Thread.currentThread() == main && !written[0] && type.existsProperty("b")) {
        written[0] = true;
        inAnotherThread(() -> database.transaction(() -> {
          // the new name is written by a client that knows it, the old one alone by a client that does not
          rids[1].asDocument().modify().set("b", "changed").save();
          database.newDocument("Cleaned").set("a", "late").save();
        }));
      }
      return true;
    };
    database.getEvents().registerListener(writeBehind);
    final LocalDocumentType.EagerRenameResult result;
    try {
      result = type.renamePropertyEager(database, "a", "b", 1);
    } finally {
      database.getEvents().unregisterListener(writeBehind);
    }

    assertThat(written[0]).isTrue();
    assertThat(result.recordsInConflict()).isEqualTo(1L);
    assertThat(values("Cleaned", "b")).contains("v0", "changed", "v2");
    assertThat(values("Cleaned", "a")).contains("v1");
    // the record written under the old name only is moved if the scan reaches it, and never emptied
    final List<Object> all = values("Cleaned", "b");
    all.addAll(values("Cleaned", "a"));
    assertThat(all).contains("late");
  }

  @Test
  void sameStatementFinishesACleanupThatFailed() {
    database.command("sql", "CREATE DOCUMENT TYPE Resumed");
    database.command("sql", "CREATE PROPERTY Resumed.a STRING (MANDATORY true)");
    database.transaction(() -> {
      for (int i = 0; i < 4; i++)
        database.newDocument("Resumed").set("a", "v" + i).save();
    });

    final LocalDocumentType type = database.getSchema().getEmbedded().getType("Resumed");
    final AtomicInteger cleaned = new AtomicInteger();
    final BeforeRecordUpdateListener failInCleanup = record -> {
      if (type.existsProperty("b") && cleaned.incrementAndGet() == 3)
        throw new IllegalStateException("Simulated crash in the cleanup");
      return true;
    };
    database.getEvents().registerListener(failInCleanup);
    try {
      assertThatThrownBy(() -> type.renamePropertyEager(database, "a", "b", 1)).isInstanceOf(IllegalStateException.class);
    } finally {
      database.getEvents().unregisterListener(failInCleanup);
    }
    assertThat(type.existsProperty("a")).isFalse();
    assertThat(values("Resumed", "a")).hasSize(2);

    final ResultSet rs = database.command("sql", "ALTER PROPERTY Resumed.a NAME b SYNC");
    assertThat(rs.next().<Long>getProperty("recordsUpdated")).isEqualTo(2L);
    assertThat(values("Resumed", "a")).isEmpty();
    assertThat(values("Resumed", "b")).containsExactlyInAnyOrder("v0", "v1", "v2", "v3");

    // nothing left to finish: the property is not found, as for any other name
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY Resumed.a NAME b SYNC")).isInstanceOf(SchemaException.class);
  }

  @Test
  void optionalDeclarationOfAnotherTypeKeepsTheValues() {
    database.command("sql", "CREATE DOCUMENT TYPE LeftSide");
    database.command("sql", "CREATE PROPERTY LeftSide.p STRING");
    database.command("sql", "CREATE DOCUMENT TYPE RightSide");
    database.command("sql", "CREATE PROPERTY RightSide.p STRING");
    database.command("sql", "CREATE DOCUMENT TYPE BothSides EXTENDS LeftSide, RightSide");
    database.transaction(() -> database.newDocument("BothSides").set("p", "shared").save());

    for (final String sql : List.of("DROP PROPERTY LeftSide.p SYNC", "ALTER PROPERTY LeftSide.p NAME q SYNC"))
      assertThatThrownBy(() -> database.command("sql", sql)).isInstanceOf(SchemaException.class).hasMessageContaining("RightSide.p");
    assertThat(database.getSchema().getType("LeftSide").existsProperty("p")).isTrue();
    assertThat(values("BothSides", "p")).containsExactly("shared");
  }

  @Test
  void listenerThatRestoresThePropertyIsReported() {
    database.command("sql", "CREATE DOCUMENT TYPE Restored");
    database.command("sql", "CREATE PROPERTY Restored.a STRING");
    database.transaction(() -> database.newDocument("Restored").set("a", "v").save());

    final BeforeRecordUpdateListener restore = record -> {
      ((MutableDocument) record).set("a", "back");
      return true;
    };
    database.getEvents().registerListener(restore);
    try {
      assertThatThrownBy(() -> database.command("sql", "DROP PROPERTY Restored.a SYNC")).isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("listener");
    } finally {
      database.getEvents().unregisterListener(restore);
    }
    assertThat(database.getSchema().getType("Restored").existsProperty("a")).isTrue();
    assertThat(values("Restored", "a")).containsExactly("v");
  }

  @Test
  void dropSyncStillChecksTheOtherMandatoryProperties() {
    database.command("sql", "CREATE DOCUMENT TYPE Scoped");
    database.command("sql", "CREATE PROPERTY Scoped.gone STRING (MANDATORY true)");
    database.command("sql", "CREATE PROPERTY Scoped.kept STRING (MANDATORY true)");
    database.transaction(() -> database.newDocument("Scoped").set("gone", "g").set("kept", "k").save());

    final BeforeRecordUpdateListener removeKept = record -> {
      ((MutableDocument) record).remove("kept");
      return true;
    };
    database.getEvents().registerListener(removeKept);
    try {
      assertThatThrownBy(() -> database.command("sql", "DROP PROPERTY Scoped.gone SYNC")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("kept");
    } finally {
      database.getEvents().unregisterListener(removeKept);
    }
    assertThat(values("Scoped", "gone")).containsExactly("g");
  }

  /** The values are read back with the type the property declares under one name and without it under the other. */
  @Test
  void nameSyncMovesValuesOfEveryKind() {
    database.command("sql", "CREATE DOCUMENT TYPE Inner");
    database.command("sql", "CREATE DOCUMENT TYPE Kinds");
    final Map<String, Object> kinds = new LinkedHashMap<>();
    kinds.put("DATE", LocalDate.of(2026, 12, 31));
    kinds.put("DATETIME", LocalDateTime.of(2026, 12, 31, 10, 20, 30));
    kinds.put("DATETIME_MICROS", LocalDateTime.of(2026, 12, 31, 10, 20, 30, 123_456_000));
    kinds.put("DATETIME_NANOS", LocalDateTime.of(2026, 12, 31, 10, 20, 30, 123_456_789));
    kinds.put("DECIMAL", new BigDecimal("12.3400"));
    kinds.put("BINARY", new byte[] { 1, 2, 3 });
    kinds.put("ARRAY_OF_FLOATS", new float[] { 1.5f, 2.5f });
    kinds.put("LIST", List.of("a", 1));
    kinds.put("MAP", Map.of("k", "v"));
    kinds.put("SHORT", (short) 7);
    kinds.forEach((kind, value) -> database.command("sql", "CREATE PROPERTY Kinds.old" + kind + " " + kind));
    database.command("sql", "CREATE PROPERTY Kinds.oldEMBEDDED EMBEDDED");

    database.transaction(() -> {
      final MutableDocument doc = database.newDocument("Kinds");
      kinds.forEach((kind, value) -> doc.set("old" + kind, value));
      doc.newEmbeddedDocument("Inner", "oldEMBEDDED").set("x", 1);
      doc.set("oldNULL", null);
      doc.save();
    });
    final Map<String, Object> before = ((Document) database.iterateType("Kinds", false).next()).toMap(false);

    for (final String kind : kinds.keySet())
      assertThat(database.command("sql", "ALTER PROPERTY Kinds.old" + kind + " NAME new" + kind + " SYNC").next()
          .<Long>getProperty("recordsUpdated")).as(kind).isEqualTo(1L);
    database.command("sql", "ALTER PROPERTY Kinds.oldEMBEDDED NAME newEMBEDDED SYNC");

    final Document after = (Document) database.iterateType("Kinds", false).next();
    for (final String kind : kinds.keySet()) {
      assertThat(after.has("old" + kind)).as(kind).isFalse();
      assertThat(after.get("new" + kind)).as(kind).isEqualTo(before.get("old" + kind));
    }
    assertThat(after.getEmbedded("newEMBEDDED").getInteger("x")).isEqualTo(1);
  }

  private List<Object> values(final String typeName, final String property) {
    final List<Object> values = new ArrayList<>();
    database.iterateType(typeName, false).forEachRemaining(r -> {
      if (((Document) r).has(property))
        values.add(((Document) r).get(property));
    });
    return values;
  }

  private static void inAnotherThread(final Runnable task) {
    final Throwable[] failure = new Throwable[1];
    final Thread thread = new Thread(task);
    thread.setUncaughtExceptionHandler((t, e) -> failure[0] = e);
    thread.start();
    try {
      thread.join(30_000);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    assertThat(thread.isAlive()).isFalse();
    assertThat(failure[0]).isNull();
  }
}
