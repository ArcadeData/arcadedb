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
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.ValidationException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code ALTER TYPE} with several items applies them in the order written. An item naming a super type or a bucket that does not
 * exist was refused after the items in front of it had changed the type: {@code ALTER TYPE T NAME Z, SUPERTYPE +Missing} renamed the
 * type (and its buckets and files) and then failed.
 * <p>
 * The names are resolved against the state the items in front leave, as the items themselves resolve them: a rename moves the
 * type's own buckets under the new name and gives the old name up, an earlier {@code BUCKET +} makes a bucket a later
 * {@code BUCKET -} can remove, and an {@code ALIASES} replaces the names the type answers to.
 */
class AlterTypeRefusedItemLeavesNothingTest extends TestHelper {

  @Test
  void aMissingSuperTypeAfterARenameLeavesTheTypeUnderItsName() {
    database.command("sql", "CREATE VERTEX TYPE T").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T NAME Z, SUPERTYPE +Missing")).isInstanceOf(SchemaException.class);

    assertThat(database.getSchema().existsType("T")).isTrue();
    assertThat(database.getSchema().existsType("Z")).isFalse();
    assertThat(database.getSchema().getType("T").getBuckets(false).getFirst().getName()).isEqualTo("T_0");
  }

  @Test
  void aMissingSuperTypeAfterACustomValueLeavesNoCustomValue() {
    database.command("sql", "CREATE VERTEX TYPE T").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T CUSTOM k = 1, SUPERTYPE +Missing")).isInstanceOf(SchemaException.class);

    assertThat(database.getSchema().getType("T").getCustomKeys()).isEmpty();
  }

  @Test
  void aBucketThatDoesNotExistAfterASuperTypeLinkLeavesTheTypeWithoutTheLink() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE VERTEX TYPE U").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T SUPERTYPE +U, BUCKET -nosuchbucket")).isInstanceOf(SchemaException.class);

    assertThat(database.getSchema().getType("T").getSuperTypes()).isEmpty();
  }

  @Test
  void aStatementWhoseItemsAllResolveStillAppliesEveryItemInOrder() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE VERTEX TYPE U").close();

    database.command("sql", "ALTER TYPE T CUSTOM k = 1, SUPERTYPE +U, NAME Z").close();

    final DocumentType z = database.getSchema().getType("Z");
    assertThat(z.getSuperTypes()).extracting(DocumentType::getName).containsExactly("U");
    assertThat(z.getCustomValue("k")).isEqualTo(1);
    assertThat(database.getSchema().existsType("T")).isFalse();
  }

  @Test
  void aMissingSuperTypeToRemoveAfterACustomValueLeavesNoCustomValue() {
    database.command("sql", "CREATE VERTEX TYPE T").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T CUSTOM k = 1, SUPERTYPE -Missing"))
        .isInstanceOf(SchemaException.class).hasMessageContaining("Missing");

    assertThat(database.getSchema().getType("T").getCustomKeys()).isEmpty();
  }

  @Test
  void aBucketThatExistsIsStillRemovedAfterTheItemsInFrontOfIt() {
    database.command("sql", "CREATE VERTEX TYPE T BUCKETS 2").close();

    database.command("sql", "ALTER TYPE T CUSTOM k = 1, BUCKET -T_1").close();

    final DocumentType t = database.getSchema().getType("T");
    assertThat(t.getCustomValue("k")).isEqualTo(1);
    assertThat(t.getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0");
  }

  @Test
  void aBucketOfAnotherTypeToRemoveLeavesNoCustomValue() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE VERTEX TYPE U").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T CUSTOM k = 1, BUCKET -U_0"))
        .isInstanceOf(SchemaException.class).hasMessageContaining("not associated");

    assertThat(database.getSchema().getType("T").getCustomKeys()).isEmpty();
    assertThat(database.getSchema().getType("U").getBuckets(false)).extracting(Bucket::getName).containsExactly("U_0");
  }

  /** The rename moves the type's own buckets under the new name, so the bucket an item after it names is the renamed one. */
  @Test
  void aBucketRemovedByTheNameTheRenameGaveItIsRemoved() {
    database.command("sql", "CREATE VERTEX TYPE T BUCKETS 2").close();

    database.command("sql", "ALTER TYPE T NAME Z, BUCKET -Z_1").close();

    assertThat(database.getSchema().existsType("T")).isFalse();
    assertThat(database.getSchema().getType("Z").getBuckets(false)).extracting(Bucket::getName).containsExactly("Z_0");
  }

  @Test
  void aBucketRemovedByTheNameItHadBeforeTheRenameLeavesTheTypeUnderItsName() {
    database.command("sql", "CREATE VERTEX TYPE T BUCKETS 2").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T NAME Z, BUCKET -T_1")).isInstanceOf(SchemaException.class);

    assertThat(database.getSchema().existsType("Z")).isFalse();
    assertThat(database.getSchema().getType("T").getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0", "T_1");
  }

  @Test
  void aSuperTypeNamedByTheNameTheRenameGaveUpLeavesTheTypeUnderItsName() {
    database.command("sql", "CREATE VERTEX TYPE T").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T NAME Z, SUPERTYPE +T")).isInstanceOf(SchemaException.class);

    assertThat(database.getSchema().existsType("Z")).isFalse();
    assertThat(database.getSchema().getType("T").getBuckets(false).getFirst().getName()).isEqualTo("T_0");
  }

  @Test
  void aBucketAddedByAnEarlierItemCanBeRemovedByALaterOne() {
    database.command("sql", "CREATE VERTEX TYPE T").close();

    database.command("sql", "ALTER TYPE T BUCKET +b, BUCKET -b").close();

    assertThat(database.getSchema().getType("T").getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0");
    assertThat(database.getSchema().existsBucket("b")).isTrue();
  }

  @Test
  void aRenameOntoAnExistingTypeAfterACustomValueLeavesNoCustomValue() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE VERTEX TYPE U").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T CUSTOM k = 1, NAME U")).isInstanceOf(AlreadyExistsException.class);

    assertThat(database.getSchema().getType("T").getCustomKeys()).isEmpty();
  }

  /** The rename gives the old name up, so a second rename may take it back: the check must not read the name as still held. */
  @Test
  void aTypeRenamedAndRenamedBackKeepsItsNameAndItsBuckets() {
    database.command("sql", "CREATE VERTEX TYPE T").close();

    database.command("sql", "ALTER TYPE T NAME Z, CUSTOM k = 1, NAME T").close();

    final DocumentType t = database.getSchema().getType("T");
    assertThat(t.getCustomValue("k")).isEqualTo(1);
    assertThat(t.getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0");
    assertThat(database.getSchema().existsType("Z")).isFalse();
  }

  @Test
  void aRenameWhoseBucketWouldTakeTheNameOfAnExistingBucketLeavesNoCustomValue() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE BUCKET Z_0").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T CUSTOM k = 1, NAME Z")).isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("Z_0");

    final DocumentType t = database.getSchema().getType("T");
    assertThat(t.getCustomKeys()).isEmpty();
    assertThat(t.getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0");
    assertThat(database.getSchema().existsType("Z")).isFalse();
  }

  /** A super type named by one of the type's own aliases is the type itself, which the item accepts and ignores. */
  @Test
  void aSuperTypeNamedByAnAliasOfTheTypeItselfIsNotRefused() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "ALTER TYPE T ALIASES Ta").close();

    database.command("sql", "ALTER TYPE T CUSTOM k = 1, SUPERTYPE +Ta").close();
    // An alias the statement itself gives, in front of the item that names it
    database.command("sql", "ALTER TYPE T ALIASES Tb, SUPERTYPE +Tb").close();

    final DocumentType t = database.getSchema().getType("T");
    assertThat(t.getCustomValue("k")).isEqualTo(1);
    assertThat(t.getAliases()).containsExactly("Tb");
    assertThat(t.getSuperTypes()).isEmpty();
  }

  @Test
  void aSuperTypeNamedByAnAliasTheStatementGaveUpLeavesTheTypeAlone() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE VERTEX TYPE U").close();
    database.command("sql", "ALTER TYPE U ALIASES Ualias").close();

    // `Ualias` names U before the statement and nothing after `ALTER TYPE U ...` gives it up, so it still resolves here
    database.command("sql", "ALTER TYPE T SUPERTYPE +Ualias").close();
    assertThat(database.getSchema().getType("T").getSuperTypes()).extracting(DocumentType::getName).containsExactly("U");

    database.command("sql", "ALTER TYPE T ALIASES Talias").close();
    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T ALIASES NULL, CUSTOM k = 1, SUPERTYPE -Talias"))
        .isInstanceOf(SchemaException.class);
    assertThat(database.getSchema().getType("T").getAliases()).containsExactly("Talias");
    assertThat(database.getSchema().getType("T").getCustomKeys()).isEmpty();
  }

  // ---- Issue #15441: a refusal that depends on the rest of the schema or on the stored records, not on a name ----

  @Test
  void aSuperTypeOfAnotherKindAfterARenameLeavesTheTypeUnderItsName() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE EDGE TYPE E").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T NAME Z, SUPERTYPE +E")).isInstanceOf(SchemaException.class)
        .hasMessageContaining("E");

    assertThat(database.getSchema().existsType("Z")).isFalse();
    final DocumentType t = database.getSchema().getType("T");
    assertThat(t.getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0");
    assertThat(t.getSuperTypes()).isEmpty();
  }

  @Test
  void aBucketOfAnotherTypeToAddLeavesNoCustomValue() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE VERTEX TYPE U").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T CUSTOM k = 1, BUCKET +U_0")).isInstanceOf(SchemaException.class)
        .hasMessageContaining("already associated");

    assertThat(database.getSchema().getType("T").getCustomKeys()).isEmpty();
    assertThat(database.getSchema().getType("T").getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0");
    assertThat(database.getSchema().getType("U").getBuckets(false)).extracting(Bucket::getName).containsExactly("U_0");
  }

  @Test
  void aSuperTypeThatWouldCloseACycleLeavesNoCustomValue() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE VERTEX TYPE Sub EXTENDS T").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T CUSTOM k = 1, SUPERTYPE +Sub")).isInstanceOf(SchemaException.class);

    assertThat(database.getSchema().getType("T").getCustomKeys()).isEmpty();
    assertThat(database.getSchema().getType("T").getSuperTypes()).isEmpty();
  }

  @Test
  void anAliasOfAnotherTypeLeavesNoCustomValue() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE VERTEX TYPE U").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T CUSTOM k = 1, ALIASES U")).isInstanceOf(SchemaException.class)
        .hasMessageContaining("already used by type 'U'");

    assertThat(database.getSchema().getType("T").getCustomKeys()).isEmpty();
    assertThat(database.getSchema().getType("T").getAliases()).isEmpty();
    assertThat(database.getSchema().getType("U").getName()).isEqualTo("U");
  }

  @Test
  void anAliasThatIsTheNameTheRenameGaveLeavesTheTypeUnderItsName() {
    database.command("sql", "CREATE VERTEX TYPE T").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T NAME Z, ALIASES Z")).isInstanceOf(SchemaException.class)
        .hasMessageContaining("name of the type itself");

    assertThat(database.getSchema().existsType("Z")).isFalse();
    assertThat(database.getSchema().getType("T").getAliases()).isEmpty();
  }

  /** The name the rename gave up is free again, so it can come back as an alias. */
  @Test
  void theNameTheRenameGaveUpCanBeAnAlias() {
    database.command("sql", "CREATE VERTEX TYPE T").close();

    database.command("sql", "ALTER TYPE T NAME Z, ALIASES T").close();

    assertThat(database.getSchema().getType("Z").getAliases()).containsExactly("T");
    assertThat(database.getSchema().getType("T").getName()).isEqualTo("Z");
  }

  /** The stored records are read by the item itself: the rename in front of it is taken back, files included. */
  @Test
  void aSuperTypeTheStoredRecordsDoNotMeetAfterARenameLeavesTheTypeUnderItsName() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE VERTEX TYPE U").close();
    database.command("sql", "CREATE PROPERTY U.p STRING (mandatory true)").close();
    database.transaction(() -> database.command("sql", "CREATE VERTEX T SET name = 'a'").close());

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T NAME Z, CUSTOM k = 1, SUPERTYPE +U"))
        .isInstanceOf(ValidationException.class);

    assertThat(database.getSchema().existsType("Z")).isFalse();
    assertThat(database.getSchema().existsBucket("Z_0")).isFalse();
    final DocumentType t = database.getSchema().getType("T");
    assertThat(t.getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0");
    assertThat(t.getSuperTypes()).isEmpty();
    assertThat(t.getCustomKeys()).isEmpty();
    assertThat(database.query("sql", "SELECT FROM T").stream().count()).isEqualTo(1);
  }

  @Test
  void aStrategyTheTypeCannotTakeAfterARenameLeavesTheTypeUnderItsName() {
    database.command("sql", "CREATE VERTEX TYPE T").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T NAME Z, BUCKETSELECTIONSTRATEGY `partitioned('nosuchproperty')`"))
        .isInstanceOf(CommandSQLParsingException.class);

    assertThat(database.getSchema().existsType("Z")).isFalse();
    assertThat(database.getSchema().getType("T").getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0");
  }

  @Test
  void aRenameAnIndexNameRefusesLeavesNoCustomValue() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE PROPERTY T.id INTEGER").close();
    database.command("sql", "CREATE INDEX ON T (id) UNIQUE").close();
    database.command("sql", "CREATE VERTEX TYPE U").close();
    database.command("sql", "CREATE PROPERTY U.id INTEGER").close();
    database.command("sql", "CREATE INDEX `Z[id]` ON U (id) NOTUNIQUE").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T CUSTOM k = 1, NAME Z")).isInstanceOf(AlreadyExistsException.class);

    assertThat(database.getSchema().existsType("Z")).isFalse();
    assertThat(database.getSchema().getType("T").getCustomKeys()).isEmpty();
  }

  /** Every kind of item in front of the refused one is taken back, last one first. */
  @Test
  void everyKindOfItemInFrontOfARefusedOneIsTakenBack() {
    database.command("sql", "CREATE VERTEX TYPE T BUCKETS 2").close();
    database.command("sql", "CREATE VERTEX TYPE U").close();
    database.command("sql", "CREATE VERTEX TYPE W").close();
    database.command("sql", "CREATE PROPERTY W.p STRING (mandatory true)").close();
    database.command("sql", "ALTER TYPE T CUSTOM kept = 'before', ALIASES Told").close();
    database.transaction(() -> database.command("sql", "CREATE VERTEX T SET name = 'a'").close());

    assertThatThrownBy(() -> database.command("sql",
        "ALTER TYPE T CUSTOM k = 1, CUSTOM kept = 'after', ALIASES Ta, BUCKET +b, BUCKET -T_1, SUPERTYPE +U, "
            + "BUCKETSELECTIONSTRATEGY `thread`, NAME Z, SUPERTYPE +W")).isInstanceOf(ValidationException.class);

    assertThat(database.getSchema().existsType("Z")).isFalse();
    assertThat(database.getSchema().existsType("Ta")).isFalse();
    assertThat(database.getSchema().existsBucket("b")).isFalse();
    final DocumentType t = database.getSchema().getType("T");
    assertThat(t.getCustomKeys()).containsExactly("kept");
    assertThat(t.getCustomValue("kept")).isEqualTo("before");
    assertThat(t.getAliases()).containsExactly("Told");
    assertThat(t.getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0", "T_1");
    assertThat(t.getSuperTypes()).isEmpty();
    assertThat(t.getBucketSelectionStrategy().getName()).isEqualTo("round-robin");
    assertThat(database.getSchema().getType("U").getSubTypes()).isEmpty();
    assertThat(database.query("sql", "SELECT FROM T").stream().count()).isEqualTo(1);

    // What was taken back is what a reopen finds too
    reopenDatabase();
    final DocumentType reopened = database.getSchema().getType("T");
    assertThat(reopened.getCustomKeys()).containsExactly("kept");
    assertThat(reopened.getAliases()).containsExactly("Told");
    assertThat(reopened.getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0", "T_1");
    assertThat(reopened.getSuperTypes()).isEmpty();
    assertThat(database.getSchema().existsType("Z")).isFalse();
    assertThat(database.getSchema().existsBucket("b")).isFalse();
  }

  /** A super type removed in front of the refused item is linked again, with the sub-indexes the link gives the type. */
  @Test
  void aSuperTypeRemovedInFrontOfARefusedItemIsLinkedAgainWithItsIndexes() {
    database.command("sql", "CREATE VERTEX TYPE U").close();
    database.command("sql", "CREATE PROPERTY U.id INTEGER").close();
    database.command("sql", "CREATE INDEX ON U (id) UNIQUE").close();
    database.command("sql", "CREATE VERTEX TYPE T EXTENDS U").close();
    database.transaction(() -> database.command("sql", "CREATE VERTEX T SET id = 1").close());

    assertThatThrownBy(() -> database.command("sql",
        "ALTER TYPE T SUPERTYPE -U, BUCKETSELECTIONSTRATEGY `partitioned('nosuchproperty')`"))
        .isInstanceOf(CommandSQLParsingException.class);

    assertThat(database.getSchema().getType("T").getSuperTypes()).extracting(DocumentType::getName).containsExactly("U");
    assertThat(database.query("sql", "SELECT FROM U WHERE id = 1").stream().count()).isEqualTo(1);
    // The unique index of U reaches the records of T again
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "CREATE VERTEX T SET id = 1").close()))
        .isInstanceOf(DuplicatedKeyException.class);
  }

  /** The settings are applied after the items: a UNIQUE the stored edges do not meet takes the items back. */
  @Test
  void aUniqueSettingTheStoredEdgesDoNotMeetLeavesNoCustomValue() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE EDGE TYPE E").close();
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX V SET name = 'a'").close();
      database.command("sql", "CREATE VERTEX V SET name = 'b'").close();
      database.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE name = 'a') TO (SELECT FROM V WHERE name = 'b')").close();
      database.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE name = 'a') TO (SELECT FROM V WHERE name = 'b')").close();
    });

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE E CUSTOM k = 1 WITH unique = true")).isInstanceOf(RuntimeException.class);

    assertThat(database.getSchema().getType("E").getCustomKeys()).isEmpty();
    assertThat(((LocalEdgeType) database.getSchema().getType("E")).isUnique()).isFalse();
  }

  /** A bucket the statement created for an attach that is refused does not stay behind. */
  @Test
  void aBucketCreatedForARefusedStatementIsDropped() {
    database.command("sql", "CREATE VERTEX TYPE T").close();

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T BUCKET +fresh, BUCKETSELECTIONSTRATEGY `partitioned('nosuchproperty')`"))
        .isInstanceOf(CommandSQLParsingException.class);

    assertThat(database.getSchema().existsBucket("fresh")).isFalse();
    assertThat(database.getSchema().getType("T").getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0");
  }

  /** A super type judged before the first item must be judged as the item will find the type: here without the link removed first. */
  @Test
  void aSuperTypeThatOnlyClashesWithALinkRemovedInFrontOfItIsLinked() {
    database.command("sql", "CREATE VERTEX TYPE A").close();
    database.command("sql", "CREATE PROPERTY A.p STRING").close();
    database.command("sql", "CREATE VERTEX TYPE B").close();
    database.command("sql", "CREATE PROPERTY B.p INTEGER").close();
    database.command("sql", "CREATE VERTEX TYPE T EXTENDS A").close();

    // B declares p with another type than the one T inherits from A
    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T CUSTOM k = 1, SUPERTYPE +B")).isInstanceOf(SchemaException.class);
    assertThat(database.getSchema().getType("T").getCustomKeys()).isEmpty();

    database.command("sql", "ALTER TYPE T CUSTOM k = 1, SUPERTYPE -A, +B").close();

    assertThat(database.getSchema().getType("T").getSuperTypes()).extracting(DocumentType::getName).containsExactly("B");
    assertThat(database.getSchema().getType("T").getCustomValue("k")).isEqualTo(1);
  }

  /** A bucket the type gives up in front of the item that takes it back is its own to take. */
  @Test
  void aBucketRemovedAndAddedAgainStaysWithTheType() {
    database.command("sql", "CREATE VERTEX TYPE T BUCKETS 2").close();

    database.command("sql", "ALTER TYPE T BUCKET -T_1, BUCKET +T_1").close();

    assertThat(database.getSchema().getType("T").getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0", "T_1");
  }

  /** A bucket and a super type taken back go where they were, not at the end: a partitioned strategy maps a key by the place. */
  @Test
  void aBucketAndASuperTypeRemovedInFrontOfARefusedItemGoBackWhereTheyWere() {
    database.command("sql", "CREATE VERTEX TYPE A").close();
    database.command("sql", "CREATE VERTEX TYPE B").close();
    database.command("sql", "CREATE VERTEX TYPE Other EXTENDS A").close();
    database.command("sql", "CREATE VERTEX TYPE T EXTENDS A, B BUCKETS 3").close();
    database.command("sql", "CREATE VERTEX TYPE Last EXTENDS A").close();
    database.command("sql", "CREATE PROPERTY T.id INTEGER").close();
    database.command("sql", "CREATE INDEX ON T (id) UNIQUE").close();
    database.command("sql", "ALTER TYPE T BUCKETSELECTIONSTRATEGY `partitioned('id')`").close();
    database.transaction(() -> {
      for (int i = 0; i < 20; i++)
        database.command("sql", "CREATE VERTEX T SET id = ?", i).close();
    });
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isFalse();

    assertThatThrownBy(() -> database.command("sql",
        "ALTER TYPE T BUCKET -T_0, SUPERTYPE -A, BUCKETSELECTIONSTRATEGY `partitioned('nosuchproperty')`"))
        .isInstanceOf(CommandSQLParsingException.class);

    final DocumentType t = database.getSchema().getType("T");
    assertThat(t.getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0", "T_1", "T_2");
    assertThat(t.getBuckets(true)).extracting(Bucket::getName).containsExactly("T_0", "T_1", "T_2");
    assertThat(t.getSuperTypes()).extracting(DocumentType::getName).containsExactly("A", "B");
    assertThat(database.getSchema().getType("A").getSubTypes()).extracting(DocumentType::getName).containsExactly("Other", "T", "Last");
    assertThat(database.getSchema().getType("A").getBuckets(true)).extracting(Bucket::getName)
        .containsExactly("A_0", "Other_0", "T_0", "T_1", "T_2", "Last_0");
    // The keys are still where the strategy looks for them, so the type asks for no repartition
    assertThat(t.isNeedsRepartition()).isFalse();
    assertThat(t.getBucketSelectionStrategy().getName()).isEqualTo("partitioned");
    for (int i = 0; i < 20; i++)
      assertThat(database.query("sql", "SELECT FROM T WHERE id = ?", i).stream().count()).isEqualTo(1);

    reopenDatabase();
    assertThat(database.getSchema().getType("T").getBuckets(false)).extracting(Bucket::getName).containsExactly("T_0", "T_1", "T_2");
    assertThat(database.getSchema().getType("T").getSuperTypes()).extracting(DocumentType::getName).containsExactly("A", "B");
  }
}
