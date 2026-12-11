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
import com.arcadedb.exception.SchemaException;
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
}
