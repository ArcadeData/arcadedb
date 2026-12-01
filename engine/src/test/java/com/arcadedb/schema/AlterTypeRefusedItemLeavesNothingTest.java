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
import com.arcadedb.exception.SchemaException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code ALTER TYPE} with several items applies them in the order written. An item naming a super type or a bucket that does not
 * exist was refused after the items in front of it had changed the type: {@code ALTER TYPE T NAME Z, SUPERTYPE +Missing} renamed the
 * type (and its buckets and files) and then failed.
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
}
