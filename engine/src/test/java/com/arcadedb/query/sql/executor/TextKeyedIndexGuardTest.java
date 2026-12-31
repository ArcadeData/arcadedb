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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An index counts as holding the text of its values only when a STRING key column belongs to a property that is not declared
 * STRING; the real strings of a BY ITEM or BY KEY column, and a declared STRING property, keep their own order.
 */
class TextKeyedIndexGuardTest extends TestHelper {

  @Test
  void anUndeclaredPropertyHoldsText() {
    database.transaction(() -> database.command("opencypher", "CREATE (:U {id: 1})"));
    database.command("opencypher", "CREATE INDEX uid FOR (n:U) ON (n.id)");
    assertThat(SelectExecutionPlanner.holdsTextOfNonTextProperty(index("uid"))).isTrue();
    assertThat(SelectExecutionPlanner.keysOrderOtherThanValues(index("uid"))).isTrue();
  }

  @Test
  void aDeclaredStringPropertyDoesNot() {
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.name STRING");
    database.command("sql", "CREATE INDEX sname ON S (name) NOTUNIQUE");
    assertThat(SelectExecutionPlanner.holdsTextOfNonTextProperty(index("sname"))).isFalse();
    assertThat(SelectExecutionPlanner.keysOrderOtherThanValues(index("sname"))).isFalse();
  }

  @Test
  void aByItemIndexOnAListOfStringsDoesNot() {
    database.command("sql", "CREATE DOCUMENT TYPE L");
    database.command("sql", "CREATE PROPERTY L.tags LIST OF STRING");
    database.command("sql", "CREATE INDEX ltags ON L (tags BY ITEM) NOTUNIQUE");
    assertThat(SelectExecutionPlanner.holdsTextOfNonTextProperty(index("ltags"))).isFalse();
  }

  @Test
  void aByKeyIndexOnAMapDoesNot() {
    database.command("sql", "CREATE DOCUMENT TYPE M");
    database.command("sql", "CREATE PROPERTY M.attrs MAP");
    database.command("sql", "CREATE INDEX mattrs ON M (attrs BY KEY) NOTUNIQUE");
    assertThat(SelectExecutionPlanner.holdsTextOfNonTextProperty(index("mattrs"))).isFalse();
  }

  @Test
  void aBucketIndexOfAnUndeclaredPropertyHoldsText() {
    database.transaction(() -> database.command("opencypher", "CREATE (:B {id: 1})"));
    database.command("opencypher", "CREATE INDEX bid FOR (n:B) ON (n.id)");
    final TypeIndex typeIndex = (TypeIndex) index("bid");
    assertThat(typeIndex.getIndexesOnBuckets()).isNotEmpty();
    for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
      assertThat(SelectExecutionPlanner.holdsTextOfNonTextProperty(bucketIndex)).isTrue();
  }

  @Test
  void aNestedPathIndexKeysTheTextOfItsValues() {
    // THE KEY TYPE OF A NESTED PATH IS ALWAYS STRING, WHATEVER THE NESTED VALUES ARE: ONLY THE SCAN ANSWERS A RANGE ON IT
    database.getSchema().createDocumentType("N").createProperty("obj", Type.MAP);
    final TypeIndex nested = database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "N", "obj.age");
    assertThat(nested.getKeyTypes()).containsExactly(Type.STRING);
    assertThat(SelectExecutionPlanner.holdsTextOfNonTextProperty(nested)).isTrue();
  }

  private Index index(final String name) {
    return database.getSchema().getIndexByName(name);
  }
}
