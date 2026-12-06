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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code Index.remove(keys)} removes the key: what the transaction put under it as well as what was committed, and the key is free
 * for a put of the same transaction on a unique index. The pending changes used to be paired by RID, which a key-wide removal does
 * not have: the puts of the transaction were committed after it, and a unique key it removed was refused as a duplicate.
 */
class ManualIndexRemoveByKeyInTransactionTest extends TestHelper {
  private static final Object[] KEY = { 19 };

  private final RID[] rids = new RID[3];

  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("Doc");
    database.transaction(() -> {
      for (int i = 0; i < rids.length; i++)
        rids[i] = database.newDocument("Doc").set("i", i).save().getIdentity();
    });
  }

  private Index index(final boolean unique) {
    return database.getSchema().buildManualIndex("ix", new Type[] { Type.INTEGER }).withType(Schema.INDEX_TYPE.LSM_TREE)
        .withUnique(unique).create();
  }

  private Set<RID> entries(final Index index) {
    final Set<RID> result = new HashSet<>();
    final IndexCursor cursor = index.get(KEY);
    while (cursor.hasNext())
      result.add(cursor.next().getIdentity());
    return result;
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aKeyPutAndRemovedInOneTransactionIsGone(final boolean unique) {
    final Index index = index(unique);
    database.begin();
    index.put(KEY, new RID[] { rids[0] });
    index.remove(KEY);
    assertThat(entries(index)).as("in the transaction").isEmpty();
    database.commit();
    assertThat(entries(index)).as("committed").isEmpty();
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aCommittedKeyRemovedAndPutAgainHoldsTheNewEntry(final boolean unique) {
    final Index index = index(unique);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    index.remove(KEY);
    index.put(KEY, new RID[] { rids[1] });
    assertThat(entries(index)).as("in the transaction").containsExactly(rids[1]);
    database.commit();
    assertThat(entries(index)).as("committed").containsExactly(rids[1]);
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aKeyPutRemovedAndPutAgainHoldsTheLastEntry(final boolean unique) {
    final Index index = index(unique);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    index.put(KEY, new RID[] { rids[1] });
    index.remove(KEY);
    index.put(KEY, new RID[] { rids[2] });
    database.commit();
    assertThat(entries(index)).containsExactly(rids[2]);
  }

  @Test
  void everyEntryOfANonUniqueKeyPutInTheTransactionIsTakenBack() {
    final Index index = index(false);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    index.put(KEY, new RID[] { rids[1] });
    index.put(KEY, new RID[] { rids[2] });
    index.remove(KEY);
    database.commit();
    assertThat(entries(index)).isEmpty();
  }
}
