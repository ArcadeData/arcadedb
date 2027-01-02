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
import com.arcadedb.database.RID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ResultInternal#mayHoldUnloadedValues()} spares a consumer the walk over the names of a row, so it must answer true for every
 * row whose values that walk would load: a row it misses is charged to the query heap budget without what it refers to.
 */
class ResultInternalMayHoldUnloadedValuesTest extends TestHelper {
  private RID rid;

  @BeforeEach
  void createRecord() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("Row");
      rid = database.newDocument("Row").set("a", 1).save().getIdentity();
    });
  }

  @Test
  void aRowOfPlainValuesHasNothingToLoad() {
    final ResultInternal row = new ResultInternal();
    assertThat(row.mayHoldUnloadedValues()).isFalse();

    row.setProperty("id", 1L);
    row.setProperty("name", "user");
    row.setProperty("nothing", null);
    row.setProperty("list", List.of(1, 2));
    row.setProperty("map", Map.of("k", "v"));
    row.setProperty("rid", rid);
    assertThat(row.mayHoldUnloadedValues()).isFalse();
  }

  @Test
  void aRecordCountsUntilItsContentIsLoaded() {
    database.transaction(() -> {
      final ResultInternal row = new ResultInternal();
      row.setProperty("id", 1L);
      row.setProperty("record", rid.asDocument(false));
      assertThat(row.mayHoldUnloadedValues()).isTrue();

      row.setProperty("record", rid.asDocument(true));
      assertThat(row.mayHoldUnloadedValues()).isFalse();
    });
  }

  @Test
  void aMultiValueProducedAsItIsWalkedCounts() {
    final List<Integer> values = Arrays.asList(1, 2);

    final ResultInternal iterator = new ResultInternal();
    iterator.setProperty("values", values.iterator());
    assertThat(iterator.mayHoldUnloadedValues()).isTrue();

    final Iterable<Integer> lazy = values::iterator;
    final ResultInternal iterable = new ResultInternal();
    iterable.setProperty("values", lazy);
    assertThat(iterable.mayHoldUnloadedValues()).isTrue();
  }

  @Test
  void aSubclassAlwaysCounts() {
    final ResultInternal row = new ResultInternal() {
      @Override
      public <T> T getProperty(final String name) {
        final Iterator<Integer> values = List.of(1).iterator();
        return (T) values;
      }
    };
    assertThat(row.mayHoldUnloadedValues()).isTrue();
  }
}
