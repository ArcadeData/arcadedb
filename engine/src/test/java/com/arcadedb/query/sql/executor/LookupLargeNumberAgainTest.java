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
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeIndexBuilder;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16338: the entries of a key a commit overlapped are read again, and one text of the index can be the key of a DOUBLE, of another
 * LONG and of the string that spells it. What is read again is held to the same values as the first read.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class LookupLargeNumberAgainTest extends TestHelper {
  private static final long   TWO_60 = 1L << 60;
  private static final String TEXT   = "1152921504606847000";

  @Test
  void aKeyReadAgainAnswersWhatItsSeeksLookUp() {
    database.getSchema().createDocumentType("L");
    final TypeIndexBuilder builder = database.getSchema().buildTypeIndex("L", new String[] { "k" });
    builder.withDefaultKeyTypesForUndeclaredProperties(new Type[] { Type.STRING });
    builder.withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).create();
    final RID[] rids = new RID[3];
    database.transaction(() -> {
      int i = 0;
      for (final Object value : new Object[] { (double) TWO_60, Long.parseLong(TEXT), TEXT })
        rids[i++] = database.newDocument("L").set("k", value).save().getIdentity();
    });
    assertThat(readAgain(List.of(TWO_60, 5))).containsExactlyInAnyOrder(rids[0]);
    // the string reads every entry of its key, as it does in the first read
    assertThat(readAgain(List.of(TWO_60, TEXT))).containsExactlyInAnyOrder(rids);
    assertThat(readAgain(List.of(TWO_60, "other"))).containsExactlyInAnyOrder(rids[0]);
  }

  private List<RID> readAgain(final List<Object> values) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM L WHERE k IN :v", Map.of("v", values))) {
      final List<RID> rows = new ArrayList<>();
      while (rs.hasNext())
        rows.add(rs.next().getIdentity().orElseThrow());
      final FetchFromIndexStep step = (FetchFromIndexStep) rs.getExecutionPlan().orElseThrow().getSteps().stream()
          .filter(s -> s instanceof FetchFromIndexStep).findFirst().orElseThrow();
      final List<RID> again = step.lookupKeyAgain(new Object[] { TEXT }, WorkGuard.forCommandDeadline(new BasicCommandContext()));
      assertThat(again).containsExactlyInAnyOrderElementsOf(rows);
      return again;
    }
  }
}
