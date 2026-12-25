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
package com.arcadedb.index.vector;

import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Issue #13597: an INT8 {@code LSM_VECTOR} index formed the range of a vector in float, so a vector whose finite
 * components span more than {@link Float#MAX_VALUE} was stored as the code of its minimum throughout, and read back
 * with NaN and infinite components.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue13597Int8RangeOverflowTest extends TestHelper {
  private static final int DIMENSIONS = 3;

  @Test
  void aVectorSpanningMoreThanTheFloatRangeIsStoredAndReadBackFaithfully() {
    final float[] wide = { -3e38f, 0f, 3e38f };
    // a finite float range, whose top code the float reconstruction rounded to infinity
    final float[] nearTheMaximum = { 3e33f, 1e38f, Float.MAX_VALUE };
    final float[] ordinary = { 0.1f, 0.5f, 0.9f };

    final RID[] rids = new RID[3];
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType("Doc");
      type.createProperty("embedding", Type.ARRAY_OF_FLOATS);
      database.getSchema()
          .buildTypeIndex("Doc", new String[] { "embedding" })
          .withLSMVectorType()
          .withDimensions(DIMENSIONS)
          .withSimilarity("EUCLIDEAN")
          .withQuantization(VectorQuantizationType.INT8)
          .create();

      int i = 0;
      for (final float[] vector : new float[][] { wide, nearTheMaximum, ordinary }) {
        final MutableDocument doc = database.newDocument("Doc");
        doc.set("embedding", vector);
        doc.save();
        rids[i++] = doc.getIdentity();
      }
    });

    final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("Doc[embedding]"))
        .getIndexesOnBuckets()[0];

    database.transaction(() -> {
      assertStoredFaithfully(index, rids[0], wide);
      assertStoredFaithfully(index, rids[1], nearTheMaximum);
      assertStoredFaithfully(index, rids[2], ordinary);

      // the three components of the wide vector are three different codes, not the minimum's three times
      final float[] stored = readStored(index, rids[0]);
      assertThat(stored[0]).isLessThan(stored[1]);
      assertThat(stored[1]).isLessThan(stored[2]);
    });
  }

  private static void assertStoredFaithfully(final LSMVectorIndex index, final RID rid, final float[] original) {
    final float[] stored = readStored(index, rid);
    float min = original[0];
    float max = original[0];
    for (final float v : original) {
      min = Math.min(min, v);
      max = Math.max(max, v);
    }
    // half a quantization step is what INT8 loses by design; a little more leaves room for the float rounding
    final double tolerance = ((double) max - min) / 255.0 * 0.51;
    for (int d = 0; d < original.length; d++) {
      assertThat(Float.isFinite(stored[d])).as("component %d of %s is %s", d, rid, stored[d]).isTrue();
      assertThat((double) stored[d]).as("component %d of %s", d, rid).isCloseTo(original[d], within(tolerance));
    }
  }

  private static float[] readStored(final LSMVectorIndex index, final RID rid) {
    final int[] vectorIds = index.getVectorIndex().getVectorIdsForRid(rid);
    assertThat(vectorIds).as("vector ids of %s", rid).hasSize(1);
    final float[] stored = index.readPersistedVectorArray(vectorIds[0]);
    assertThat(stored).as("stored vector of %s", rid).isNotNull().hasSize(DIMENSIONS);
    return stored;
  }
}
