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
package com.arcadedb.integration.exporter.format;

import com.arcadedb.database.RID;

import java.util.Arrays;
import java.util.BitSet;

/**
 * The vertices an export has written, as one bit per record position of each bucket. The export walks the vertices and then the
 * edges, and a database that is being written to in between holds edges whose vertex the first walk did not see: written, such an
 * edge is a line of the file that names a vertex the file does not hold, and the importer refuses it. A bit per position keeps the
 * answer exact for any number of vertices at an eighth of a byte each, where a set of RIDs would cost tens of bytes each.
 * <p>
 * The positions of a bucket are cut into chunks of {@value #CHUNK_SIZE} so that a position past the range of an {@code int} needs
 * no special case, and a chunk is allocated only when a vertex lands in it.
 */
final class ExportedVertices {
  private static final int CHUNK_BITS = 24;
  static final         int CHUNK_SIZE = 1 << CHUNK_BITS;

  private BitSet[][] byBucket = new BitSet[0][];

  void add(final RID vertex) {
    final int bucket = vertex.getBucketId();
    if (bucket >= byBucket.length)
      byBucket = Arrays.copyOf(byBucket, Math.max(bucket + 1, byBucket.length * 2));

    final int chunk = (int) (vertex.getPosition() >>> CHUNK_BITS);
    BitSet[] chunks = byBucket[bucket];
    if (chunks == null)
      chunks = byBucket[bucket] = new BitSet[Math.max(4, chunk + 1)];
    else if (chunk >= chunks.length)
      chunks = byBucket[bucket] = Arrays.copyOf(chunks, Math.max(chunk + 1, chunks.length * 2));

    BitSet bits = chunks[chunk];
    if (bits == null)
      bits = chunks[chunk] = new BitSet();
    bits.set((int) (vertex.getPosition() & (CHUNK_SIZE - 1)));
  }

  boolean contains(final RID vertex) {
    final int bucket = vertex.getBucketId();
    if (bucket < 0 || bucket >= byBucket.length || byBucket[bucket] == null)
      return false;

    final BitSet[] chunks = byBucket[bucket];
    final int chunk = (int) (vertex.getPosition() >>> CHUNK_BITS);
    return chunk < chunks.length && chunks[chunk] != null && chunks[chunk].get((int) (vertex.getPosition() & (CHUNK_SIZE - 1)));
  }
}
