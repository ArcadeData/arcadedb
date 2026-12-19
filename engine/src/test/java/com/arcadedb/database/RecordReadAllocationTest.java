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
package com.arcadedb.database;

import com.arcadedb.graph.ImmutableVertex;
import com.arcadedb.graph.Vertex;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The read of a record allocated two buffers and two record ids it did not need (#14033).
 * <p>
 * A record read hands out a view of the page it lives in: the view is a {@link Binary} over a slice of the page's buffer,
 * and the slice was built by duplicating the buffer and slicing the duplicate - two {@link ByteBuffer}s where one says the
 * same thing. A vertex record then built the record id of each of its two edge lists, and threw away the one of a list
 * the vertex does not have.
 * <p>
 * The allocation checks never pin an absolute byte count, which depends on the JVM's object layout: each one compares two
 * shapes measured the same way in the same JVM, and the margin is smaller than the smallest object the fix removes.
 */
class RecordReadAllocationTest {

  private static final int WARMUP_ROUNDS   = 2_000;
  private static final int MEASURED_ROUNDS = 20_000;
  // NO RID AND NO BYTE BUFFER FITS IN 16 BYTES, WHATEVER THE HEADER AND OOP LAYOUT
  private static final int SMALLEST_REMOVED_OBJECT = 16;

  @Test
  void aViewOfABufferAllocatesOneBufferNotTwo() {
    final ByteBuffer page = ByteBuffer.wrap(new byte[4096]);
    final Binary binary = new Binary(page);

    // THE REFERENCE IS THE COST OF A BINARY OVER ONE BUFFER; THE OLD DUPLICATE + SLICE COST ONE MORE BUFFER ON TOP OF IT
    final double oneBuffer = bytesPerCall(() -> new Binary(page.slice(64, 128)));
    final double view = bytesPerCall(() -> binary.slice(64, 128));
    final double viewFromPosition = bytesPerCall(() -> binary.slice(64));
    final double wholeView = bytesPerCall(binary::slice);

    assertThat(view).as("bytes of slice(position, length) against a Binary over one buffer (%s)", oneBuffer)
        .isLessThan(oneBuffer + SMALLEST_REMOVED_OBJECT);
    assertThat(viewFromPosition).as("bytes of slice(position) against a Binary over one buffer (%s)", oneBuffer)
        .isLessThan(oneBuffer + SMALLEST_REMOVED_OBJECT);
    assertThat(wholeView).as("bytes of slice() against a Binary over one buffer (%s)", oneBuffer)
        .isLessThan(oneBuffer + SMALLEST_REMOVED_OBJECT);
  }

  @Test
  void aViewHoldsTheBytesAskedForAndLeavesTheSharedBufferAlone() {
    final byte[] content = new byte[64];
    for (int i = 0; i < content.length; i++)
      content[i] = (byte) i;
    final Binary binary = new Binary(ByteBuffer.wrap(content));
    // A READER OF THE SHARED BUFFER LEFT ITS POSITION SOMEWHERE ELSE: NO VIEW MAY DEPEND ON IT OR MOVE IT (#1509)
    binary.position(33);

    final Binary whole = binary.slice();
    assertThat(whole.size()).isEqualTo(64);
    assertThat(whole.getByteBuffer().position()).isZero();
    for (int i = 0; i < 64; i++)
      assertThat(whole.getByte(i)).isEqualTo((byte) i);

    final Binary tail = binary.slice(10);
    assertThat(tail.size()).isEqualTo(54);
    assertThat(tail.getByteBuffer().position()).isZero();
    for (int i = 0; i < 54; i++)
      assertThat(tail.getByte(i)).isEqualTo((byte) (i + 10));

    final Binary window = binary.slice(20, 5);
    assertThat(window.size()).isEqualTo(5);
    assertThat(window.getByteBuffer().position()).isZero();
    assertThat(window.getByteBuffer().limit()).isEqualTo(5);
    for (int i = 0; i < 5; i++)
      assertThat(window.getByte(i)).isEqualTo((byte) (i + 20));

    // THE VIEWS SHARE THE BYTES, NOT THE POSITION
    window.getByteBuffer().get();
    assertThat(binary.position()).isEqualTo(33);
    assertThat(binary.getByteBuffer().limit()).isEqualTo(64);

    assertThat(binary.slice(64).size()).isZero();
    assertThat(binary.slice(64, 0).size()).isZero();
  }

  @Test
  void aViewOutsideTheBufferIsRefused() {
    final Binary binary = new Binary(ByteBuffer.wrap(new byte[64]));

    assertThatThrownBy(() -> binary.slice(-1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> binary.slice(65)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> binary.slice(60, 5)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("length=5");
    assertThatThrownBy(() -> binary.slice(65, 0)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> binary.slice(-1, 1)).isInstanceOf(IllegalArgumentException.class);
    // THE MESSAGE CARRIES THE LENGTH: THE POSITION ALONE IS VALID
    assertThatThrownBy(() -> binary.slice(0, -1)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("length=-1");
    // POSITION + LENGTH OVERFLOWS AN INT: STILL THE SAME REFUSAL, NOT AN INDEX OUT OF BOUNDS FROM THE JDK
    assertThatThrownBy(() -> binary.slice(10, Integer.MAX_VALUE)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void aVertexReadsItsEdgeListHeadsAsBefore() {
    final ImmutableVertex noEdges = new ImmutableVertex(null, null, null, vertexPrefix(-1, -1L, -1, -1L));
    assertThat(noEdges.peekOutEdgesHeadChunk()).isNull();
    assertThat(noEdges.peekInEdgesHeadChunk()).isNull();

    final ImmutableVertex outOnly = new ImmutableVertex(null, null, null, vertexPrefix(3, 7L, -1, -1L));
    assertThat(outOnly.peekOutEdgesHeadChunk()).isEqualTo(new RID(3, 7L));
    assertThat(outOnly.peekInEdgesHeadChunk()).isNull();

    final ImmutableVertex inOnly = new ImmutableVertex(null, null, null, vertexPrefix(-1, -1L, 4, 9L));
    assertThat(inOnly.peekOutEdgesHeadChunk()).isNull();
    assertThat(inOnly.peekInEdgesHeadChunk()).isEqualTo(new RID(4, 9L));

    final ImmutableVertex both = new ImmutableVertex(null, null, null, vertexPrefix(3, 7L, 4, 9L));
    assertThat(both.peekOutEdgesHeadChunk()).isEqualTo(new RID(3, 7L));
    assertThat(both.peekInEdgesHeadChunk()).isEqualTo(new RID(4, 9L));
  }

  @Test
  void aVertexWithNoEdgeListsBuildsNoRecordIdForThem() {
    final Binary withEdges = vertexPrefix(3, 7L, 4, 9L);
    final Binary withoutEdges = vertexPrefix(-1, -1L, -1, -1L);

    final double bytesWithEdges = bytesPerCall(() -> new ImmutableVertex(null, null, null, withEdges));
    final double bytesWithoutEdges = bytesPerCall(() -> new ImmutableVertex(null, null, null, withoutEdges));

    // THE TWO SHAPES DIFFER ONLY IN THE TWO RECORD IDS OF THE EDGE LISTS: A VERTEX WITHOUT THEM MUST NOT PAY FOR THEM
    assertThat(bytesWithEdges - bytesWithoutEdges)
        .as("bytes a vertex with both edge lists (%s) costs more than one without (%s)", bytesWithEdges, bytesWithoutEdges)
        .isGreaterThanOrEqualTo(2.0 * SMALLEST_REMOVED_OBJECT);
  }

  private static Binary vertexPrefix(final int outBucket, final long outPosition, final int inBucket, final long inPosition) {
    final ByteBuffer buffer = ByteBuffer.allocate(Binary.BYTE_SERIALIZED_SIZE + 2 * (Binary.INT_SERIALIZED_SIZE
        + Binary.LONG_SERIALIZED_SIZE));
    buffer.put(Vertex.RECORD_TYPE).putInt(outBucket).putLong(outPosition).putInt(inBucket).putLong(inPosition);
    buffer.flip();
    return new Binary(buffer);
  }

  /**
   * The bytes one call allocates on this thread. The results are kept, so the JIT cannot replace the allocations with
   * values. The counter is a HotSpot extension a JVM may report as unsupported or disabled (-1): a delta of two such samples
   * is 0, which would pass for the wrong reason, so the test is skipped instead.
   */
  private static double bytesPerCall(final Supplier<Object> call) {
    assumeTrue(ManagementFactory.getThreadMXBean() instanceof ThreadMXBean, "the extended thread bean is not available");
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assumeTrue(threads.isThreadAllocatedMemorySupported(), "thread allocation measurement is not supported");
    final boolean wasEnabled = threads.isThreadAllocatedMemoryEnabled();
    if (!wasEnabled)
      threads.setThreadAllocatedMemoryEnabled(true);
    try {
      final Object[] kept = new Object[MEASURED_ROUNDS];
      for (int i = 0; i < WARMUP_ROUNDS; i++)
        kept[i] = call.get();

      final long before = threads.getCurrentThreadAllocatedBytes();
      assumeTrue(before >= 0L, "thread allocation measurement is disabled");
      for (int i = 0; i < MEASURED_ROUNDS; i++)
        kept[i] = call.get();
      final long after = threads.getCurrentThreadAllocatedBytes();

      assertThat(kept[MEASURED_ROUNDS - 1]).isNotNull();
      assertThat(after).as("allocated bytes after the calls").isGreaterThan(before);
      return (after - before) / (double) MEASURED_ROUNDS;
    } finally {
      if (!wasEnabled)
        threads.setThreadAllocatedMemoryEnabled(false);
    }
  }
}
