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

import com.arcadedb.graph.MutableVertex;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The read of a record allocated two buffers and two record ids it did not need.
 * <p>
 * A record read hands out a view of the page it lives in: the view is a {@link Binary} over a slice of the page's buffer,
 * and the slice was built by duplicating the buffer and slicing the duplicate - two {@link ByteBuffer}s where one says the
 * same thing. A vertex record then builds the record id of each of its two edge lists, and throws away the one of a list
 * the vertex does not have: the id is built first, and the bucket id it carries is what says whether the list exists.
 * <p>
 * The cost is measured in the bytes the thread allocates, not in time: the allocations are a fixed size each, so the bytes
 * per read say what a clock cannot say without one, and they do not move with the load of the machine.
 */
class RecordReadAllocationTest {

  private static final int WARMUP_ROUNDS = 20;
  private static final int MEASURED_ROUNDS = 20_000;

  /**
   * The bytes one view of a buffer costs: one buffer, not two.
   */
  @Test
  void aViewOfABufferAllocatesOneBuffer() {
    assumeTrue(allocatedBytesAreAvailable());

    final byte[] content = new byte[4096];
    final Binary binary = new Binary(ByteBuffer.wrap(content));

    // THE VIEWS ARE KEPT, SO THE JIT CANNOT REPLACE THE ALLOCATIONS WITH VALUES
    final Binary[] views = new Binary[MEASURED_ROUNDS];
    for (int i = 0; i < WARMUP_ROUNDS; i++)
      views[i] = binary.slice(64, 128);

    final long before = allocatedBytes();
    for (int i = 0; i < MEASURED_ROUNDS; i++)
      views[i] = binary.slice(64, 128);
    final long after = allocatedBytes();

    assertThat(views[MEASURED_ROUNDS - 1].size()).isEqualTo(128);

    final double bytesPerView = (after - before) / (double) MEASURED_ROUNDS;
    assertThat(bytesPerView).as("bytes allocated by one view of a buffer").isLessThan(120);
  }

  /**
   * A view of a buffer outside it is refused, as it was when the slice was built by duplicating the buffer.
   */
  @Test
  void aViewOutsideTheBufferIsRefused() {
    final byte[] content = new byte[64];
    final Binary binary = new Binary(ByteBuffer.wrap(content));

    assertThatThrownBy(() -> binary.slice(-1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> binary.slice(65)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> binary.slice(60, 5)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> binary.slice(0, -1)).isInstanceOf(IllegalArgumentException.class);

    // THE VALID ONES STILL ANSWER A VIEW OF WHAT WAS ASKED FOR
    assertThat(binary.slice(10).size()).isEqualTo(54);
    assertThat(binary.slice(10, 5).size()).isEqualTo(5);
    assertThat(binary.slice().size()).isEqualTo(64);
  }

  /**
   * The bytes one read of a record of a type with no edges costs: the record id of an edge list the vertex does not have
   * is not built.
   */
  @Test
  void aRecordOfATypeWithNoEdgesCostsNoRecordIdForItsEdgeLists() {
    assumeTrue(allocatedBytesAreAvailable());

    final String path = "./target/databases/" + getClass().getSimpleName();
    final DatabaseFactory factory = new DatabaseFactory(path);
    if (factory.exists())
      factory.open().drop();

    try (final Database database = factory.create()) {
      database.command("sql", "CREATE VERTEX TYPE NoEdges").close();
      database.command("sql", "CREATE PROPERTY NoEdges.name STRING").close();

      database.begin();
      for (int i = 0; i < 100; i++) {
        final MutableVertex vertex = database.newVertex("NoEdges");
        vertex.set("name", "v" + i);
        vertex.save();
      }
      database.commit();

      // THE FIRST READS WARM THE PAGE CACHE AND THE JIT UP
      for (int i = 0; i < WARMUP_ROUNDS; i++)
        readAll(database);

      final long before = allocatedBytes();
      long records = 0;
      for (int i = 0; i < 20; i++)
        records += readAll(database);
      final long after = allocatedBytes();

      assertThat(records).isEqualTo(2_000L);
      final double bytesPerRecord = (after - before) / (double) records;
      assertThat(bytesPerRecord).as("bytes allocated by the read of one record").isLessThan(640);
    } finally {
      if (factory.exists())
        factory.open().drop();
    }
  }

  private static long readAll(final Database database) {
    final long[] records = new long[1];
    database.begin();
    database.scanType("NoEdges", true, record -> {
      final ImmutableDocument document = (ImmutableDocument) record;
      for (final String property : document.getPropertyNames())
        document.get(property);
      records[0]++;
      return true;
    });
    database.commit();
    return records[0];
  }

  private static boolean allocatedBytesAreAvailable() {
    return ManagementFactory.getThreadMXBean() instanceof ThreadMXBean;
  }

  private static long allocatedBytes() {
    return ((ThreadMXBean) ManagementFactory.getThreadMXBean()).getCurrentThreadAllocatedBytes();
  }
}
