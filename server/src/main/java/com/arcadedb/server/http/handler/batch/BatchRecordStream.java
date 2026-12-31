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
package com.arcadedb.server.http.handler.batch;

import java.io.IOException;

/**
 * Streaming iterator over batch records parsed from an InputStream.
 * Implementations reuse a single {@link BatchRecord} instance to minimize allocations.
 */
public interface BatchRecordStream extends AutoCloseable {

  /**
   * Returns true if there is another record available.
   */
  boolean hasNext() throws IOException;

  /**
   * Returns the current record. The returned object is reused across calls;
   * callers must extract needed data before calling {@link #hasNext()} again.
   */
  BatchRecord next();

  /**
   * Returns the current line number in the input (1-based), useful for error reporting.
   */
  int getLineNumber();

  /**
   * Physical lines consumed from the input so far, including the ones that carried no record. Together with
   * {@link #getLinesSkipped()} it lets the caller prove that every line it read became a record: a load that
   * quietly loses one is otherwise indistinguishable from a payload that never had it (issue #5618).
   */
  long getLinesRead();

  /**
   * Lines consumed that carried no record: blank lines, and for CSV the header and {@code ---} separator rows.
   * A well-formed load satisfies {@code getLinesRead() == vertices + edges + getLinesSkipped()}.
   */
  long getLinesSkipped();

  @Override
  void close() throws IOException;

  /** The records read before the current one are written: what was reserved for them can be given back. */
  default void releaseEarlierRecords() {
    // Nothing is reserved by default
  }
}
