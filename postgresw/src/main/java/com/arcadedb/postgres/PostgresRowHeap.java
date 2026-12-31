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
package com.arcadedb.postgres;

import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.serializer.JsonEncodingBudget;

/**
 * The size of the row being encoded for the client, taken while its values are built and before each is appended, so a row that
 * does not fit is refused with an error before the memory of the whole row is taken.
 * <p>
 * A list, a map, a record or a path is counted while it is walked ({@link #value}, {@link #text}, {@link #json()}). Its
 * size is charged to the heap of the
 * connection; when the query heap budget is disabled the fixed limit of {@link JsonEncodingBudget#MAX_TEXT_LENGTH} characters
 * applies to each value. What is appended to the row ({@link #written}) is charged {@link #COPIES} times, and is limited to
 * {@link #MAX_ROW_LENGTH} in every case.
 * <p>
 * A scalar costs an addition and two comparisons. Not thread-safe.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class PostgresRowHeap implements AutoCloseable {
  /**
   * The longest row sent, in characters of its texts and bytes of its binary values: a message and the buffers it is built in are
   * sized by an int, and a character takes up to 3 bytes.
   */
  static final long MAX_ROW_LENGTH  = 512L * 1024 * 1024;
  /** The most a nested value may take while it is built, whatever the budget: it becomes one text. */
  static final long MAX_VALUE_BYTES = Integer.MAX_VALUE;
  /** The copies of a value held at once while its row goes out: its text, its bytes, the row and the message. */
  static final int  COPIES          = 4;

  // null when nothing accounts the row: the budget is disabled
  private final PostgresSessionHeap.Charge charge;
  private final JsonEncodingBudget         json;
  private       long                       rowLength;
  private       long                       valueBytes;
  // how many nested values are open: only the outermost is a value of its own
  private       int                        open;

  /**
   * @param session the heap of the connection the row is sent to, or {@code null} to apply the fixed limits only
   */
  PostgresRowHeap(final PostgresSessionHeap session) {
    this.charge = session != null && QueryHeapBudget.isEnabled() ? session.newCharge("Postgres row") : null;
    this.json = new JsonEncodingBudget(charge != null ? this::nested : null, null);
  }

  /** A nested value is about to be walked. */
  void beginValue() {
    if (open++ == 0) {
      valueBytes = 0L;
      json.beginValue();
    }
  }

  /** The nested value was built: it can be turned into its text. */
  void endValue() {
    if (--open == 0)
      json.end();
  }

  /** One element of the nested value: a scalar whole, a container without what it holds. */
  void value(final Object element) {
    json.value(element);
  }

  /** One element of the nested value written as a text of {@code length} characters. */
  void text(final long length) {
    json.text(length);
  }

  /** What the JSON serializer counts the part of the nested value it writes against. */
  JsonEncodingBudget json() {
    return json;
  }

  /** {@code length} characters or bytes are about to be appended to the row. */
  void written(final long length) {
    rowLength += length;
    if (rowLength > MAX_ROW_LENGTH)
      throw rowTooLarge();
    if (charge != null)
      charge.add(length * COPIES);
  }

  /** The row was sent. */
  void endRow() {
    rowLength = 0L;
    open = 0;
    if (charge != null)
      charge.clear();
  }

  static HeapLimitExceededException rowTooLarge() {
    return new HeapLimitExceededException("The row would be longer than " + MAX_ROW_LENGTH
        + " characters, the most the Postgres wire protocol sends; return fewer columns, or a part of the values");
  }

  @Override
  public void close() {
    endRow();
  }

  private void nested(final long bytes) {
    valueBytes += bytes;
    if (valueBytes > MAX_VALUE_BYTES)
      throw new HeapLimitExceededException("The value would take more than " + MAX_VALUE_BYTES
          + " bytes to encode; return a part of the value, or fewer nested elements");
    charge.add(bytes);
  }
}
