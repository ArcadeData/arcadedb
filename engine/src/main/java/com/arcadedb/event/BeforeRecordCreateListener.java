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
package com.arcadedb.event;

import com.arcadedb.database.Record;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

/**
 * Listener to receive events before a new record (documents, vertices and edges) is created.
 * <p>
 * NOTE: the callback is invoked synchronously. For this reason the execution should be as fast as possible. Even with a fast implementation, using this
 * callback may cause a sensible slowdown of creation operations.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 **/
@ExcludeFromJacocoGeneratedReport
public interface BeforeRecordCreateListener {
  /**
   * Callback invoked right before a new record (documents, vertices and edges) has been saved.
   * <p>
   * What the callback writes into the record is saved with it. On an edge that includes its endpoints: setting {@code @out} or
   * {@code @in} names another vertex for the edge, which is then linked to the vertices its record is saved with, whatever way
   * it is created. The vertex named must exist, as the one the creation asked for: otherwise the creation is refused and nothing
   * is stored.
   *
   * @return true if the record must be saved, otherwise false to prevent the record to be created.
   */
  boolean onBeforeCreate(Record record);
}
