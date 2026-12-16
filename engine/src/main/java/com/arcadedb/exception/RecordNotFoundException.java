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
package com.arcadedb.exception;

import com.arcadedb.database.RID;

public class RecordNotFoundException extends ArcadeDBException {
  private final RID     rid;
  private final boolean hiddenByReadRule;

  public RecordNotFoundException(final String s, final RID rid) {
    super(s);
    this.rid = rid;
    this.hiddenByReadRule = false;
  }

  private RecordNotFoundException(final RID rid, final String s) {
    // a record a read rule hides is skipped by every walk of the graph and of an index: no stack trace is worth filling in for it
    super(s, false);
    this.rid = rid;
    this.hiddenByReadRule = true;
  }

  /**
   * The record exists but a fine-grained read rule hides it from the current user. It is the same class with the same message as a
   * missing record on purpose: the two must not be told apart by anything that crosses a wire (class name, message). Only the
   * engine's own walks read the flag, to skip such a record instead of treating it as a dangling entry or a concurrent delete.
   */
  public static RecordNotFoundException hiddenByReadRule(final RID rid) {
    return new RecordNotFoundException(rid, "Record " + rid + " not found");
  }

  /** Whether a read rule, rather than absence, made this record unreadable: for engine-internal walks only, never serialize it. */
  public boolean isHiddenByReadRule() {
    return hiddenByReadRule;
  }

  public RecordNotFoundException(final String s, final RID rid, final Exception e) {
    super(s, e);
    this.rid = rid;
    this.hiddenByReadRule = false;
  }

  public RID getRID() {
    return rid;
  }
}
