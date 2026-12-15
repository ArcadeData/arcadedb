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

/**
 * A record that exists but that the current user may not read (a fine-grained read privilege hides it). It is a
 * {@link RecordNotFoundException} on purpose: to the caller the record does not exist, and every walk or scan that skips a missing
 * record skips this one. The subclass lets a graph lookup tell it from a record deleted by a concurrent transaction, which must not
 * turn into a retryable conflict.
 */
public class RecordNotReadableException extends RecordNotFoundException {
  public RecordNotReadableException(final String s, final RID rid) {
    super(s, rid);
  }
}
