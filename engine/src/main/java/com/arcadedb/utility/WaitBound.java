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
package com.arcadedb.utility;

import java.util.concurrent.locks.Lock;

/**
 * What ends a wait of the storage engine early: the deadline or the termination of the statement it waits for (issue #16310). The engine
 * knows only this; the statement and its deadline belong to the query layer, which implements it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public interface WaitBound {
  /** Throws when the work must stop. */
  void check();

  /** Sleeps up to {@code millis}, and throws like {@link #check()} as soon as the work must stop. */
  void sleep(long millis) throws InterruptedException;

  /** Takes {@code lock}, and throws like {@link #check()} without it when the work must stop first. */
  void lock(Lock lock);
}
