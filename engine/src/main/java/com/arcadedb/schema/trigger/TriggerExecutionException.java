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
package com.arcadedb.schema.trigger;

import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.ErrorCategory;

import java.util.logging.Level;

/**
 * Exception thrown when a trigger execution fails.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class TriggerExecutionException extends ArcadeDBException {

  public TriggerExecutionException(final String message) {
    super(message);
  }

  public TriggerExecutionException(final String message, final Throwable cause) {
    super(message, cause);
  }

  /**
   * The level a trigger logs its failure at: {@link Level#SEVERE} for a server fault only. A failure of the caller's own body - a
   * statement on a type that does not exist, a value that does not convert, a script refusing the write by throwing - is
   * answered to the caller as such, so a stack trace at SEVERE for it filled the log with what is not a fault of the server.
   */
  static Level logLevelOf(final Throwable failure) {
    return ErrorCategory.of(failure) == ErrorCategory.SERVER ? Level.SEVERE : Level.FINE;
  }
}
