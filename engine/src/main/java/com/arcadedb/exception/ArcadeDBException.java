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

public class ArcadeDBException extends RuntimeException {

  public ArcadeDBException(final String message) {
    super(message);
  }

  public ArcadeDBException(final String message, final Throwable cause) {
    super(message, cause);
  }

  public ArcadeDBException(final Throwable cause) {
    super(cause);
  }

  /**
   * An exception that is control flow for the engine's own walks and never reaches a caller as a failure: it carries no stack trace,
   * which is most of what throwing it costs (filling it in was a quarter of the CPU of a scan over hidden records).
   */
  protected ArcadeDBException(final String message, final boolean writableStackTrace) {
    super(message, null, false, writableStackTrace);
  }
}
