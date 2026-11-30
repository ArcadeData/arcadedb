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
package com.arcadedb.server.grpc;

import com.arcadedb.server.ErrorConcealment;

/**
 * A text that comes with a gRPC call (a status description, a header, a name sent with the credentials, the message of the
 * exception behind a failure) as it is written in a log record: on one line, and no longer than {@link #MAX_LENGTH}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class GrpcLogText {
  /**
   * The most characters of one text a log record shows, enough for the words of an error around the names it repeats. The
   * bound of {@link GrpcErrorMapper#MAX_ENCODED_DESCRIPTION} is another measure: the bytes a client accepts on the wire.
   */
  static final int MAX_LENGTH = 1024;

  /** The causes of a throwable that are copied: a chain longer than this, or one that loops, is cut. */
  private static final int MAX_CAUSES = 8;

  private GrpcLogText() {
  }

  /**
   * {@code text} on one line, cut at {@link #MAX_LENGTH} with the cut marked. The same instance when there is nothing to
   * change, so the usual case allocates nothing.
   */
  static String clean(final String text) {
    if (text == null || text.length() <= MAX_LENGTH)
      return ErrorConcealment.singleLine(text);

    // Never between the two halves of a surrogate pair
    final int end = Character.isHighSurrogate(text.charAt(MAX_LENGTH - 1)) ? MAX_LENGTH - 1 : MAX_LENGTH;
    return ErrorConcealment.singleLine(text.substring(0, end)) + GrpcErrorMapper.TRUNCATED_MARK;
  }

  /**
   * A copy of {@code throwable} for a log record: the same class names and stack frames, with the message of each
   * throwable of the cause chain as {@link #clean} shows it. The log prints a throwable as it is, so this is what is
   * handed to it in place of the original.
   */
  static Throwable forLog(final Throwable throwable) {
    return throwable == null ? null : new LoggedThrowable(throwable, 0);
  }

  private static final class LoggedThrowable extends Throwable {
    private static final long serialVersionUID = 1L;

    private final String originalClassName;

    private LoggedThrowable(final Throwable original, final int depth) {
      super(clean(original.getMessage()),
          depth < MAX_CAUSES && original.getCause() != null ? new LoggedThrowable(original.getCause(), depth + 1) : null);
      this.originalClassName = original.getClass().getName();
      setStackTrace(original.getStackTrace());
    }

    /** The header of the printed trace, with the class of the original. */
    @Override
    public String toString() {
      final String message = getMessage();
      return message == null ? originalClassName : originalClassName + ": " + message;
    }
  }
}
