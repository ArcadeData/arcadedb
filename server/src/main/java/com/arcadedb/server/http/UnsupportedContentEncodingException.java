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
package com.arcadedb.server.http;

import com.arcadedb.server.ServerException;

/**
 * Thrown when a request body declares a {@code Content-Encoding} the route does not decode (issue #11509). Mapped to
 * HTTP 415 by the request handler, which is the status RFC 9110 section 15.5.16 assigns to it.
 * <p>
 * The alternative is what the InfluxDB line-protocol ingest did: decode {@code gzip} and hand a body under any other
 * coding to the parser as if it were the text itself. The caller was then told its body was malformed - or, when the
 * bytes happened to be readable text, had them ingested - although what it sent was well formed under the coding it
 * correctly declared, and nothing in the answer said that the coding was the problem.
 * <p>
 * Raised before the body is decoded, so nothing of the request has run.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class UnsupportedContentEncodingException extends ServerException {
  // What a caller is shown of the header it sent: enough to recognise it, not a way to echo an arbitrary amount of
  // request text into the response and the log
  private static final int MAX_REPORTED_LENGTH = 64;

  private final String declared;
  private final String supported;

  /**
   * @param declared  the {@code Content-Encoding} the request declared, as sent
   * @param supported the codings the route decodes, as text for the caller
   */
  public UnsupportedContentEncodingException(final String declared, final String supported) {
    super("Unsupported Content-Encoding '" + abbreviate(declared) + "': this endpoint accepts only " + supported);
    this.declared = abbreviate(declared);
    this.supported = supported;
  }

  /**
   * The declared coding, cut to a bounded length and stripped of control characters.
   */
  public String getDeclared() {
    return declared;
  }

  /**
   * The codings the route decodes. Travels to the client in the error label, which - unlike the free-form
   * {@code detail} - is emitted in production mode too, so a caller always learns what to send instead.
   */
  public String getSupported() {
    return supported;
  }

  private static String abbreviate(final String declared) {
    final int length = Math.min(declared.length(), MAX_REPORTED_LENGTH);
    final StringBuilder text = new StringBuilder(length + 3);
    for (int i = 0; i < length; i++) {
      final char c = declared.charAt(i);
      text.append(c < 0x20 || c == 0x7F ? '?' : c);
    }
    if (declared.length() > MAX_REPORTED_LENGTH)
      text.append("...");
    return text.toString();
  }
}
