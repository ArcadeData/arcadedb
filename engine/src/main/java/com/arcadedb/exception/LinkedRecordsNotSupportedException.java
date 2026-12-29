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

/**
 * The answer holds a RID of a linked database, and the client did not declare that it reads them: an older client takes
 * {@code #link:bucket:position} for {@code #link:bucket}, which is another record, so nothing is sent.
 */
public class LinkedRecordsNotSupportedException extends IllegalArgumentException {
  public LinkedRecordsNotSupportedException(final String message) {
    super(message);
  }

  /** @param header the header a client declares its support with, on the protocol of the call */
  public static LinkedRecordsNotSupportedException undeclared(final String header) {
    return undeclared(header, false);
  }

  /** @param committed whether the command committed something by itself before its answer was refused: that part is not rolled back */
  public static LinkedRecordsNotSupportedException undeclared(final String header, final boolean committed) {
    return new LinkedRecordsNotSupportedException("The result holds records of a linked database, and this client did not declare that it can read their RIDs "
        + "(#link:bucket:position). Upgrade the client, or send the header '" + header + ": true' if it treats RIDs as plain text"
        + (committed ? ". What the command committed by itself before this answer stays committed: sent again, it is applied twice" : ""));
  }

  /** @param property the property of the subscribe message a client declares its support with */
  public static String undeclaredInSubscription(final String property) {
    return "A change holds RIDs of a linked database (#link:bucket:position), and this client did not declare that it can read them. "
        + "The change was not sent. Subscribe with \"" + property + "\": true if the client treats RIDs as plain text";
  }
}
