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
package com.arcadedb.server.security;

import com.arcadedb.serializer.json.JSONObject;

/**
 * How many entries an import took from its document (issue #15716): {@code root} only when it was imported, and no token that
 * had expired.
 */
public record SecurityImportResult(int users, int groups, int apiTokens) {
  /** How a log line words a completed export or import, the same on every protocol. */
  public static String describeCompleted(final int users, final int groups, final int apiTokens) {
    return "completed (users " + users + ", groups " + groups + ", API tokens " + apiTokens + ")";
  }

  /** {@link #describeCompleted} for an export, with all that {@code document} holds, {@code root} and expired tokens included. */
  public static String describeExported(final JSONObject document) {
    return describeCompleted(document.getJSONArray("users").length(),
        SecurityBackupDocument.countGroups(document.getJSONObject("groups")),
        document.getJSONObject("apiTokens").getJSONArray("tokens").length());
  }
}
