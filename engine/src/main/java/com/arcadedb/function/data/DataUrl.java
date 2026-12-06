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
package com.arcadedb.function.data;

import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.sql.executor.CommandContext;

import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.util.HashMap;
import java.util.Map;

/**
 * data.url(url) - The parts of a URL as APOC reads them with {@link URL}: path, protocol, file (the path and the query), port (null when the
 * URL names none), query, anchor, host (null when empty) and user (the user info); null for a null, an empty or a malformed URL.
 */
public class DataUrl implements StatelessFunction {
  @Override
  public String getName() {
    return "data.url";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public String getDescription() {
    return "Split a URL into its parts (path, protocol, file, port, query, anchor, host, user)";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (args[0] == null)
      return null;
    final URL url;
    try {
      url = new URI(args[0].toString()).toURL();
    } catch (final URISyntaxException | MalformedURLException | IllegalArgumentException e) {
      return null;
    }
    final Map<String, Object> parts = new HashMap<>();
    parts.put("path", url.getPath());
    parts.put("protocol", url.getProtocol());
    parts.put("file", url.getFile());
    parts.put("port", url.getPort() == -1 ? null : (long) url.getPort());
    parts.put("query", url.getQuery());
    parts.put("anchor", url.getRef());
    parts.put("host", url.getHost() == null || url.getHost().isEmpty() ? null : url.getHost());
    parts.put("user", url.getUserInfo());
    return parts;
  }
}
