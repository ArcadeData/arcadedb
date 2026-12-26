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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.Headers;
import io.undertow.util.HttpString;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * Decides whether a request is accepted from the web page that sent it. A browser names the page in two headers that a page cannot
 * set itself: {@code Origin}, the origin of the page, and {@code Sec-Fetch-Site}, how that origin relates to the address the
 * request was sent to. The rule, in order:
 * <ol>
 * <li>neither header: accepted. It is a client that is not a browser (curl, a driver, another node of the cluster);</li>
 * <li>{@code Sec-Fetch-Site: same-origin}: accepted. The browser compared the two addresses as it sees them, so a reverse proxy
 * that terminates HTTPS or rewrites {@code Host} makes no difference;</li>
 * <li>no {@code Origin}, which is what a browser sends for a link, an image or a form that uses GET: accepted unless
 * {@code Sec-Fetch-Site} says {@code cross-site} or {@code same-site}. An address typed by the user says {@code none};</li>
 * <li>an {@code Origin} without one of those two marks (a browser leaves {@code Sec-Fetch-Site} out over plain HTTP, except to
 * localhost): accepted when it names the host and port of the {@code Host} header, see {@link #isSameHost};</li>
 * <li>any other {@code Origin}: accepted when {@link GlobalConfiguration#SERVER_HTTP_ALLOWED_ORIGINS} lists it.</li>
 * </ol>
 * A handler that only serves a page answers a GET from anywhere, so that a link to it keeps working:
 * {@code AbstractServerHttpHandler.isOriginAccepted}.
 */
public final class RequestOriginPolicy {
  public static final String REFUSAL        = "Request from another origin refused";
  public static final String REFUSAL_DETAIL =
      "The browser sent this request from a page that this server did not serve. If the page is trusted, or if a reverse proxy in "
          + "front of the server changes the Host header, add the origin of the page as the browser shows it (for example "
          + "https://app.example.com) to the setting '" + GlobalConfiguration.SERVER_HTTP_ALLOWED_ORIGINS.getKey() + "'";

  private static final HttpString SEC_FETCH_SITE = HttpString.tryFromString("Sec-Fetch-Site");
  private static final String     ANY_ORIGIN     = "*";
  /** What a browser sends for a page that has no origin of its own to name: it says nothing, so it cannot be listed. */
  private static final String     OPAQUE_ORIGIN  = "null";

  private final ContextConfiguration configuration;

  public RequestOriginPolicy(final ContextConfiguration configuration) {
    this.configuration = configuration;
  }

  public boolean isAccepted(final HttpServerExchange exchange) {
    final String origin = exchange.getRequestHeaders().getFirst(Headers.ORIGIN);
    final String site = exchange.getRequestHeaders().getFirst(SEC_FETCH_SITE);
    if (origin == null && site == null)
      return true;

    if ("same-origin".equalsIgnoreCase(site))
      return true;

    final boolean markedAsAnother = "cross-site".equalsIgnoreCase(site) || "same-site".equalsIgnoreCase(site);
    final boolean hasOrigin = origin != null && !origin.isBlank();
    if (!markedAsAnother && (!hasOrigin || isSameHost(origin, exchange.getRequestHeaders().getFirst(Headers.HOST))))
      return true;

    // Read on each request that gets here, and only by those: a change at runtime applies to the next one
    return isListed(parse(configuration.getValueAsString(GlobalConfiguration.SERVER_HTTP_ALLOWED_ORIGINS)),
        hasOrigin ? origin.trim() : null);
  }

  /**
   * Whether {@code allowed} lists {@code origin}: {@code *} lists every one, and the comparison ignores the case because the scheme
   * and the host of an origin do. {@code null}, a request that names no origin, is listed by {@code *} alone.
   */
  public static boolean isListed(final Collection<String> allowed, final String origin) {
    if (allowed.contains(ANY_ORIGIN))
      return true;
    for (final String entry : allowed)
      if (entry.equalsIgnoreCase(origin))
        return true;
    return false;
  }

  /**
   * Whether {@code origin} names the same host and port as the {@code Host} header. The scheme is not compared: behind a proxy that
   * terminates HTTPS the browser says {@code https} and the server only ever sees {@code http}. It only tells the port an address
   * without one means, so {@code https://db.example.com} is the host {@code db.example.com} and {@code db.example.com:443} alike.
   */
  static boolean isSameHost(final String origin, final String host) {
    if (host == null)
      return false;

    final String trimmed = origin.trim();
    final String defaultPort = defaultPort(trimmed);
    if (defaultPort == null)
      return false;

    final String originHost = withoutSuffix(trimmed.substring(trimmed.indexOf("://") + 3), defaultPort);
    return !originHost.isEmpty() && originHost.equalsIgnoreCase(withoutSuffix(host.trim(), defaultPort));
  }

  /** The port an origin means when it names none, as {@code :443}, or null when it is neither HTTP nor HTTPS. */
  private static String defaultPort(final String origin) {
    if (origin.regionMatches(true, 0, "https://", 0, 8))
      return ":443";
    return origin.regionMatches(true, 0, "http://", 0, 7) ? ":80" : null;
  }

  /** The entries of the setting, written as a browser writes an origin: without a final slash and without the default port. */
  static List<String> parse(final String csv) {
    final List<String> origins = new ArrayList<>();
    if (csv != null)
      for (final String entry : csv.split(",")) {
        String origin = withoutSuffix(entry.trim(), "/");
        final String defaultPort = defaultPort(origin);
        if (defaultPort != null)
          origin = withoutSuffix(origin, defaultPort);
        if (!origin.isEmpty() && !OPAQUE_ORIGIN.equalsIgnoreCase(origin))
          origins.add(origin);
      }
    return origins;
  }

  private static String withoutSuffix(final String value, final String suffix) {
    return value.endsWith(suffix) ? value.substring(0, value.length() - suffix.length()) : value;
  }
}
