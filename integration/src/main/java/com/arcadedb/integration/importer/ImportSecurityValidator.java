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
package com.arcadedb.integration.importer;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.security.LocalSourceAccess;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.IPAddressBlocklist;
import com.arcadedb.utility.SafeHttpFetcher;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.UnknownHostException;

/**
 * Validates the source URL/path of an {@code IMPORT DATABASE} command to mitigate Server-Side Request Forgery (SSRF,
 * CWE-918) and arbitrary local file read (path traversal, CWE-22).
 *
 * <p>Two independent, configuration-driven policies are enforced:</p>
 * <ul>
 *   <li><b>SSRF</b>: when {@link GlobalConfiguration#SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS} is enabled (default),
 *   HTTP(S) URLs that resolve to loopback, link-local, private (site-local), wildcard or multicast addresses are
 *   rejected. This blocks access to cloud metadata endpoints (e.g. 169.254.169.254) and internal services.</li>
 *   <li><b>Local file read</b>: when {@link GlobalConfiguration#SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS} is set,
 *   {@code file://} and plain-path imports are restricted to the listed directories. When it is empty they are available to
 *   the server administrator only (see {@link LocalSourceAccess}). {@code classpath://} resources are always allowed because
 *   they are bundled with the server.</li>
 * </ul>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class ImportSecurityValidator {
  private static final String             RESOURCE_SEPARATOR = ":::";
  private static final String             FILE_PREFIX        = "file://";
  private static final String             CLASSPATH_PREFIX   = "classpath://";
  private static final IPAddressBlocklist RESERVED_ADDRESSES = IPAddressBlocklist.defaultReservedRanges();

  private ImportSecurityValidator() {
  }

  /**
   * Opens a validated, connected {@link HttpURLConnection} for an HTTP(S) import URL.
   * <p>
   * This replaces the previous validate-then-fetch pattern, which was not sound: {@link #validateRemoteURL} resolved
   * the hostname, checked the addresses and then discarded them, while the caller opened the connection from the raw
   * URL string. That connection resolved the name a second time and, crucially, followed 3xx redirects with no further
   * checking - so an attacker-controlled public host answering
   * {@code 302 Location: http://169.254.169.254/latest/meta-data/...} walked straight past the block-list
   * (GHSA-4w2m-77c8-83mw, incomplete fix of CVE-2026-54077). Redirects are now followed manually with the full check
   * re-applied on every hop, and non-HTTP(S) schemes are refused anywhere in the chain so a redirect cannot turn a
   * remote fetch into a local file read.
   * <p>
   * When {@link GlobalConfiguration#SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS} is disabled the address check is
   * skipped - the deliberate opt-out for trusted internal environments - but the redirect and scheme handling still
   * apply. See {@link SafeHttpFetcher} for the residual DNS-rebinding caveat.
   *
   * @throws SecurityException if a scheme or address is refused on any hop
   */
  public static HttpURLConnection openRemoteConnection(final String url) throws IOException {
    return openRemoteConnection(url, GlobalConfiguration.SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS.getValueAsBoolean());
  }

  /**
   * Same as {@link #openRemoteConnection(String)}, but with the local-network block decision resolved by the caller
   * instead of re-derived here from the static {@link GlobalConfiguration#SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS}.
   * <p>
   * {@code PostServerCommandHandler}'s {@code import database} pre-check gates the command itself on a different key,
   * {@code SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS}, read from that server's own (possibly per-instance-overridden)
   * configuration. Without this overload the pre-check and this fetch could disagree - one server enabling the
   * documented opt-out only on its own configuration would have its pre-check accept a URL that this fetch then
   * refused anyway, using an entirely different, undocumented-for-this-purpose key (issue #6474, mirroring the
   * restore-side fix in #6381/#6449).
   *
   * @throws SecurityException if a scheme or address is refused on any hop
   */
  public static HttpURLConnection openRemoteConnection(final String url, final boolean blockLocalNetworks) throws IOException {
    return openRemoteConnection(url, blockLocalNetworks, null);
  }

  /**
   * Same again, with the settings overlay the fetch's TIMEOUTS are read from.
   * <p>
   * {@code NETWORK_REMOTE_FETCH_READ_TIMEOUT} and its connect counterpart are {@code SCOPE.SERVER}, and a
   * {@code ContextConfiguration} never writes through to the {@link GlobalConfiguration} enum, so a server-side
   * import reading the enum alone would ignore an operator's configured timeout entirely (PR #7755 review). The
   * same reason {@code blockLocalNetworks} is resolved by the caller rather than re-derived here (issue #6474).
   *
   * @param configuration the importing database's configuration, or null for a CLI/embedded caller with no overlay
   */
  public static HttpURLConnection openRemoteConnection(final String url, final boolean blockLocalNetworks,
      final ContextConfiguration configuration) throws IOException {
    return SafeHttpFetcher.open(url, blockLocalNetworks ? ImportSecurityValidator::isBlockedAddress : null, "IMPORT DATABASE",
        configuration);
  }

  /**
   * Validates an HTTP(S) import URL. Throws {@link SecurityException} if the host resolves to a blocked
   * private/local network address and the SSRF protection is enabled.
   * <p>
   * Prefer {@link #openRemoteConnection(String)} for anything that actually fetches the URL: a check performed here is
   * only meaningful for the address this call resolved, and says nothing about where a subsequent, separately-resolved
   * and redirect-following connection ends up.
   */
  public static void validateRemoteURL(final String url) {
    if (!GlobalConfiguration.SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS.getValueAsBoolean())
      return;

    final int sep = url.lastIndexOf(RESOURCE_SEPARATOR);
    final String urlPath = sep > -1 ? url.substring(0, sep) : url;

    final String host;
    try {
      host = new URL(urlPath).getHost();
    } catch (final MalformedURLException e) {
      throw new SecurityException("IMPORT DATABASE: malformed URL");
    }

    if (host == null || host.isEmpty())
      throw new SecurityException("IMPORT DATABASE: URL is missing a host");

    final InetAddress[] addresses;
    try {
      addresses = InetAddress.getAllByName(host);
    } catch (final UnknownHostException e) {
      throw new SecurityException("IMPORT DATABASE: cannot resolve host '" + host + "'");
    }

    for (final InetAddress address : addresses) {
      if (isBlockedAddress(address))
        throw new SecurityException("IMPORT DATABASE: access to host '" + host + "' (" + address.getHostAddress()
            + ") is blocked because it resolves to a private/local network address. Set '"
            + GlobalConfiguration.SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS.getKey()
            + "=false' to allow imports from internal hosts in trusted environments");
    }
  }

  /**
   * Validates a local file import URL/path against the process-wide allow-list, for a caller with no user bound (the command
   * line, an embedded application). {@code classpath://} resources are always allowed. See {@link LocalSourceAccess} for the rule.
   */
  public static void validateLocalURL(final String url) throws IOException {
    validateLocalURL(url, null, null);
  }

  /**
   * Validates a local file import URL/path for {@code user}. {@code classpath://} resources are always allowed. A path has to
   * resolve inside one of the directories of the allow-list when there is one, and with none it is available to the server
   * administrator only (see {@link LocalSourceAccess}).
   *
   * @param allowedPaths the allow-list as the caller resolved it from the configuration it runs with, or null to read
   *                     {@link GlobalConfiguration#SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS}
   * @param user         the user the import runs as, or null when none is bound
   */
  public static void validateLocalURL(final String url, final String allowedPaths, final SecurityDatabaseUser user)
      throws IOException {
    final String allowed =
        allowedPaths != null ? allowedPaths : GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS.getValueAsString();

    final int sep = url.lastIndexOf(RESOURCE_SEPARATOR);
    String filePath = sep > -1 ? url.substring(0, sep) : url;

    if (filePath.startsWith(CLASSPATH_PREFIX))
      // SERVER-BUNDLED RESOURCES ARE ALWAYS ALLOWED
      return;

    if (filePath.startsWith(FILE_PREFIX))
      filePath = filePath.substring(FILE_PREFIX.length());

    LocalSourceAccess.check("IMPORT DATABASE", filePath, allowed, user);
  }

  /**
   * Returns {@code true} if the address belongs to a network range that must not be reachable through
   * {@code IMPORT DATABASE} (loopback, link-local, site-local/private, wildcard, multicast, IPv6 ULA,
   * IPv4 CGNAT, or an IPv6 transition encoding - IPv4-mapped, NAT64, 6to4, Teredo - of any of the above).
   * <p>
   * Delegates to {@link IPAddressBlocklist#defaultReservedRanges()}, the single shared implementation also used
   * by {@code PostServerCommandHandler.isBlockedHost} in the server module and by {@code LOAD CSV}. A previous
   * version duplicated this logic ad-hoc in each caller, which is how GHSA-67m7-7w7g-mpmh happened: the IPv6
   * transition encodings were added to fix that GHSA in {@link IPAddressBlocklist} but a duplicate copy would
   * have needed the exact same fix applied twice, by hand, forever.
   */
  static boolean isBlockedAddress(final InetAddress address) {
    return RESERVED_ADDRESSES.isBlocked(address);
  }
}
