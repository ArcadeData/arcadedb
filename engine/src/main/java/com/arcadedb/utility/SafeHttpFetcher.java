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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.io.BufferedInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.MalformedURLException;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.URI;
import java.net.URL;
import java.net.URLConnection;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Opens an outbound HTTP(S) connection for a server-side fetch of a caller-supplied URL, with Server-Side Request
 * Forgery (SSRF, CWE-918) protection applied to <b>every</b> hop.
 * <p>
 * A validator that checks the original URL and then hands the raw URL string to {@code URL.openConnection()} does not
 * actually constrain where the request lands, for two independent reasons:
 * <ul>
 *   <li><b>Redirects.</b> {@link HttpURLConnection} follows same-protocol 3xx responses by default, and the redirect
 *   target is never revalidated. An attacker-controlled public host that answers
 *   {@code 302 Location: http://169.254.169.254/...} reaches the cloud metadata endpoint through a validator that
 *   passed the original hostname. This is the trivially reproducible bypass.</li>
 *   <li><b>Re-resolution (DNS rebinding / TOCTOU).</b> The validator resolves the hostname and then discards the
 *   addresses; the connection resolves the name again, independently, and can get a different answer.</li>
 * </ul>
 * This helper closes the first by following redirects manually and re-running the full scheme + address check on every
 * hop, and by refusing any non-HTTP(S) scheme anywhere in the chain (so a redirect to {@code file://}, {@code jar://},
 * {@code ftp://} cannot smuggle a local read out of a remote fetch).
 * <p>
 * <b>Address used by the connection.</b> With an address check, the connection of each hop is made by
 * {@link DirectHttpConnection} to one of the addresses {@link #validateHost} returned for that hop. The request keeps the
 * host name of the URL: it is the {@code Host} header and, for https, the server name sent and the name the certificate is
 * checked against. This is the same for the server and for an embedded engine.
 * <p>
 * Such a connection is always direct: when the {@link ProxySelector} of the JVM selects a proxy for the URL, the fetch is
 * refused. A caller whose address check is turned off passes a null predicate: the fetch is then made by the client of the
 * JDK, through a proxy if one is configured.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class SafeHttpFetcher {

  /** Maximum number of redirect hops followed before the fetch is abandoned. */
  public static final int DEFAULT_MAX_REDIRECTS      = 5;
  public static final int DEFAULT_CONNECT_TIMEOUT_MS = 30_000;
  public static final int DEFAULT_READ_TIMEOUT_MS    = 30_000;

  /** How long a statement waits for the source between two checks of its guard. */
  private static final long GUARDED_WAIT_SLICE_MS = 100L;
  /** The most a read made for a statement takes from the connection in one call. */
  private static final int  GUARDED_READ_SIZE     = 8192;

  private SafeHttpFetcher() {
  }

  /**
   * Opens a connected {@link HttpURLConnection} for {@code url}, validating the scheme and every resolved IP address of
   * every hop in the redirect chain. The returned connection is positioned on a non-redirect, non-error response; the
   * caller owns it and must {@code disconnect()} it.
   *
   * @param url     the caller-supplied URL to fetch
   * @param blocked predicate returning true for an address this fetch must not reach. Supply the caller's own policy
   *                (a parsed {@link IPAddressBlocklist}, or an {@link InetAddress}-flag check) so each feature keeps
   *                its own configuration surface. Null disables the address check but NOT the scheme and redirect
   *                handling, and lets the fetch use the proxy configured for the JVM.
   * @param context short human-readable label for the calling feature, used to prefix error messages
   *                (e.g. {@code "LOAD CSV"}, {@code "IMPORT DATABASE"})
   *
   * @throws SecurityException if the scheme is not http(s), an address is blocked or, with an address check, the JVM selects a
   *                           proxy, on any hop
   * @throws IOException       if the host cannot be resolved, the redirect limit is exceeded, or the server answers 4xx/5xx
   */
  public static HttpURLConnection open(final String url, final Predicate<InetAddress> blocked, final String context)
      throws IOException {
    return open(url, blocked, context, (ContextConfiguration) null);
  }

  /**
   * {@link #open(String, Predicate, String)} with the timeouts read from {@code configuration}.
   *
   * @param configuration the settings overlay the CALLER is governed by - a server's own
   *                      {@code ContextConfiguration}, or a database's - or null for a CLI/embedded caller that has
   *                      none. See {@link #configuredReadTimeoutMs(ContextConfiguration)} for why passing it matters.
   */
  public static HttpURLConnection open(final String url, final Predicate<InetAddress> blocked, final String context,
      final ContextConfiguration configuration) throws IOException {
    return open(url, blocked, context, DEFAULT_MAX_REDIRECTS, configuredConnectTimeoutMs(configuration),
        configuredReadTimeoutMs(configuration));
  }

  /**
   * The configured connect timeout, in milliseconds, or {@link #DEFAULT_CONNECT_TIMEOUT_MS} when the setting is
   * absent. Read per fetch rather than cached in a static, so a change takes effect on the next fetch instead of at
   * the next restart.
   */
  public static int configuredConnectTimeoutMs(final ContextConfiguration configuration) {
    return timeoutOrDefault(configuration, GlobalConfiguration.NETWORK_REMOTE_FETCH_CONNECT_TIMEOUT,
        DEFAULT_CONNECT_TIMEOUT_MS);
  }

  /**
   * The configured read timeout, in milliseconds. See {@link #configuredConnectTimeoutMs(ContextConfiguration)}.
   * <p>
   * {@code configuration} is not optional in any meaningful sense for a SERVER-side caller, and this is why: both
   * settings are {@code SCOPE.SERVER}, and a {@code ContextConfiguration} is a plain overlay that NEVER writes
   * through to the {@link GlobalConfiguration} enum. A server configuration file, {@code ALTER SERVER SETTING} and
   * the {@code SET SERVER SETTING} command all store into that overlay, so a fetch reading the enum alone would go
   * on using the default (or a {@code -D} system property) while the operator's 1-second timeout sat in the
   * overlay, applied to nothing (PR #7755 review; the same trap as {@code LocalBucket}'s per-database read).
   * <p>
   * Null is for a caller that genuinely has no overlay - the CLI importer, an embedded restore - where the enum IS
   * the whole configuration.
   */
  public static int configuredReadTimeoutMs(final ContextConfiguration configuration) {
    return timeoutOrDefault(configuration, GlobalConfiguration.NETWORK_REMOTE_FETCH_READ_TIMEOUT,
        DEFAULT_READ_TIMEOUT_MS);
  }

  /**
   * A negative value is a JDK {@link IllegalArgumentException} at {@code setReadTimeout()} time - an error raised
   * from the middle of a fetch, about a setting the operator changed elsewhere - so it falls back to the default
   * instead. Zero is kept: it is the JDK's documented "no timeout", and an operator who sets it means it.
   */
  private static int timeoutOrDefault(final ContextConfiguration configuration, final GlobalConfiguration setting,
      final int fallback) {
    final int configured = configuration != null ?
        configuration.getValueAsInteger(setting) :
        setting.getValueAsInteger();
    return configured >= 0 ? configured : fallback;
  }

  /** The exception names no URL and carries no cause: the one the JDK raises quotes the whole text it was given. */
  private static URL parse(final String url, final String context) throws MalformedURLException {
    try {
      return URI.create(url).toURL();
    } catch (final IllegalArgumentException e) {
      throw new IllegalArgumentException(context + ": the URL cannot be parsed");
    } catch (final MalformedURLException e) {
      throw new MalformedURLException(context + ": the URL cannot be parsed");
    }
  }

  public static HttpURLConnection open(final String url, final Predicate<InetAddress> blocked, final String context,
      final int maxRedirects, final int connectTimeoutMs, final int readTimeoutMs) throws IOException {

    String current = url;
    for (int hop = 0; hop <= maxRedirects; hop++) {
      final URL netUrl = parse(current, context);

      final String protocol = netUrl.getProtocol().toLowerCase(Locale.ROOT);
      if (!protocol.equals("http") && !protocol.equals("https"))
        throw new SecurityException(context + ": blocked disallowed URL scheme '" + protocol + "' in the redirect chain");

      if (netUrl.getHost() == null || netUrl.getHost().isEmpty())
        throw new SecurityException(context + ": blocked remote URL with no host");

      final InetAddress[] validated;
      if (blocked != null) {
        requireDirectConnection(netUrl.toString(), context);
        validated = validateHost(netUrl.getHost(), blocked, context);
      } else
        validated = null;

      final HttpURLConnection connection;
      final int status;

      // The connection resolves nothing when the addresses were checked. The binding covers any other lookup of the name made
      // on this thread while connecting; it does nothing with no addresses, or without the resolver provider of the server.
      PinnedDnsResolution.bind(netUrl.getHost(), validated);
      try {
        final URLConnection rawConnection =
            validated != null ? new DirectHttpConnection(netUrl, validated) : netUrl.openConnection();
        if (!(rawConnection instanceof final HttpURLConnection httpConnection))
          throw new SecurityException(context + ": blocked non-HTTP connection for URL: " + UrlRedaction.redact(current));
        connection = httpConnection;

        // The whole point: do NOT let the JDK follow the redirect for us, or the target is never revalidated.
        connection.setInstanceFollowRedirects(false);
        connection.setConnectTimeout(connectTimeoutMs);
        connection.setReadTimeout(readTimeoutMs);
        connection.setRequestMethod("GET");

        // Forces the request to be sent and the response headers read, so the socket is connected before the pin is
        // released. The caller's later getInputStream() reuses that established connection and resolves nothing.
        //
        // THIS BLOCKS, AND IT IS BOUNDED BY THE SAME TIMEOUTS - AN ORIGIN THAT ACCEPTS THE CONNECTION AND NEVER
        // SENDS A HEADER, OR THAT STALLS PART WAY DOWN A REDIRECT CHAIN, TIMES OUT HERE RATHER THAN IN body().
        // WITHOUT THIS ARM THAT CASE REACHED THE CALLER AS THE JDK'S BARE "Read timed out", WHICH NAMES NEITHER
        // THE WAIT NOR THE SETTING, WHILE A STALL ONE BYTE LATER GOT THE FULL DIAGNOSTIC (PR #7755 REVIEW)
        try {
          status = connection.getResponseCode();
        } catch (final SocketTimeoutException e) {
          connection.disconnect();
          throw describedTimeout(e, context, current, readTimeoutMs, connectTimeoutMs);
        } catch (final UnknownHostException e) {
          // Only without an address check: validateHost() reports it otherwise
          throw new IOException(context + ": could not resolve host '" + e.getMessage() + "'", e);
        }
      } finally {
        PinnedDnsResolution.clear();
      }

      if (status >= 300 && status < 400) {
        final String location = connection.getHeaderField("Location");
        connection.disconnect();
        if (location == null || location.isEmpty())
          throw new IOException(context + ": received a redirect with no Location header from: " + UrlRedaction.redact(current));
        // Resolve a relative Location against the current URL; the next iteration revalidates scheme and addresses.
        current = new URL(netUrl, location).toString();
        continue;
      }

      if (status >= 400) {
        connection.disconnect();
        throw new IOException(context + ": received HTTP " + status + " fetching: " + UrlRedaction.redact(current));
      }

      return connection;
    }

    throw new SecurityException(context + ": exceeded the maximum number of redirects (" + maxRedirects + ")");
  }

  /**
   * {@link #open(String, Predicate, String, ContextConfiguration)} followed by {@link #body}, for a fetch made by a
   * statement: it ends at the statement's deadline or termination.
   * <p>
   * When {@code guard} can abort, the calls that may wait for the source run on a virtual thread, whose socket
   * operations an interrupt closes (JEP 444), while the calling thread waits in slices and checks {@code guard} between
   * two. The interrupted thread exists for that one call and touches the connection and nothing else, so no database
   * file is ever interrupted. With a guard that can never abort the fetch runs on the calling thread.
   *
   * @return the response body, with a read that times out reported as {@link #body} reports it
   */
  public static InputStream openBody(final String url, final Predicate<InetAddress> blocked, final String context,
      final ContextConfiguration configuration, final WorkGuard guard) throws IOException {
    if (!guard.canAbort())
      return body(open(url, blocked, context, configuration), context);

    // open() pins the name resolution of the thread it runs on, so the pin goes with the call
    final InputStream in = awaitGuarded(guard, new CompletableFuture<>(),
        () -> body(open(url, blocked, context, configuration), context), SafeHttpFetcher::closeQuietly);
    // Buffered, so a decompressor reading a few hundred bytes at a time does not cost a wait for each of them
    return new BufferedInputStream(new GuardedInputStream(in, guard), GUARDED_READ_SIZE);
  }

  /**
   * Makes {@code call} on a virtual thread and waits for it, checking {@code guard} while waiting.
   *
   * @param answer  completed with the outcome of the call. It is left cancelled when this method gave up on a call still
   *                running, which then still owns whatever it works on
   * @param discard receives, on the thread of the call, the result of a call nobody waits for anymore (null if it failed)
   */
  private static <T> T awaitGuarded(final WorkGuard guard, final CompletableFuture<T> answer, final Callable<T> call,
      final Consumer<T> discard) throws IOException {
    guard.check();

    final Thread worker = Thread.ofVirtual().name("ArcadeDB-RemoteFetch").start(() -> {
      T result = null;
      Throwable failure = null;
      try {
        result = call.call();
      } catch (final Throwable t) {
        failure = t;
      }
      if (!(failure == null ? answer.complete(result) : answer.completeExceptionally(failure)))
        discard.accept(result);
    });

    boolean received = false;
    // An interrupt of this thread does not stop a statement, as it does not stop a blocking read: the flag is given back
    boolean interrupted = false;
    try {
      while (true) {
        try {
          final T result = answer.get(Math.max(1L, Math.min(GUARDED_WAIT_SLICE_MS, guard.millisToDeadline())),
              TimeUnit.MILLISECONDS);
          received = true;
          return result;
        } catch (final TimeoutException e) {
          guard.check();
        } catch (final InterruptedException e) {
          interrupted = true;
          guard.check();
        }
      }
    } catch (final ExecutionException e) {
      // The failure of the call, raised as if the call had been made on this thread
      if (e.getCause() instanceof final IOException failure)
        throw failure;
      if (e.getCause() instanceof final RuntimeException failure)
        throw failure;
      if (e.getCause() instanceof final Error failure)
        throw failure;
      throw new IOException(e.getCause());
    } finally {
      if (!received) {
        if (answer.cancel(false))
          worker.interrupt();
        else if (!answer.isCompletedExceptionally())
          // Answered just as this thread stopped waiting
          discard.accept(answer.join());
      }
      if (interrupted)
        Thread.currentThread().interrupt();
    }
  }

  private static void closeQuietly(final InputStream in) {
    if (in != null)
      try {
        in.close();
      } catch (final IOException ignored) {
        // Nobody reads this stream anymore
      }
  }

  /**
   * The body of a fetch made by a statement. Data that has already arrived is read on the calling thread; a read that has
   * to wait for the source is made through {@link #awaitGuarded}.
   */
  private static final class GuardedInputStream extends FilterInputStream {
    private final WorkGuard guard;
    private       byte[]    received;
    /** A read given up on is still running: the stream belongs to it, and it closes the stream when it returns. */
    private       boolean   handedOver;

    private GuardedInputStream(final InputStream in, final WorkGuard guard) {
      super(in);
      this.guard = guard;
    }

    @Override
    public int read() throws IOException {
      final byte[] single = new byte[1];
      return read(single, 0, 1) == 1 ? single[0] & 0xFF : -1;
    }

    @Override
    public int read(final byte[] b, final int off, final int len) throws IOException {
      Objects.checkFromIndexSize(off, len, b.length);
      if (handedOver)
        throw new IOException("Stream closed");

      guard.check();
      // What has already arrived is read without waiting, so it is read here
      if (len == 0 || in.available() > 0)
        return in.read(b, off, len);

      // Not into the caller's array: a read given up on may still complete, and the array is the caller's again by then
      if (received == null)
        received = new byte[GUARDED_READ_SIZE];
      final byte[] into = received;
      final int max = Math.min(len, into.length);

      final CompletableFuture<Integer> answer = new CompletableFuture<>();
      try {
        final int read = awaitGuarded(guard, answer, () -> in.read(into, 0, max), ignored -> closeQuietly(in));
        if (read > 0)
          System.arraycopy(into, 0, b, off, read);
        return read;
      } finally {
        handedOver = answer.isCancelled();
      }
    }

    @Override
    public long skip(final long n) throws IOException {
      // Through read(), so a skip that has to wait for the source is guarded too
      return n <= 0 ? 0 : Math.max(0, read(new byte[(int) Math.min(n, GUARDED_READ_SIZE)]));
    }

    @Override
    public int available() throws IOException {
      return handedOver ? 0 : in.available();
    }

    @Override
    public boolean markSupported() {
      return false;
    }

    @Override
    public void close() throws IOException {
      if (!handedOver)
        in.close();
    }
  }

  /**
   * The response body of a connection {@link #open} returned, with a read that TIMES OUT reported as what it is.
   * <p>
   * Every read of a remote source is bounded by {@code NETWORK_REMOTE_FETCH_READ_TIMEOUT}, and the JDK expresses
   * that bound as a bare {@link SocketTimeoutException} whose message is {@code "Read timed out"}. By the time that
   * reaches a caller it has usually been wrapped in something like {@code "Error on parsing source ..."}, which
   * names neither the timeout nor the setting that would relax it - the same class of unhelpful error issues #7346
   * and #7461 were about. This says both, once, at the stream where the wait actually happened (issue #7500).
   *
   * @param context short human-readable label for the calling feature, the same one passed to {@link #open}
   */
  public static InputStream body(final HttpURLConnection connection, final String context) throws IOException {
    return describeTimeouts(connection.getInputStream(), context, connection.getURL().toString(),
        connection.getReadTimeout());
  }

  /**
   * The {@link SocketTimeoutException} to report in place of {@code e}, naming the source, the wait and the setting
   * that relaxes it. Written once, because the wait can expire in either of two places - while the response headers
   * are being read ({@link #open}) or while the body is ({@link #body}) - and an operator should not have to learn
   * which one they hit to find out what to change.
   * <p>
   * The JDK raises the SAME exception type for a connect timeout and a read timeout, and by the time one is caught
   * the two are no longer distinguishable, so both settings are named when they differ.
   */
  private static SocketTimeoutException describedTimeout(final SocketTimeoutException e, final String context,
      final String url, final int readTimeoutMs, final int connectTimeoutMs) {
    final String bound = readTimeoutMs == connectTimeoutMs ?
        readTimeoutMs + "ms" :
        connectTimeoutMs + "ms to connect / " + readTimeoutMs + "ms to read";

    final SocketTimeoutException described = new SocketTimeoutException(
        context + ": the remote source '" + UrlRedaction.redact(url) + "' did not answer within " + bound + " and the fetch timed out."
            + " Raise '" + GlobalConfiguration.NETWORK_REMOTE_FETCH_READ_TIMEOUT.getKey() + "' or '"
            + GlobalConfiguration.NETWORK_REMOTE_FETCH_CONNECT_TIMEOUT.getKey()
            + "' (milliseconds, 0 = wait forever) if the origin is legitimately this slow");
    described.initCause(e);
    return described;
  }

  /**
   * {@link #body} for a stream the caller has already taken off the connection, or has wrapped (a
   * {@code GZIPInputStream}, a {@code ZipInputStream}) before the timeout could be described.
   */
  public static InputStream describeTimeouts(final InputStream in, final String context, final String url,
      final int readTimeoutMs) {
    return new FilterInputStream(in) {
      @Override
      public int read() throws IOException {
        try {
          return in.read();
        } catch (final SocketTimeoutException e) {
          throw timeout(e);
        }
      }

      @Override
      public int read(final byte[] b, final int off, final int len) throws IOException {
        try {
          return in.read(b, off, len);
        } catch (final SocketTimeoutException e) {
          throw timeout(e);
        }
      }

      @Override
      public long skip(final long n) throws IOException {
        try {
          return in.skip(n);
        } catch (final SocketTimeoutException e) {
          throw timeout(e);
        }
      }

      private SocketTimeoutException timeout(final SocketTimeoutException e) {
        // A SocketTimeoutException AND NOT A PLAIN IOException, SO A CALLER THAT ALREADY DISTINGUISHES A STALLED
        // SOURCE FROM A BROKEN ONE KEEPS DOING SO. THE MESSAGE IS WHAT CHANGES
        final SocketTimeoutException described = new SocketTimeoutException(
            context + ": the remote source '" + UrlRedaction.redact(url) + "' sent nothing for " + readTimeoutMs
                + "ms and the read timed out. Raise '" + GlobalConfiguration.NETWORK_REMOTE_FETCH_READ_TIMEOUT.getKey()
                + "' (milliseconds, 0 = wait forever) if the origin is legitimately this slow");
        described.initCause(e);
        return described;
      }
    };
  }

  /**
   * Refuses a URL the JVM is configured to fetch through a proxy. As in the JDK client, the first proxy selected is the one
   * that counts, and no selector or no answer means a direct connection.
   * <p>
   * {@link #open} calls it on every hop. It is public for a caller that has to know before it changes something for the fetch.
   *
   * @throws SecurityException if the JVM selects a proxy for the URL
   */
  public static void requireDirectConnection(final String url, final String context) throws IOException {
    final ProxySelector selector = ProxySelector.getDefault();
    if (selector == null)
      return;

    final List<Proxy> proxies;
    try {
      proxies = selector.select(URI.create(url));
    } catch (final IllegalArgumentException e) {
      throw new IOException(context + ": could not select a proxy for the URL", e);
    }

    if (proxies != null && !proxies.isEmpty() && proxies.getFirst().type() != Proxy.Type.DIRECT)
      throw new SecurityException(context + ": the JVM is configured to reach host '" + new URL(url).getHost()
          + "' through a proxy, which is not supported while the address check of this feature is enabled. Exclude the host"
          + " from the proxy, or disable the address check");
  }

  /**
   * Resolves the host to all of its IP addresses and refuses the request if any of them is blocked. Validating every
   * resolved address rather than just the first closes the multi-record DNS bypass, where a name resolves to both a
   * public address and an internal one and the connection may pick either.
   *
   * @return the resolved addresses, never empty, all of which passed the check, so the caller can connect to one of them
   * rather than letting the connection resolve the name again
   */
  public static InetAddress[] validateHost(final String rawHost, final Predicate<InetAddress> blocked, final String context)
      throws IOException {
    if (rawHost == null || rawHost.isEmpty())
      throw new SecurityException(context + ": blocked remote URL with no host");

    // java.net.URL#getHost() keeps the brackets around IPv6 literals; strip them before resolving.
    String host = rawHost;
    if (host.startsWith("[") && host.endsWith("]"))
      host = host.substring(1, host.length() - 1);

    final InetAddress[] addresses;
    try {
      addresses = InetAddress.getAllByName(host);
    } catch (final UnknownHostException e) {
      throw new IOException(context + ": could not resolve host '" + host + "'", e);
    }

    for (final InetAddress address : addresses)
      if (blocked.test(address))
        throw new SecurityException(context + ": blocked request to a non-public or restricted address: " + host + " -> "
            + address.getHostAddress());

    return addresses;
  }
}
