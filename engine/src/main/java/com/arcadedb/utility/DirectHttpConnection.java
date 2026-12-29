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

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.net.SocketException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A single HTTP/1.1 {@code GET} over a connection to one of the addresses given by the caller. The host name of the URL is
 * never resolved here: it is only sent in the {@code Host} header and, for https, as the TLS server name the certificate of the
 * server is checked against.
 * <p>
 * It makes one direct connection, without a proxy, sends one request on it and closes it at the end of the response. It does
 * not follow redirects, reuse connections or repeat a request, and it sends no credentials or cookies of the JVM. {@link SafeHttpFetcher} is its only user and reads it through
 * the {@link HttpURLConnection} API, so request properties, request methods and request bodies are not supported.
 *
 * @author lvca
 */
final class DirectHttpConnection extends HttpURLConnection {
  /** The most a response may use for its status line and headers, the same default as the JDK client. */
  private static final int MAX_HEADER_SIZE          = 384 * 1024;
  private static final int MAX_CHUNK_LINE_SIZE      = 8 * 1024;
  private static final int MAX_INTERIM_RESPONSES    = 16;
  private static final int HTTP_SWITCHING_PROTOCOLS = 101;

  private final InetAddress[] addresses;
  /** Header names and values by position. Position 0 is the status line, which has no name. */
  private final List<String>  headerNames  = new ArrayList<>();
  private final List<String>  headerValues = new ArrayList<>();
  private       Socket        socket;
  private       InputStream   input;
  private       InputStream   body;

  /**
   * @param url       an http or https URL
   * @param addresses the addresses to connect to, on the port of the URL, tried in order. At least one
   */
  DirectHttpConnection(final URL url, final InetAddress[] addresses) {
    super(url);
    this.addresses = addresses;
  }

  @Override
  public void connect() throws IOException {
    if (connected)
      return;

    final int port = url.getPort() != -1 ? url.getPort() : url.getDefaultPort();
    openSocket(port);
    try {
      socket.setSoTimeout(getReadTimeout());
      socket.setTcpNoDelay(true);
      if (url.getProtocol().equalsIgnoreCase("https"))
        socket = startTls(socket, port);
      input = new BufferedInputStream(socket.getInputStream());
    } catch (final IOException | RuntimeException e) {
      disconnect();
      throw e;
    }
    connected = true;
  }

  /** Connects to the first address that answers. The connect timeout covers all the attempts together. */
  private void openSocket(final int port) throws IOException {
    final int timeout = getConnectTimeout();
    final long start = System.nanoTime();
    IOException failure = null;
    for (final InetAddress address : addresses) {
      // Zero is no timeout
      final long left = timeout == 0 ? 0 : timeout - (System.nanoTime() - start) / 1_000_000L;
      if (failure != null && timeout > 0 && left <= 0)
        break;

      socket = new Socket(Proxy.NO_PROXY);
      try {
        socket.connect(new InetSocketAddress(address, port), timeout == 0 ? 0 : (int) Math.max(1, left));
        return;
      } catch (final IOException e) {
        disconnect();
        if (failure == null)
          failure = e;
        else
          failure.addSuppressed(e);
      }
    }
    throw failure;
  }

  private SSLSocket startTls(final Socket plain, final int port) throws IOException {
    String host = url.getHost();
    if (host.startsWith("[") && host.endsWith("]"))
      host = host.substring(1, host.length() - 1);

    // The name given here is the one sent to the server and the one its certificate has to match
    final SSLSocket tls = (SSLSocket) HttpsURLConnection.getDefaultSSLSocketFactory().createSocket(plain, host, port, true);
    final SSLParameters parameters = tls.getSSLParameters();
    parameters.setEndpointIdentificationAlgorithm("HTTPS");
    // The settings of the JVM for its own https client
    final String[] protocols = listProperty("https.protocols");
    if (protocols != null)
      parameters.setProtocols(protocols);
    final String[] cipherSuites = listProperty("https.cipherSuites");
    if (cipherSuites != null)
      parameters.setCipherSuites(cipherSuites);
    tls.setSSLParameters(parameters);
    tls.startHandshake();
    return tls;
  }

  private static String[] listProperty(final String name) {
    final String value = System.getProperty(name);
    return value == null || value.isBlank() ? null : value.trim().split("\\s*,\\s*");
  }

  private void readResponse() throws IOException {
    if (body != null)
      return;

    connect();
    try {
      sendRequest();
      readHeaders();
      // An interim response (100, 103) comes before the final one
      for (int i = 0; responseCode >= 100 && responseCode < 200 && responseCode != HTTP_SWITCHING_PROTOCOLS; i++) {
        if (i == MAX_INTERIM_RESPONSES)
          throw new IOException("Too many interim responses");
        readHeaders();
      }
      body = openBody();
    } catch (final IOException | RuntimeException e) {
      disconnect();
      throw e;
    }
  }

  private void sendRequest() throws IOException {
    String file = url.getFile();
    if (!file.startsWith("/"))
      file = "/" + file;

    String host = url.getHost();
    if (url.getPort() != -1 && url.getPort() != url.getDefaultPort())
      host += ":" + url.getPort();

    checkCharacters(file);
    checkCharacters(host);

    // The same User-Agent and Accept values the JDK client sends
    final String agent = System.getProperty("http.agent");
    final String request = "GET " + file + " HTTP/1.1\r\n" //
        + "Host: " + host + "\r\n" //
        + "User-Agent: " + (agent != null ? agent + " " : "") + "Java/" + System.getProperty("java.version") + "\r\n" //
        + "Accept: */*\r\n" //
        + "Connection: close\r\n\r\n";
    // In one write, so the request leaves in one packet
    socket.getOutputStream().write(request.getBytes(StandardCharsets.UTF_8));
  }

  private static void checkCharacters(final String value) throws IOException {
    for (int i = 0; i < value.length(); i++)
      if (value.charAt(i) <= ' ' || value.charAt(i) == 0x7F)
        throw new IOException("Illegal character in URL");
  }

  private void readHeaders() throws IOException {
    headerNames.clear();
    headerValues.clear();

    int available = MAX_HEADER_SIZE;
    final String statusLine = readLine(available);
    available -= statusLine.length();
    parseStatusLine(statusLine);
    headerNames.add(null);
    headerValues.add(statusLine);

    // The value of the last header, which the next lines may continue
    final StringBuilder value = new StringBuilder();
    while (true) {
      final String line = readLine(available);
      final boolean continued = !line.isEmpty() && (line.charAt(0) == ' ' || line.charAt(0) == '\t');
      if (!continued && headerNames.size() > headerValues.size())
        headerValues.add(value.toString().trim());
      if (line.isEmpty())
        return;
      // The line end counts too, so that a header block of very short lines is bounded as well
      available -= line.length() + 2;

      if (continued)
        value.append(' ').append(line.trim());
      else {
        final int colon = line.indexOf(':');
        if (colon > 0) {
          headerNames.add(line.substring(0, colon).trim());
          value.setLength(0);
          value.append(line, colon + 1, line.length());
        }
      }
    }
  }

  private void parseStatusLine(final String line) throws IOException {
    // HTTP/1.x NNN reason
    final int space = line.indexOf(' ');
    if (line.startsWith("HTTP/1.") && space > 0) {
      final String rest = line.substring(space).trim();
      final int end = rest.indexOf(' ');
      final String code = end < 0 ? rest : rest.substring(0, end);
      if (code.length() == 3 && code.chars().allMatch(c -> c >= '0' && c <= '9')) {
        responseCode = Integer.parseInt(code);
        responseMessage = end < 0 ? null : rest.substring(end).trim();
        return;
      }
    }
    throw new IOException("Invalid HTTP response");
  }

  private InputStream openBody() throws IOException {
    if (responseCode == HTTP_NO_CONTENT || responseCode == HTTP_NOT_MODIFIED)
      return new Body(false, 0);

    final String encoding = getStoredHeader("Transfer-Encoding");
    if (encoding != null && !encoding.equalsIgnoreCase("identity")) {
      if (!encoding.equalsIgnoreCase("chunked"))
        throw new IOException("Unsupported Transfer-Encoding: " + encoding);
      return new Body(true, 0);
    }

    return new Body(false, contentLength());
  }

  /** The length the response declares, or -1 when it declares none and the body ends with the connection. */
  private long contentLength() throws IOException {
    long length = -1;
    for (int i = 1; i < headerNames.size(); i++)
      if (headerNames.get(i).equalsIgnoreCase("Content-Length")) {
        final String value = headerValues.get(i);
        if (value.isEmpty() || value.length() > 18 || !value.chars().allMatch(c -> c >= '0' && c <= '9'))
          throw new IOException("Invalid Content-Length in the response");
        final long declared = Long.parseLong(value);
        if (length != -1 && length != declared)
          throw new IOException("Different Content-Length values in the response");
        length = declared;
      }
    return length;
  }

  /** Reads up to the next line end, which is not part of the result. */
  private String readLine(final int maxLength) throws IOException {
    final StringBuilder line = new StringBuilder(64);
    while (true) {
      final int c = input.read();
      if (c < 0)
        throw new SocketException("Unexpected end of file from server");
      if (c == '\n') {
        final int length = line.length();
        if (length > 0 && line.charAt(length - 1) == '\r')
          line.setLength(length - 1);
        return line.toString();
      }
      if (line.length() >= maxLength)
        throw new IOException("The header of the response is too long");
      line.append((char) c);
    }
  }

  private String getStoredHeader(final String name) {
    for (int i = headerNames.size() - 1; i > 0; i--)
      if (headerNames.get(i).equalsIgnoreCase(name))
        return headerValues.get(i);
    return null;
  }

  @Override
  public int getResponseCode() throws IOException {
    readResponse();
    return responseCode;
  }

  @Override
  public String getResponseMessage() throws IOException {
    readResponse();
    return responseMessage;
  }

  @Override
  public InputStream getInputStream() throws IOException {
    readResponse();
    if (responseCode >= 400)
      throw new IOException("Server returned HTTP response code: " + responseCode + " for URL: " + UrlRedaction.redact(url.toString()));
    return body;
  }

  /** As in the JDK client, a header asked for before the response reads the response, and a failure to do so reads as absent. */
  private boolean hasResponse() {
    try {
      readResponse();
      return true;
    } catch (final IOException e) {
      return false;
    }
  }

  @Override
  public String getHeaderField(final String name) {
    return name != null && hasResponse() ? getStoredHeader(name) : null;
  }

  @Override
  public String getHeaderField(final int n) {
    return hasResponse() && n >= 0 && n < headerValues.size() ? headerValues.get(n) : null;
  }

  @Override
  public String getHeaderFieldKey(final int n) {
    return hasResponse() && n >= 0 && n < headerNames.size() ? headerNames.get(n) : null;
  }

  @Override
  public Map<String, List<String>> getHeaderFields() {
    if (!hasResponse())
      return Collections.emptyMap();
    final Map<String, List<String>> fields = new LinkedHashMap<>();
    for (int i = 0; i < headerNames.size(); i++)
      fields.computeIfAbsent(headerNames.get(i), k -> new ArrayList<>()).add(headerValues.get(i));
    return Collections.unmodifiableMap(fields);
  }

  @Override
  public boolean usingProxy() {
    return false;
  }

  @Override
  public void disconnect() {
    if (socket != null)
      try {
        socket.close();
      } catch (final IOException ignored) {
        // Nothing is read from it anymore
      }
  }

  /** The body of the response: a known length, chunked, or up to the end of the connection. */
  private final class Body extends InputStream {
    private final boolean chunked;
    /** What is left of the body, or of the current chunk. Negative when the body ends with the connection. */
    private       long    remaining;
    private       boolean insideChunks;
    private       boolean finished;
    private       boolean closed;

    private Body(final boolean chunked, final long length) {
      this.chunked = chunked;
      this.remaining = length;
    }

    @Override
    public int read() throws IOException {
      final byte[] single = new byte[1];
      return read(single, 0, 1) == 1 ? single[0] & 0xFF : -1;
    }

    @Override
    public int read(final byte[] b, final int off, final int len) throws IOException {
      Objects.checkFromIndexSize(off, len, b.length);
      if (closed)
        throw new IOException("Stream closed");
      if (len == 0)
        return 0;
      if (finished || (remaining == 0 && !nextChunk()))
        return finish();

      final int read = input.read(b, off, remaining < 0 ? len : (int) Math.min(len, remaining));
      if (read < 0) {
        if (remaining < 0)
          return finish();
        throw new IOException("Premature EOF");
      }
      if (remaining > 0)
        remaining -= read;
      return read;
    }

    private int finish() {
      if (!finished) {
        finished = true;
        disconnect();
      }
      return -1;
    }

    /** Moves to the next chunk. Returns false at the end of the body. */
    private boolean nextChunk() throws IOException {
      if (!chunked)
        return false;
      if (insideChunks && !readLine(MAX_CHUNK_LINE_SIZE).isEmpty())
        throw new IOException("Invalid chunk in the response");
      insideChunks = true;

      final String line = readLine(MAX_CHUNK_LINE_SIZE);
      final int extension = line.indexOf(';');
      final String size = (extension < 0 ? line : line.substring(0, extension)).trim();
      if (size.isEmpty() || size.length() > 15 || !size.chars().allMatch(c -> c < 128 && Character.digit(c, 16) >= 0))
        throw new IOException("Invalid chunk size in the response");
      remaining = Long.parseLong(size, 16);
      if (remaining > 0)
        return true;

      // Trailing headers, not used
      int available = MAX_HEADER_SIZE;
      for (String trailer = readLine(available); !trailer.isEmpty(); trailer = readLine(available))
        available -= trailer.length() + 2;
      return false;
    }

    @Override
    public int available() throws IOException {
      // Zero at the start of a chunk: reading its size may have to wait
      if (closed || finished || remaining == 0)
        return 0;
      final int available = input.available();
      return remaining < 0 ? available : (int) Math.min(available, remaining);
    }

    @Override
    public void close() {
      closed = true;
      disconnect();
    }
  }
}
