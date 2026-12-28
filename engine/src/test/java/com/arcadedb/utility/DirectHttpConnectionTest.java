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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.sql.executor.ResultSet;

import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsExchange;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.ExtendedSSLSession;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A fetch with an address check connects to an address the check accepted, with the host name of the URL in the request and in
 * the TLS handshake, and reads the response as the JDK client does.
 *
 * @author lvca
 */
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class DirectHttpConnectionTest {
  // A name of a reserved domain, that no name server knows
  private static final String                 HOST              = "data.example.invalid";
  private static final Predicate<InetAddress> BLOCK_LINK_LOCAL  = InetAddress::isLinkLocalAddress;
  private static final String                 KEYSTORE_PASSWORD = "changeit";

  /** Runs in a child JVM, whose hosts file and DNS cache lifetime are set on the command line. */
  public static final class FetchProbe {
    public static void main(final String[] args) throws Exception {
      final Path hosts = Path.of(System.getProperty("jdk.net.hosts.file"));

      final HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
      server.createContext("/", exchange -> {
        exchange.sendResponseHeaders(200, 7);
        exchange.getResponseBody().write("content".getBytes(StandardCharsets.UTF_8));
        exchange.close();
      });
      server.start();
      try {
        final AtomicReference<InetAddress> checked = new AtomicReference<>();
        final HttpURLConnection connection = SafeHttpFetcher.open("http://" + HOST + ":" + server.getAddress().getPort() + "/",
            address -> {
              checked.set(address);
              updateHosts(hosts);
              return false;
            }, "TEST", 0, 2_000, 10_000);
        try (final InputStream in = connection.getInputStream()) {
          System.out.println("RESULT=" + checked.get().getHostAddress() + " " + new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
      } catch (final IOException e) {
        System.out.println("RESULT=" + e);
      } finally {
        server.stop(0);
      }
    }

    private static void updateHosts(final Path hosts) {
      try {
        Files.writeString(hosts, "127.0.0.2 " + HOST + "\n");
        final Thread other = new Thread(() -> {
          try {
            while (!InetAddress.getByName(HOST).getHostAddress().equals("127.0.0.2"))
              Thread.sleep(50);
          } catch (final Exception e) {
            throw new IllegalStateException(e);
          }
        });
        other.start();
        other.join();
      } catch (final Exception e) {
        throw new IllegalStateException(e);
      }
    }
  }

  @Test
  void connectsToTheAddressThatWasChecked(@TempDir final Path dir) throws Exception {
    final Path hosts = dir.resolve("hosts");
    Files.writeString(hosts, "127.0.0.1 " + HOST + "\n");
    final File output = dir.resolve("output").toFile();

    final ProcessBuilder builder = new ProcessBuilder(System.getProperty("java.home") + File.separator + "bin" + File.separator + "java",
        "-Djdk.net.hosts.file=" + hosts, "-Dsun.net.inetaddr.ttl=1", "-cp", System.getProperty("java.class.path"),
        FetchProbe.class.getName()).redirectErrorStream(true).redirectOutput(output);
    builder.environment().remove("JAVA_TOOL_OPTIONS");
    builder.environment().remove("JDK_JAVA_OPTIONS");
    builder.environment().remove("_JAVA_OPTIONS");
    final Process process = builder.start();
    if (!process.waitFor(120, TimeUnit.SECONDS)) {
      process.destroyForcibly();
      throw new AssertionError("the child JVM did not finish");
    }

    final String text = Files.readString(output.toPath(), StandardCharsets.UTF_8);
    assertThat(text.lines().filter(l -> l.startsWith("RESULT="))).as(text).containsExactly("RESULT=127.0.0.1 content");
  }

  @Test
  void sendsOneRequestOnOneConnection() throws Exception {
    final AtomicInteger connections = new AtomicInteger();
    // Closes every connection after the request, with no response
    try (final RawServer server = new RawServer("", connections, new ByteArrayOutputStream())) {
      assertThatThrownBy(() -> SafeHttpFetcher.open("http://127.0.0.1:" + server.port() + "/", BLOCK_LINK_LOCAL, "TEST"))
          .isInstanceOf(IOException.class).hasMessageContaining("Unexpected end of file");
    }
    assertThat(connections).hasValue(1);
  }

  @Test
  void sendsTheHostNameOfTheUrl() throws Exception {
    final ByteArrayOutputStream request = new ByteArrayOutputStream();
    try (final RawServer server = new RawServer("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nokIGNORED", new AtomicInteger(), request)) {
      final HttpURLConnection connection = connectionTo("http://user@" + HOST + ":" + server.port() + "?a=b%20c#part");
      assertThat(read(connection)).isEqualTo("ok");
      assertThat(connection.getContentLengthLong()).isEqualTo(2);
      assertThat(connection.getHeaderFields()).containsEntry("Content-Length", List.of("2"));
      assertThat(request.toString(StandardCharsets.UTF_8)).startsWith("GET /?a=b%20c HTTP/1.1\r\n")
          .contains("\r\nHost: " + HOST + ":" + server.port() + "\r\n").contains("\r\nConnection: close\r\n");
    }
  }

  @Test
  void readsEveryFormOfBody() throws Exception {
    assertThat(bodyOf("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4;x=y\r\nabcd\r\nA\r\n0123456789\r\n0\r\nTrailer: 1\r\n\r\n"))
        .isEqualTo("abcd0123456789");
    assertThat(bodyOf("HTTP/1.0 200 OK\r\n\r\nuntil the end")).isEqualTo("until the end");
    assertThat(bodyOf("HTTP/1.1 200\nContent-Length: 3\n\nabc")).isEqualTo("abc");
    assertThat(bodyOf("HTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx")).isEqualTo("x");
    assertThat(bodyOf("HTTP/1.1 200 OK\r\nContent-Length:\r\n 2\r\nX: a\r\n b\r\n\r\nabc")).isEqualTo("ab");
    assertThat(bodyOf("HTTP/1.1 204 No Content\r\n\r\n")).isEmpty();
    assertThat(bodyOf("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")).isEmpty();
  }

  @Test
  void chunksWinOverALengthAndBlankHeaderLinesAreIgnored() throws Exception {
    assertThat(bodyOf("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nabcd\r\n0\r\n\r\n"))
        .isEqualTo("abcd");
    assertThat(bodyOf("HTTP/1.1 200 OK\r\n   \r\nContent-Length: 2\r\n \r\n\r\nabcd")).isEqualTo("ab");
  }

  @Test
  void triesTheNextAddressWhenOneRefusesTheConnection() throws Exception {
    try (final RawServer server = new RawServer("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok", new AtomicInteger(),
        new ByteArrayOutputStream())) {
      final String url = "http://" + HOST + ":" + server.port() + "/";
      // Nothing listens on the port of the server at the IPv6 loopback address, whether the machine has one or not
      final InetAddress refusing = InetAddress.getByName("::1");
      final InetAddress answering = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
      assertThat(read(connectionTo(url, refusing, answering))).isEqualTo("ok");
      assertThatThrownBy(() -> read(connectionTo(url, refusing))).isInstanceOf(IOException.class);
    }
  }

  @Test
  void refusesAnIncompleteOrInvalidResponse() {
    assertThatThrownBy(() -> bodyOf("HTTP/1.1 103 Early Hints\r\n\r\n".repeat(100) + "HTTP/1.1 200 OK\r\n\r\n"))
        .isInstanceOf(IOException.class).hasMessageContaining("interim");
    assertThatThrownBy(() -> bodyOf("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1;" + "x".repeat(10_000) + "\r\na\r\n0\r\n\r\n"))
        .isInstanceOf(IOException.class).hasMessageContaining("too long");
    assertThatThrownBy(() -> bodyOf("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc")).isInstanceOf(IOException.class)
        .hasMessageContaining("Premature EOF");
    assertThatThrownBy(() -> bodyOf("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nabc")).isInstanceOf(IOException.class);
    assertThatThrownBy(() -> bodyOf("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n-5\r\nabcde\r\n0\r\n\r\n"))
        .isInstanceOf(IOException.class).hasMessageContaining("chunk size");
    for (final String length : List.of("Content-Length: abc", "Content-Length: -1", "Content-Length: 99999999999999999999",
        "Content-Length: 3\r\nContent-Length: 4"))
      assertThatThrownBy(() -> bodyOf("HTTP/1.1 200 OK\r\n" + length + "\r\n\r\nabc")).as(length).isInstanceOf(IOException.class)
          .hasMessageContaining("Content-Length");
    assertThatThrownBy(() -> bodyOf("SSH-2.0-server\r\n")).isInstanceOf(IOException.class).hasMessageContaining("Invalid HTTP response");
    assertThatThrownBy(() -> bodyOf("HTTP/1.1 200 OK\r\nX: " + "x".repeat(400 * 1024) + "\r\n\r\n")).isInstanceOf(IOException.class)
        .hasMessageContaining("too long");
  }

  @Test
  void theCertificateIsCheckedAgainstTheHostNameOfTheUrl(@TempDir final Path dir) throws Exception {
    final SSLContext context = contextWithCertificateFor(dir);
    final List<String> requestedNames = new CopyOnWriteArrayList<>();
    final List<String> protocols = new CopyOnWriteArrayList<>();

    final HttpsServer server = HttpsServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.setHttpsConfigurator(new HttpsConfigurator(context));
    server.createContext("/", exchange -> {
      ((ExtendedSSLSession) ((HttpsExchange) exchange).getSSLSession()).getRequestedServerNames()
          .forEach(name -> requestedNames.add(new String(name.getEncoded(), StandardCharsets.US_ASCII)));
      protocols.add(((HttpsExchange) exchange).getSSLSession().getProtocol());
      exchange.sendResponseHeaders(200, 6);
      exchange.getResponseBody().write("secure".getBytes(StandardCharsets.UTF_8));
      exchange.close();
    });
    server.start();

    final SSLSocketFactory previous = HttpsURLConnection.getDefaultSSLSocketFactory();
    HttpsURLConnection.setDefaultSSLSocketFactory(context.getSocketFactory());
    try {
      final int port = server.getAddress().getPort();
      assertThat(read(connectionTo("https://" + HOST + ":" + port + "/"))).isEqualTo("secure");
      assertThat(requestedNames).containsExactly(HOST);

      final String configured = System.getProperty("https.protocols");
      System.setProperty("https.protocols", "TLSv1.2");
      try {
        assertThat(read(connectionTo("https://" + HOST + ":" + port + "/"))).isEqualTo("secure");
      } finally {
        if (configured == null)
          System.clearProperty("https.protocols");
        else
          System.setProperty("https.protocols", configured);
      }
      assertThat(protocols).hasSize(2).last().isEqualTo("TLSv1.2");

      // The same trusted certificate does not match another name, nor the address the connection is made to
      assertThatThrownBy(() -> read(connectionTo("https://other.example.invalid:" + port + "/"))).isInstanceOf(SSLException.class);
      assertThatThrownBy(() -> read(connectionTo("https://127.0.0.1:" + port + "/"))).isInstanceOf(SSLException.class);
    } finally {
      HttpsURLConnection.setDefaultSSLSocketFactory(previous);
      server.stop(0);
    }
  }

  @Test
  void aProxyIsUsedOnlyWithoutAnAddressCheck() throws Exception {
    final List<String> proxied = new CopyOnWriteArrayList<>();
    final HttpServer proxy = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    proxy.createContext("/", exchange -> {
      proxied.add(exchange.getRequestURI().toString());
      exchange.sendResponseHeaders(200, 4);
      exchange.getResponseBody().write("a,b\n".getBytes(StandardCharsets.UTF_8));
      exchange.close();
    });
    proxy.start();

    final ProxySelector previous = ProxySelector.getDefault();
    ProxySelector.setDefault(selecting(new Proxy(Proxy.Type.HTTP, proxy.getAddress())));
    final String url = "http://" + HOST + "/data.csv";
    try (final DatabaseFactory factory = new DatabaseFactory("target/databases/DirectHttpConnectionTest")) {
      if (factory.exists())
        factory.open().drop();
      final Database database = factory.create();
      try {
        assertThatThrownBy(() -> SafeHttpFetcher.open(url, BLOCK_LINK_LOCAL, "TEST")).isInstanceOf(SecurityException.class)
            .hasMessageContaining(HOST).hasMessageContaining("proxy");

        assertThatThrownBy(() -> loadCsv(database, url)).hasStackTraceContaining("through a proxy");
        assertThat(proxied).isEmpty();

        database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_BLOCKED_IP_RANGES, "");
        assertThat(loadCsv(database, url)).isEqualTo(1);
        assertThat(proxied).containsExactly(url);
      } finally {
        database.drop();
      }

      // A selector that answers with a direct connection does not change the fetch
      ProxySelector.setDefault(selecting(Proxy.NO_PROXY));
      final HttpURLConnection direct = SafeHttpFetcher.open("http://127.0.0.1:" + proxy.getAddress().getPort() + "/direct",
          BLOCK_LINK_LOCAL, "TEST");
      assertThat(read(direct)).isEqualTo("a,b\n");
    } finally {
      ProxySelector.setDefault(previous);
      proxy.stop(0);
    }
  }

  private static long loadCsv(final Database database, final String url) {
    try (final ResultSet result = database.query("opencypher", "LOAD CSV FROM '" + url + "' AS row RETURN row")) {
      return result.stream().count();
    }
  }

  private static ProxySelector selecting(final Proxy proxy) {
    return new ProxySelector() {
      @Override
      public List<Proxy> select(final URI uri) {
        return List.of(proxy);
      }

      @Override
      public void connectFailed(final URI uri, final SocketAddress address, final IOException e) {
        // Nothing to remember
      }
    };
  }

  private static String bodyOf(final String response) throws IOException {
    try (final RawServer server = new RawServer(response, new AtomicInteger(), new ByteArrayOutputStream())) {
      return read(connectionTo("http://" + HOST + ":" + server.port() + "/"));
    }
  }

  private static HttpURLConnection connectionTo(final String url) throws IOException {
    return connectionTo(url, InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 }));
  }

  private static HttpURLConnection connectionTo(final String url, final InetAddress... addresses) throws IOException {
    final HttpURLConnection connection = new DirectHttpConnection(new URL(url), addresses);
    connection.setConnectTimeout(30_000);
    connection.setReadTimeout(30_000);
    return connection;
  }

  private static String read(final HttpURLConnection connection) throws IOException {
    try (final InputStream in = connection.getInputStream()) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  private static SSLContext contextWithCertificateFor(final Path dir) throws Exception {
    final Path file = dir.resolve("keystore.p12");
    final Process keytool = new ProcessBuilder(System.getProperty("java.home") + File.separator + "bin" + File.separator + "keytool",
        "-genkeypair", "-alias", "test", "-keyalg", "RSA", "-keysize", "2048", "-validity", "30", "-dname", "CN=" + HOST, "-ext",
        "san=dns:" + HOST, "-keystore", file.toString(), "-storepass", KEYSTORE_PASSWORD, "-storetype", "PKCS12")
        .redirectErrorStream(true).redirectOutput(dir.resolve("keytool.out").toFile()).start();
    assertThat(keytool.waitFor()).isZero();

    final KeyStore store = KeyStore.getInstance("PKCS12");
    try (final InputStream in = Files.newInputStream(file)) {
      store.load(in, KEYSTORE_PASSWORD.toCharArray());
    }
    final KeyStore trusted = KeyStore.getInstance("PKCS12");
    trusted.load(null, null);
    trusted.setCertificateEntry("test", store.getCertificate("test"));

    final KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keys.init(store, KEYSTORE_PASSWORD.toCharArray());
    final TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    trust.init(trusted);
    final SSLContext context = SSLContext.getInstance("TLS");
    context.init(keys.getKeyManagers(), trust.getTrustManagers(), null);
    return context;
  }

  /** Reads the header of each request, answers with fixed bytes and closes the connection. */
  private static final class RawServer implements AutoCloseable {
    private final ServerSocket socket = new ServerSocket(0, 50, InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 }));

    private RawServer(final String response, final AtomicInteger connections, final ByteArrayOutputStream request) throws IOException {
      Thread.ofPlatform().daemon().start(() -> {
        while (!socket.isClosed())
          try (final Socket client = socket.accept()) {
            connections.incrementAndGet();
            final InputStream in = client.getInputStream();
            int lineLength = -1;
            for (int c = in.read(); c >= 0; c = in.read()) {
              request.write(c);
              if (c == '\n') {
                if (lineLength == 0)
                  break;
                lineLength = 0;
              } else if (c != '\r')
                lineLength = Math.max(lineLength, 0) + 1;
            }
            client.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
          } catch (final IOException e) {
            // The client went away, or the test is over
          }
      });
    }

    private int port() {
      return socket.getLocalPort();
    }

    @Override
    public void close() throws IOException {
      socket.close();
    }
  }
}
