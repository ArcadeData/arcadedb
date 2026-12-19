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
package com.arcadedb.server.http.handler;

import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BackupRefusedException;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.http.Http2StreamReset;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.HeaderMap;
import io.undertow.util.HeaderValues;
import io.undertow.util.Headers;
import io.undertow.util.Methods;
import io.undertow.util.StatusCodes;
import org.xnio.IoUtils;

import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Objects;
import java.util.function.UnaryOperator;
import java.util.logging.Level;

/**
 * {@code GET} and {@code DELETE /api/v1/server/backups/{database}/{archive}}: downloads or removes a backup archive of THIS node (issue
 * #15629). An archive is on the node that wrote it, which {@code trigger backup} names, so neither method is ever forwarded to the
 * leader. Root only.
 * <p>
 * The archive is streamed through one buffer of {@link #BUFFER_SIZE} bytes, whatever its size. The length is taken from the open file
 * and announced before the first byte, so a transfer that ends early is always visible to the client: the connection is closed in place
 * of ending the response. A file that is deleted meanwhile is still served whole, since it stays open.
 * <p>
 * One byte range is supported, for a client that resumes a download. {@code ETag} is the SHA-256 of the archive, when its backup
 * recorded one, so {@code If-Range} resumes only the archive the first part came from.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class BackupArchiveHandler extends AbstractServerHttpHandler {
  private static final String PATH_PREFIX   = "/server/backups/";
  private static final int    BUFFER_SIZE   = 64 * 1024;
  private static final int    MAX_OPENINGS  = 3;
  private static final String RANGE_UNIT    = "bytes=";
  /** The answer of {@link #parseRange} to a valid range that selects no byte of the archive. */
  private static final long[] UNSATISFIABLE = new long[0];

  /** Test seam: wraps the channel an archive is read through. Always null in production. */
  static volatile UnaryOperator<SeekableByteChannel> channelWrapperForTesting;

  private final ServerControlPlane controlPlane;

  public BackupArchiveHandler(final HttpServer httpServer) {
    super(httpServer);
    this.controlPlane = new ServerControlPlane(httpServer.getServer());
  }

  /** Every request does blocking file I/O. The variant without the exchange stays false: it would also buffer a request body nobody reads. */
  @Override
  protected boolean mustExecuteOnWorkerThread(final HttpServerExchange exchange) {
    return true;
  }

  @Override
  protected ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user, final JSONObject payload)
      throws IOException {
    checkRootUser(user);

    // Read off the path, which Undertow decoded once, and not from the template parameters: those end at a '?' of the decoded path, so
    // "a.zip%3Fb.zip" would name a.zip, and their copy among the query parameters comes after what the client put there. An encoded slash
    // is left encoded by Undertow, so every slash here is a separator; one too many stays in the archive name, which refuses it
    final String path = exchange.getRelativePath();
    final int separator = path.indexOf('/', PATH_PREFIX.length());
    if (!path.startsWith(PATH_PREFIX) || separator < 0)
      return notFound();
    final String databaseName = path.substring(PATH_PREFIX.length(), separator);
    final String archiveName = path.substring(separator + 1);

    try {
      httpServer.getServer().checkDatabaseNameIsValid(databaseName);
    } catch (final IllegalArgumentException e) {
      return notFound();
    }

    final boolean delete = Methods.DELETE.equals(exchange.getRequestMethod());
    try {
      return delete ? delete(exchange, user, databaseName, archiveName) : download(exchange, user, databaseName, archiveName);
    } catch (final IOException | CommandExecutionException e) {
      // Answered here because the message of a file system error is the path of the file
      LogManager.instance().log(this, Level.SEVERE, "Cannot %s backup archive '%s' of database '%s'", e, delete ? "delete" : "read",
          printable(archiveName), printable(databaseName));
      return new ExecutionResponse(StatusCodes.INTERNAL_SERVER_ERROR,
          error2json(delete ? "Cannot delete the backup archive" : "Cannot read the backup archive",
              "The log of the server has the cause", null, null, null));
    }
  }

  private ExecutionResponse delete(final HttpServerExchange exchange, final ServerSecurityUser user, final String databaseName,
      final String archiveName) {
    final JSONObject result;
    try {
      if (Files.isSymbolicLink(controlPlane.resolveBackupFile(databaseName, archiveName)))
        return notFound();
      result = controlPlane.deleteBackup(databaseName, archiveName);
    } catch (final BackupRefusedException | InvalidPathException e) {
      return notFound();
    } catch (final CommandExecutionException e) {
      // Gone between the resolution of the name and the deletion: another client or the retention was faster
      if (e.getCause() instanceof NoSuchFileException)
        return notFound();
      throw e;
    }

    LogManager.instance().log(this, Level.INFO, "Backup archive deleted: user '%s', database '%s', archive '%s', remote address %s",
        printable(user.getName()), printable(databaseName), printable(archiveName), printable(String.valueOf(exchange.getSourceAddress())));
    return new ExecutionResponse(StatusCodes.OK, result.toString());
  }

  private ExecutionResponse download(final HttpServerExchange exchange, final ServerSecurityUser user, final String databaseName,
      final String archiveName) throws IOException {
    final OpenArchive archive;
    try {
      archive = open(controlPlane.resolveBackupFile(databaseName, archiveName));
    } catch (final BackupRefusedException | InvalidPathException | NoSuchFileException e) {
      return notFound();
    }
    if (archive == null)
      return notFound();

    try (final SeekableByteChannel channel = archive.channel) {
      final long size = channel.size();
      final String etag = archive.digest != null ? "\"" + archive.digest + "\"" : null;

      final boolean head = Methods.HEAD.equals(exchange.getRequestMethod());
      final long[] range = head ? null : requestedRange(exchange, size, etag);
      if (range == UNSATISFIABLE)
        return new ExecutionResponse(StatusCodes.REQUEST_RANGE_NOT_SATISFIABLE,
            error2json("The requested range is outside the backup archive", null, null, null, null))
            .setHeader(Headers.CONTENT_RANGE_STRING, "bytes */" + size);

      final long start = range != null ? range[0] : 0;
      final long length = range != null ? range[1] - start + 1 : size;

      final HeaderMap headers = exchange.getResponseHeaders();
      headers.put(Headers.CONTENT_TYPE, "application/zip");
      headers.put(Headers.CONTENT_LENGTH, length);
      headers.put(Headers.ACCEPT_RANGES, "bytes");
      headers.put(Headers.CONTENT_DISPOSITION, contentDisposition(archiveName));
      if (etag != null)
        headers.put(Headers.ETAG, etag);
      if (range != null)
        headers.put(Headers.CONTENT_RANGE, "bytes " + start + "-" + range[1] + "/" + size);
      exchange.setStatusCode(range != null ? StatusCodes.PARTIAL_CONTENT : StatusCodes.OK);

      if (!head)
        stream(exchange, channel, start, length, user, databaseName, archiveName);
    }
    // Written already
    return null;
  }

  /** An open archive and its digest, null when there is none that is known to be of these bytes. */
  private record OpenArchive(SeekableByteChannel channel, String digest) {
  }

  /**
   * Opens the archive and reads its digest, which is in another file: a backup with {@code -o} may replace both in between. Such a backup
   * removes the old digest, then replaces the archive, then writes the new digest, so a digest that was read while the archive at the
   * path stayed the one that was opened is its own. Otherwise the archive is opened again, and after {@link #MAX_OPENINGS} times it is
   * served without a digest.
   *
   * @return null when there is no regular file at the path: an archive is never read through a symbolic link
   */
  private static OpenArchive open(final Path archive) throws IOException {
    for (int opening = 1; ; opening++) {
      final BasicFileAttributes before = attributesOf(archive);
      if (!before.isRegularFile())
        return null;

      final SeekableByteChannel channel = openChannel(archive);
      try {
        final String digest = ServerControlPlane.readBackupDigest(archive);
        if (digest == null || isSameFile(before, archive))
          return new OpenArchive(channel, digest);
        if (opening == MAX_OPENINGS)
          return new OpenArchive(channel, null);
      } catch (final IOException | RuntimeException e) {
        IoUtils.safeClose(channel);
        throw e;
      }
      channel.close();
    }
  }

  private static BasicFileAttributes attributesOf(final Path archive) throws IOException {
    return Files.readAttributes(archive, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
  }

  /** Whether the file at the path is still the one {@code before} describes. The file key is null where the file system has none. */
  private static boolean isSameFile(final BasicFileAttributes before, final Path archive) throws IOException {
    final BasicFileAttributes now;
    try {
      now = attributesOf(archive);
    } catch (final NoSuchFileException e) {
      return false;
    }
    return Objects.equals(before.fileKey(), now.fileKey()) && before.size() == now.size()
        && before.lastModifiedTime().equals(now.lastModifiedTime());
  }

  private static SeekableByteChannel openChannel(final Path archive) throws IOException {
    final SeekableByteChannel channel = FileChannel.open(archive, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
    final UnaryOperator<SeekableByteChannel> wrapper = channelWrapperForTesting;
    return wrapper != null ? wrapper.apply(channel) : channel;
  }

  /**
   * Sends {@code length} bytes of the archive from {@code start}, and logs the download when it ends, however it ends.
   * <p>
   * The output stream is closed here only when every byte was written. On any failure the response is aborted first, because Undertow
   * ends an exchange whose stream is still open as if the response were complete. The headers of an HTTP/1.1 answer go out before the
   * first read: a client that received nothing before the connection ends may silently send the request again.
   */
  private void stream(final HttpServerExchange exchange, final SeekableByteChannel channel, final long start, final long length,
      final ServerSecurityUser user, final String databaseName, final String archiveName) {
    final String remoteAddress = String.valueOf(exchange.getSourceAddress());
    long sent = 0;
    boolean completed = false;
    String failure = "server error";
    try {
      channel.position(start);
      final OutputStream out = streamedResponseOutput(exchange, () -> "the download of backup archive '" + printable(archiveName) + "'");
      out.flush();
      final byte[] bytes = new byte[BUFFER_SIZE];
      final ByteBuffer buffer = ByteBuffer.wrap(bytes);
      while (sent < length) {
        buffer.clear().limit((int) Math.min(BUFFER_SIZE, length - sent));
        final int read = channel.read(buffer);
        if (read < 0)
          throw new EOFException("the archive became shorter during the download");
        out.write(bytes, 0, read);
        sent += read;
      }
      out.close();
      completed = true;
    } catch (final IOException e) {
      // The client went away or stopped reading, or the archive cannot be read to its end. The response has started, so there is no
      // error to answer: the line below says what happened
      failure = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
    } finally {
      if (!completed)
        Http2StreamReset.abortResponse(exchange);
      LogManager.instance().log(this, Level.INFO,
          "Backup archive download %s: user '%s', database '%s', archive '%s', remote address %s, sent %d of %d bytes",
          completed ? "completed" : "not completed (" + printable(failure) + ")", printable(user.getName()), printable(databaseName),
          printable(archiveName), printable(remoteAddress), sent, length);
    }
  }

  /**
   * The range to answer with as its first and last position, {@link #UNSATISFIABLE}, or null for the whole archive: no range, several
   * of them, one that is not valid, or an {@code If-Range} that does not name this archive (a date never does, none is sent).
   */
  private static long[] requestedRange(final HttpServerExchange exchange, final long size, final String etag) {
    final HeaderValues ranges = exchange.getRequestHeaders().get(Headers.RANGE);
    if (ranges == null || ranges.size() != 1)
      return null;
    final String ifRange = exchange.getRequestHeaders().getFirst(Headers.IF_RANGE);
    if (ifRange != null && !ifRange.trim().equals(etag))
      return null;
    return parseRange(ranges.getFirst().trim(), size);
  }

  /** Parses {@code bytes=first-last}, {@code bytes=first-} and {@code bytes=-suffixLength}. */
  private static long[] parseRange(final String header, final long size) {
    if (!header.regionMatches(true, 0, RANGE_UNIT, 0, RANGE_UNIT.length()))
      return null;
    final String spec = header.substring(RANGE_UNIT.length()).trim();
    final int dash = spec.indexOf('-');
    if (dash < 0)
      return null;

    final String first = spec.substring(0, dash);
    final String last = spec.substring(dash + 1);
    if (!isNumberOrEmpty(first) || !isNumberOrEmpty(last) || first.isEmpty() && last.isEmpty())
      return null;

    if (first.isEmpty()) {
      final long suffix = Math.min(toPosition(last), size);
      return suffix == 0 ? UNSATISFIABLE : new long[] { size - suffix, size - 1 };
    }

    final long start = toPosition(first);
    final long end = last.isEmpty() ? Long.MAX_VALUE : toPosition(last);
    if (end < start)
      return null;
    return start >= size ? UNSATISFIABLE : new long[] { start, Math.min(end, size - 1) };
  }

  private static boolean isNumberOrEmpty(final String text) {
    for (int i = 0; i < text.length(); i++)
      if (text.charAt(i) < '0' || text.charAt(i) > '9')
        return false;
    return true;
  }

  /** The value of a string of digits. One too large for a long is past the end of any archive. */
  private static long toPosition(final String digits) {
    try {
      return Long.parseLong(digits);
    } catch (final NumberFormatException e) {
      return Long.MAX_VALUE;
    }
  }

  /**
   * The name is chosen by whoever ran BACKUP DATABASE. What cannot stand in a quoted string as it is gets replaced there, and the exact
   * name is added percent-encoded (RFC 6266).
   */
  private static String contentDisposition(final String archiveName) {
    final StringBuilder quoted = new StringBuilder(archiveName.length());
    for (int i = 0; i < archiveName.length(); i++) {
      final char c = archiveName.charAt(i);
      quoted.append(c < 0x20 || c > 0x7E || c == '"' || c == '\\' ? '_' : c);
    }
    final String header = "attachment; filename=\"" + quoted + "\"";
    if (archiveName.contentEquals(quoted))
      return header;

    final StringBuilder encoded = new StringBuilder(archiveName.length() * 3);
    for (final byte b : archiveName.getBytes(StandardCharsets.UTF_8))
      if (b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '-' || b == '.' || b == '_')
        encoded.append((char) b);
      else
        encoded.append('%').append(Character.toUpperCase(Character.forDigit(b >> 4 & 0xF, 16)))
            .append(Character.toUpperCase(Character.forDigit(b & 0xF, 16)));
    return header + "; filename*=UTF-8''" + encoded;
  }

  /** The text as it can stand between single quotes in a log line: without what ends the line or drives a terminal, and quotes escaped. */
  private static String printable(final String text) {
    final StringBuilder result = new StringBuilder(text.length() + 8);
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      if (c == '\'' || c == '\\')
        result.append('\\').append(c);
      else
        result.append(Character.isISOControl(c) || c == 0x2028 || c == 0x2029 ? '?' : c);
    }
    return result.toString();
  }

  /** The same answer for a name that is refused and for an archive that is not there, with nothing of this node's file system in it. */
  private ExecutionResponse notFound() {
    return new ExecutionResponse(StatusCodes.NOT_FOUND, error2json("Backup archive not found", null, null, null, null));
  }
}
