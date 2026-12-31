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
import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.log.LogManager;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileDescriptor;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.UnsupportedEncodingException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.math.BigDecimal;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.zip.GZIPOutputStream;

public class FileUtils {
  public static final int    KILOBYTE = 1024;
  public static final int    MEGABYTE = 1048576;
  public static final int    GIGABYTE = 1073741824;
  public static final long   TERABYTE = 1099511627776L;
  public static final String UTF8_BOM = "\uFEFF";
  private static final BigDecimal LONG_MAX = BigDecimal.valueOf(Long.MAX_VALUE);
  private static final BigDecimal LONG_MIN = BigDecimal.valueOf(Long.MIN_VALUE);
  /** Integer digits past which a decimal size mantissa is out of the long range whatever the unit (a long has 19). */
  private static final int        MAX_INTEGER_DIGITS = 40;

  // Suffix of the staging file of an atomic write, see atomicWriteFile() and deleteAtomicWriteLeftovers()
  private static final String TEMP_FILE_SUFFIX = ".tmp";

  /** One warning per JVM when the file store cannot replace files atomically (see {@link #publishAtomically}). */
  private static final AtomicBoolean NON_ATOMIC_MOVE_REPORTED   = new AtomicBoolean();
  /** One warning per JVM when the platform cannot fsync a directory (see {@link #forceDirectory}). */
  private static final AtomicBoolean NO_DIRECTORY_SYNC_REPORTED = new AtomicBoolean();
  /**
   * Whether this platform has no way to fsync a directory at all, which is Windows: a directory is not a file
   * there, so opening one as a channel throws and no equivalent call exists.
   * <p>
   * Decided ONCE, from the platform itself, rather than latched the first time an open happens to fail. Inferring
   * it from a failure would let ONE uncooperative directory - a network mount, a directory with unusual
   * permissions - turn off the fsync for every other database in the JVM, silently dropping the machine-crash
   * guarantee everywhere on the evidence of a single call (code review on PR #7855). A non-Windows file store
   * that still refuses simply pays one exception per publish and is logged; that cost is local to it.
   */
  private static final boolean       NO_DIRECTORY_SYNC_ON_THIS_PLATFORM =
      System.getProperty("os.name", "").toLowerCase(Locale.ENGLISH).contains("win");

  /**
   * Test-only hook (issue #11514): when set, receives the published name of every file this class is about to fsync through
   * {@link #atomicWriteFile} or {@link #syncFile}, so a test can count the flushes a write costs without mocking the JDK. Only
   * called while {@link GlobalConfiguration#FILE_SYNC} is on, which is when the flush really happens.
   */
  public static volatile Consumer<Path> TEST_FILE_SYNC_HOOK;

  /**
   * Whether {@code path} names {@code directory} itself or something inside it, as the file system will resolve them: both
   * are resolved one name at a time, so a {@code ..} cannot step out and a symbolic link cannot lead out either, whatever
   * order they come in. Neither has to exist.
   * <p>
   * The answer holds for the file system as it is now: a link put in place after the check and before the caller creates
   * the directory is not seen. Doing that needs write access inside {@code directory} already, which is what the check
   * grants, so it gains nothing a caller could not do anyway.
   */
  public static boolean isInsideDirectory(final String path, final String directory) {
    if (path == null || directory == null || path.isBlank() || directory.isBlank())
      return false;
    try {
      return resolveAsTheFileSystemDoes(Path.of(path)).startsWith(resolveAsTheFileSystemDoes(Path.of(directory)));
    } catch (final IOException | InvalidPathException e) {
      return false;
    }
  }

  /**
   * {@code path} made absolute and resolved name by name, in the order the file system resolves it. A name that exists is
   * replaced by its real path BEFORE the next name applies, so in {@code allowed/link/../x} the {@code ..} steps up from the
   * target of {@code link}, as the file system does, and not back into {@code allowed}, as a lexical
   * {@link Path#normalize()} would conclude. A name that does not exist is not a link and is kept as it is. A link whose
   * target does not exist is refused, since what it would lead to cannot be told.
   */
  private static Path resolveAsTheFileSystemDoes(final Path path) throws IOException {
    final Path absolute = path.toAbsolutePath();
    Path current = absolute.getRoot();
    for (final Path element : absolute) {
      final String name = element.toString();
      if (name.equals("."))
        continue;
      if (name.equals("..")) {
        final Path parent = current.getParent();
        if (parent != null)
          current = parent;
        continue;
      }
      current = current.resolve(name);
      if (Files.exists(current))
        current = current.toRealPath();
      else if (Files.isSymbolicLink(current))
        throw new IOException("Symbolic link '" + current + "' leads to a path that does not exist");
    }
    return current;
  }

  public static String getStringContent(final Object iValue) {
    if (iValue == null)
      return null;

    final String s = iValue.toString();

    if (s == null)
      return null;

    if (s.length() > 1 && (s.charAt(0) == '\'' && s.charAt(s.length() - 1) == '\''
        || s.charAt(0) == '"' && s.charAt(s.length() - 1) == '"'))
      return s.substring(1, s.length() - 1);

    if (s.length() > 1 && (s.charAt(0) == '`' && s.charAt(s.length() - 1) == '`'))
      return s.substring(1, s.length() - 1);

    return s;
  }

  public static boolean isLong(final String text) {
    boolean isLong = true;
    final int size = text.length();
    for (int i = 0; i < size && isLong; i++) {
      final char c = text.charAt(i);
      isLong = isLong & (c >= '0' && c <= '9');
    }
    return isLong;
  }

  public static long getSizeAsNumber(final Object iSize) {
    if (iSize == null)
      throw new IllegalArgumentException("Size is null");

    if (iSize instanceof Number number)
      return number.longValue();

    String size = iSize.toString();

    boolean number = true;
    for (int i = size.length() - 1; i >= 0; --i) {
      final char c = size.charAt(i);
      if (!Character.isDigit(c)) {
        if (i > 0 || (c != '-' && c != '+'))
          number = false;
        break;
      }
    }

    if (number)
      return string2number(size).longValue();
    else {
      size = size.toUpperCase(Locale.ENGLISH);
      int pos = size.indexOf("KB");
      if (pos > -1)
        return scaled(size.substring(0, pos), KILOBYTE);

      pos = size.indexOf("MB");
      if (pos > -1)
        return scaled(size.substring(0, pos), MEGABYTE);

      pos = size.indexOf("GB");
      if (pos > -1)
        return scaled(size.substring(0, pos), GIGABYTE);

      pos = size.indexOf("TB");
      if (pos > -1)
        return scaled(size.substring(0, pos), TERABYTE);

      pos = size.indexOf('B');
      if (pos > -1)
        return scaled(size.substring(0, pos), 1);

      pos = size.indexOf('%');
      if (pos > -1)
        return scaled(size.substring(0, pos), -1);

      // RE-THROW THE EXCEPTION
      throw new IllegalArgumentException("Size " + size + " has a unrecognizable format");
    }
  }

  /**
   * {@code mantissa * unit} as a long, truncated toward zero and saturated at the long range. The product is computed exactly: a
   * float mantissa rounds every size past 16 MiB to a multiple of a power of two ({@code 123456789B} read as 123456792, issue
   * #12991).
   */
  private static long scaled(final String mantissa, final long unit) {
    if (mantissa.indexOf('.') < 0) {
      // A WHOLE MANTISSA (THE COMMON CASE: "64MB", "123456789B", "50%") NEEDS NO BigDecimal: A LONG PRODUCT IS EXACT
      final long whole = Long.parseLong(mantissa);
      try {
        return Math.multiplyExact(whole, unit);
      } catch (final ArithmeticException e) {
        return (whole < 0) == (unit < 0) ? Long.MAX_VALUE : Long.MIN_VALUE;
      }
    }

    BigDecimal decimal;
    try {
      // THE DECIMAL TEXT IS PARSED DIRECTLY: GOING THROUGH A DOUBLE WOULD ROUND "9007199254740993.0" AND "0.99999999999999999"
      decimal = new BigDecimal(mantissa.trim());
    } catch (final NumberFormatException e) {
      // NOT PLAIN DECIMAL TEXT (E.G. "1.5f", HEX FLOAT): LET THE DOUBLE PARSER DECIDE
      final double value = Double.parseDouble(mantissa);
      if (!Double.isFinite(value))
        return (long) (value * unit);
      decimal = BigDecimal.valueOf(value);
    }

    // AN EXPONENT FAR OUTSIDE THE LONG RANGE ("1.0E999999999B") IS ANSWERED FROM ITS MAGNITUDE ALONE, SO THAT NO STEP BELOW CAN
    // BE ASKED TO EXPAND IT INTO DIGITS: THE UNIT IS AT MOST 2^40, 13 DIGITS
    if (decimal.signum() == 0)
      return 0;
    final long integerDigits = (long) decimal.precision() - decimal.scale();
    if (integerDigits > MAX_INTEGER_DIGITS)
      return (decimal.signum() < 0) == (unit < 0) ? Long.MAX_VALUE : Long.MIN_VALUE;
    if (integerDigits < -MAX_INTEGER_DIGITS)
      return 0;

    return decimal.multiply(BigDecimal.valueOf(unit)).min(LONG_MAX).max(LONG_MIN).longValue();
  }

  public static Number string2number(final String iText) {
    if (iText.indexOf('.') > -1)
      return Double.parseDouble(iText);
    else
      return Long.parseLong(iText);
  }

  public static String getSizeAsString(final long iSize) {
    final long[] dividers = { TERABYTE, GIGABYTE, MEGABYTE, KILOBYTE };
    final String[] units = { "TB", "GB", "MB", "KB" };
    for (int i = 0; i < dividers.length; i++) {
      if (iSize > dividers[i]) {
        return String.format(Locale.ENGLISH, "%2.2f%s", (float) iSize / dividers[i], units[i]);
      }
    }
    return iSize + "b";
  }

  public static void checkValidName(final String iFileName) throws IOException {
    // Reject both '/' and '\' on every platform (the OS/JVM treat both as separators) and the '.'/'..' directory sentinels.
    // The substring ".." is allowed inside a name (e.g. "a..b"); only a name equal to ".." is a traversal.
    if (iFileName == null || iFileName.isEmpty() || iFileName.indexOf('/') > -1 || iFileName.indexOf('\\') > -1
        || ".".equals(iFileName) || "..".equals(iFileName))
      throw new IOException("Invalid file name '" + iFileName + "'");
  }

  /**
   * The last path-separator index in {@code path}, checking both '/' and '\' rather than only this JVM's own
   * {@link File#separator}. A path built with a literal '/' (as a few storage components do, e.g.
   * {@code databasePath + "/dictionary"}) can still reach a lookup running where {@code File.separator} is '\',
   * and the reverse is equally possible - see issue #7586, where that mismatch left a directory prefix in a
   * component's parsed file name on Windows and, from there, nested a backup archive entry that should have sat
   * at the archive root.
   */
  public static int lastIndexOfSeparator(final String path) {
    return Math.max(path.lastIndexOf('/'), path.lastIndexOf('\\'));
  }

  /**
   * The last path segment of {@code path} - the part after {@link #lastIndexOfSeparator(String)} - regardless of
   * which separator convention built it.
   */
  public static String getFileNameFromPath(final String path) {
    final int pos = lastIndexOfSeparator(path);
    return pos > -1 ? path.substring(pos + 1) : path;
  }

  // A PATH THAT IS ITSELF A ROOT - "/" OR "C:/" - HAS NO LAST SEGMENT, SO THIS ANSWERS "". THAT IS THE HONEST
  // ANSWER AND IT IS WHAT LocalDatabase THEN USES AS THE DATABASE NAME, WHICH IS WHY A ROOT IS NOT A USABLE
  // DATABASE PATH ON EITHER PLATFORM. PRE-EXISTING FOR "/" AND UNCHANGED BY #7588: stripTrailingSeparator KEEPS A
  // ROOT'S SEPARATOR PRECISELY SO THE PATH STILL NAMES THE ROOT, RATHER THAN SILENTLY NAMING SOMETHING ELSE

  /**
   * Whether {@code path} ends with a path separator in EITHER convention, not only this JVM's own
   * {@link File#separator}. Same reason as {@link #lastIndexOfSeparator(String)}: a path an embedder, a
   * configuration file or an environment variable supplies is routinely written with {@code '/'} even on Windows,
   * and a check that only knows {@code '\'} answers "no separator" for one (issue #7588).
   */
  public static boolean endsWithSeparator(final String path) {
    return !path.isEmpty() && isSeparator(path.charAt(path.length() - 1));
  }

  /**
   * Whether {@code path} starts with a path separator in either convention - an absolute, root-relative path. Used
   * by the guards that refuse one, which must not be escapable by writing the path the other way round.
   */
  public static boolean startsWithSeparator(final String path) {
    return !path.isEmpty() && isSeparator(path.charAt(0));
  }

  /** Whether {@code c} is a path separator in either convention. */
  public static boolean isSeparator(final char c) {
    return c == '/' || c == '\\';
  }

  /**
   * {@code path} guaranteed to end with a separator, appending this JVM's {@link File#separator} only when it does
   * not already end with one of EITHER convention - so {@code "C:/data/"} on Windows stays as it is rather than
   * becoming {@code "C:/data/\"}.
   * <p>
   * Carries the same trade-off {@link #isSeparator(char)} does, in the other direction: a POSIX directory whose
   * name genuinely ENDS in a backslash is read as already separated and gets nothing appended, so a later
   * {@code directory + name} glues the two into one path segment instead of nesting them. Accepted for the same
   * reason - a backslash in a POSIX directory name is pathological, a '/'-written Windows path is everyday - and
   * noted here because the trade-off is not confined to the name-parsing side of it (PR #7755 review).
   */
  public static String appendSeparatorIfMissing(final String path) {
    return endsWithSeparator(path) ? path : path + File.separator;
  }

  /**
   * {@code path} without its trailing separator, in either convention, or unchanged when it has none.
   * <p>
   * A path that IS a root keeps its separator, because stripping it changes which directory the path names rather
   * than just tidying it. Two forms of root:
   * <ul>
   *   <li>the POSIX root {@code "/"} (and {@code "\\"}), which would otherwise become the empty string;</li>
   *   <li>a Windows DRIVE root, {@code "C:/"} or {@code "C:\\"}, which would otherwise become {@code "C:"} - and
   *   {@code "C:"} is drive-RELATIVE on Windows: it names the current directory on drive C:, not the volume root.
   *   {@code DatabaseFactory} keeps this value and {@code LocalDatabase} hands it to {@code new File(...)} and
   *   {@code Path.of(...)}, so the difference is which directory the database is opened in (PR #7755 review).</li>
   * </ul>
   */
  public static String stripTrailingSeparator(final String path) {
    if (!endsWithSeparator(path) || isRoot(path))
      return path;
    return path.substring(0, path.length() - 1);
  }

  /**
   * Whether {@code path} is ABSOLUTE in either platform's terms, regardless of which platform this JVM runs on:
   * it starts with a separator, or it is Windows drive-qualified ({@code "C:\\backup.zip"}, {@code "C:/backup.zip"}).
   * <p>
   * For the guards that refuse an absolute caller-supplied path. {@link #startsWithSeparator(String)} alone is not
   * that question on Windows: a drive-qualified path starts with a LETTER and is absolute all the same, so a guard
   * asking only about the leading separator lets it through (PR #7755 review).
   */
  public static boolean isAbsolutePath(final String path) {
    if (startsWithSeparator(path))
      return true;
    // DRIVE-QUALIFIED: A LETTER, A COLON, AND A SEPARATOR OR NOTHING. "C:backup.zip" IS DRIVE-RELATIVE RATHER THAN
    // ABSOLUTE, BUT IT IS STILL A PATH ON ANOTHER DRIVE, SO IT IS REFUSED TOO
    return path.length() >= 2 && path.charAt(1) == ':' && Character.isLetter(path.charAt(0));
  }

  /**
   * Whether {@code path} names a file-system root that its trailing separator is PART OF rather than trailing
   * punctuation on: {@code "/"}, {@code "\\"}, or a Windows drive root such as {@code "C:/"}.
   */
  private static boolean isRoot(final String path) {
    if (path.length() == 1)
      return true;
    // A DRIVE ROOT IS EXACTLY THREE CHARACTERS: A LETTER, A COLON AND THE SEPARATOR. "C:/data/" IS NOT ONE, AND ITS
    // TRAILING SEPARATOR IS THE ORDINARY KIND
    return path.length() == 3 && path.charAt(1) == ':' && Character.isLetter(path.charAt(0));
  }

  /**
   * Sums the sizes of the regular files under {@code directory}, reading each size from the attributes the walk already
   * fetched. Background work (columnar segment replacement, WAL segments) creates and removes files there all the time, so a
   * file or directory that disappears between being listed and being measured counts as 0 bytes instead of failing the sum
   * (issue #12825). A missing {@code directory} measures 0. Any other I/O error is thrown.
   */
  public static long getDirectorySize(final Path directory) throws IOException {
    final DirectorySizeVisitor visitor = new DirectorySizeVisitor();
    Files.walkFileTree(directory, visitor);
    return visitor.getTotal();
  }

  static class DirectorySizeVisitor extends SimpleFileVisitor<Path> {
    private long total;

    @Override
    public FileVisitResult visitFile(final Path file, final BasicFileAttributes attrs) throws IOException {
      if (attrs.isRegularFile())
        total += attrs.size();
      return FileVisitResult.CONTINUE;
    }

    @Override
    public FileVisitResult visitFileFailed(final Path file, final IOException exc) throws IOException {
      // REMOVED AFTER BEING LISTED: ITS ATTRIBUTES, OR THE DIRECTORY ITSELF, CANNOT BE OPENED ANY MORE
      if (exc instanceof NoSuchFileException)
        return FileVisitResult.CONTINUE;
      throw exc;
    }

    @Override
    public FileVisitResult postVisitDirectory(final Path dir, final IOException exc) throws IOException {
      // THE DIRECTORY WAS REMOVED WHILE ITS ENTRIES WERE BEING READ
      if (exc == null || exc instanceof NoSuchFileException)
        return FileVisitResult.CONTINUE;
      throw exc;
    }

    long getTotal() {
      return total;
    }
  }

  /**
   * Deletes a file, or a directory with what it contains. A symbolic link in the directory is removed as a link: its target is left
   * alone, and it is removed also when its target is gone. Only logs what it cannot delete.
   */
  public static void deleteRecursively(final File rootFile) {
    for (int attempt = 0; attempt < 3; attempt++) {
      try {
        // File.exists() follows a link, and answers false for one whose target is gone
        if (Files.exists(rootFile.toPath(), LinkOption.NOFOLLOW_LINKS)) {
          if (rootFile.isDirectory()) {
            final File[] files = rootFile.listFiles();
            if (files != null) {
              for (final File f : files) {
                if (f.isFile() || Files.isSymbolicLink(f.toPath())) {
                  Files.delete(Path.of(f.getAbsolutePath()));
                } else
                  deleteRecursively(f);
              }
            }
          }

          Files.delete(Path.of(rootFile.getAbsolutePath()));
        }

        break;

      } catch (final IOException e) {
//        if (System.getProperty("os.name").toLowerCase().contains("win")) {
//          // AVOID LOCKING UNDER WINDOWS
//          try {
//            LogManager.instance()
//                .log(rootFile, Level.WARNING, "Cannot delete directory '%s'. Forcing GC cleanup and try again (attempt=%d)", e, rootFile, attempt);
//            System.gc();
//            Thread.sleep(1000);
//          } catch (Exception ex) {
//            // IGNORE IT
//          }
//        } else
        LogManager.instance().log(rootFile, Level.WARNING, "Cannot delete directory '%s'", e, rootFile);
      }
    }
  }

  public static void deleteFolderIfEmpty(final File dir) {
    if (dir != null) {
      File[] files = dir.listFiles();
      if (files != null && files.length == 0) {
        deleteRecursively(dir);
      }
    }
  }

  public static boolean deleteFile(final File file) {
    for (int attempt = 0; attempt < 3; attempt++) {
      try {
        if (file.exists())
          Files.delete(file.toPath());
        return true;
      } catch (final IOException e) {
//        if (System.getProperty("os.name").toLowerCase().contains("win")) {
//          // AVOID LOCKING UNDER WINDOWS
//          try {
//            LogManager.instance().log(file, Level.WARNING, "Cannot delete file '%s'. Forcing GC cleanup and try again (attempt=%d)", e, file, attempt);
//            System.gc();
//            Thread.sleep(1000);
//          } catch (Exception ex) {
//            // IGNORE IT
//          }
//        } else
        LogManager.instance().log(file, Level.WARNING, "Cannot delete file '%s'", e, file);
      }
    }
    return false;
  }

  /**
   * Copies {@code source} over {@code destination}, replacing it when it exists. Delegates to {@link Files#copy} rather
   * than a single {@code FileChannel.transferTo}: that call moves at most the count it reports back, which most platforms
   * cap around 2GB, and the discarded return value used to leave a larger file silently truncated (issue #7112).
   */
  public static void copyFile(final File source, final File destination) throws IOException {
    Files.copy(source.toPath(), destination.toPath(), StandardCopyOption.REPLACE_EXISTING);
  }

  public static void copyDirectory(final File source, final File destination) throws IOException {
    if (!destination.exists())
      destination.mkdirs();

    for (final File f : source.listFiles()) {
      final File target = new File(destination.getAbsolutePath() + File.separator + f.getName());
      if (f.isFile())
        copyFile(f, target);
      else
        copyDirectory(f, target);
    }
  }

  public static String threadDump() {
    final StringBuilder dump = new StringBuilder();
    final ThreadMXBean threadMXBean = ManagementFactory.getThreadMXBean();
    final ThreadInfo[] threadInfos = threadMXBean.getThreadInfo(threadMXBean.getAllThreadIds(), 100);
    for (final ThreadInfo threadInfo : threadInfos) {
      dump.append('"');
      dump.append(threadInfo.getThreadName());
      dump.append("\" ");
      final Thread.State state = threadInfo.getThreadState();
      dump.append("\n   java.lang.Thread.State: ");
      dump.append(state);
      final StackTraceElement[] stackTraceElements = threadInfo.getStackTrace();
      for (final StackTraceElement stackTraceElement : stackTraceElements) {
        dump.append("\n        at ");
        dump.append(stackTraceElement);
      }
      dump.append("\n\n");
    }
    return dump.toString();
  }

  public static String readFileAsString(final File file, final String iCharset) throws IOException {
    try (final FileInputStream is = new FileInputStream(file)) {
      return readStreamAsString(is, iCharset, 0);
    }
  }

  public static String readFileAsString(final File file) throws IOException {
    return readFileAsString(file, "UTF8");
  }

  public static Binary readStreamAsBinary(final InputStream iStream) throws IOException {
    final Binary buffer = new Binary();

    final byte[] buf = new byte[1_000_000];
    int numRead;

    while ((numRead = iStream.read(buf)) != -1)
      buffer.putByteArray(buf, numRead);

    return buffer;
  }

  public static String readStreamAsString(final InputStream iStream) throws IOException {
    return readStreamAsString(iStream, "utf8", 0);
  }

  public static String readStreamAsString(final InputStream iStream, final String iCharset) throws IOException {
    return readStreamAsString(iStream, iCharset, 0);
  }

  public static String readStreamAsString(final InputStream iStream, final String iCharset, final long limit) throws IOException {
    final StringBuilder fileData = new StringBuilder(1000);
    try (final BufferedReader reader = new BufferedReader(new InputStreamReader(iStream, iCharset))) {
      final char[] buf = new char[1024];
      int numRead;

      while ((numRead = reader.read(buf)) != -1) {
        String readData = String.valueOf(buf, 0, numRead);

        if (fileData.length() == 0 && readData.startsWith(UTF8_BOM))
          // SKIP UTF-8 BOM IF ANY
          readData = readData.substring(1);

        if (limit > 0 && fileData.length() + readData.length() > limit) {
          // LIMIT REACHED
          fileData.append(readData, 0, (int) (limit - fileData.length()));
          break;
        } else
          fileData.append(readData);

        if (limit > 0 && fileData.length() >= limit)
          // LIMIT REACHED
          break;
      }
    }
    return fileData.toString();
  }

  public static void writeFile(final File iFile, final String iContent) throws IOException {
    try (final FileOutputStream fos = new FileOutputStream(iFile)) {
      writeContentToStream(fos, iContent);
    }
  }

  public static void writeContentToStream(final File file, final byte[] content) throws IOException {
    try (final FileOutputStream fos = new FileOutputStream(file)) {
      fos.write(content);
    }
  }

  /**
   * Writes {@code content} to {@code file} atomically: the bytes are first written to a sibling
   * temporary file (flushed and fsync'd), then moved onto the target with {@code ATOMIC_MOVE} so a
   * concurrent reader always sees either the previous complete file or the new complete file, never a
   * partial/spliced one. If a crash happens mid-write, the previous valid file is left untouched.
   * When the underlying filesystem cannot perform an atomic move, it falls back to a
   * {@code REPLACE_EXISTING} move (still a single rename, just without the cross-crash guarantee).
   * <p>
   * On a POSIX file system the published file is readable and writable by its owner only, whatever the mode of the file
   * it replaces. A file other users must read, and that holds no secret, goes through {@link #atomicWriteSharedFile}.
   * <p>
   * The parent directory is fsync'd after the rename, so the guarantee holds across a MACHINE crash and not only a
   * process one - the rename is directory metadata, and forcing the file does not make it durable (issue #7465). On
   * a platform that will not fsync a directory (Windows) the attempt is skipped; see {@link #forceDirectory}.
   *
   * @return {@code true} when the file was replaced by an atomic rename, {@code false} when the file store could not do
   * one and a plain replacing move was used instead (see {@link #publishAtomically})
   */
  public static boolean atomicWriteFile(final File file, final String content) throws IOException {
    return atomicWriteFile(file, content.getBytes(StandardCharsets.UTF_8));
  }

  /**
   * Atomically replaces a file with the supplied bytes, without decoding or re-encoding its content.
   * Callers holding text that is not already encoded should use {@link #atomicWriteFile(File, String)},
   * which encodes in UTF-8.
   *
   * @return {@code true} when the file was replaced by an atomic rename, see {@link #atomicWriteFile(File, String)}
   */
  public static boolean atomicWriteFile(final File file, final byte[] content) throws IOException {
    return atomicWriteFile(file, content, true, true, Access.PRIVATE, null);
  }

  /**
   * {@link #atomicWriteFile(File, String)} for a file that holds NO secret and that other OS users must be able to read,
   * like the schema (issue #15518). On a POSIX file system a replaced file keeps its permissions, and a new one gets
   * what any new file gets ({@code rw-rw-rw-} less the umask). {@link #atomicWriteFile} instead always publishes a file
   * only its owner can read, which is what a file holding credentials needs: use this one only after checking that no
   * secret can end up in the content.
   *
   * @return {@code true} when the file was replaced by an atomic rename, see {@link #atomicWriteFile(File, String)}
   */
  public static boolean atomicWriteSharedFile(final File file, final String content) throws IOException {
    return atomicWriteFile(file, content.getBytes(StandardCharsets.UTF_8), true, true, Access.SHARED, null);
  }

  /**
   * Gives {@code file} the permissions any new file gets ({@code rw-rw-rw-} less the umask), whatever they were, by
   * atomically replacing it with a copy of the same bytes. For a file created with {@link #createOwnerOnlyFile} whose content
   * turned out to hold no secret.
   */
  public static void atomicShareFile(final File file) throws IOException {
    atomicWriteFile(file, Files.readAllBytes(file.toPath()), true, true, Access.NEW_FILE, null);
  }

  /**
   * Creates an empty file that, on a POSIX file system, only its owner can open from the moment it exists. Narrowing a file
   * after creating it is not the same: whoever opened it before keeps reading what is written later.
   *
   * @return {@code false} when the file already exists, which is left as it is
   */
  public static boolean createOwnerOnlyFile(final File file) throws IOException {
    final Path path = file.toPath();
    try {
      if (path.getFileSystem().supportedFileAttributeViews().contains("posix"))
        Files.createFile(path, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
      else
        Files.createFile(path);
      return true;
    } catch (final FileAlreadyExistsException e) {
      return false;
    }
  }

  /** Who can read a file {@link #atomicWriteFile} publishes. */
  private enum Access {
    /** The owner only. */
    PRIVATE,
    /** The permissions of the replaced file, or those of any new file. */
    SHARED,
    /** The permissions of any new file, whatever those of the replaced one. */
    NEW_FILE,
    /** The permissions of the file being copied. */
    AS_SOURCE
  }

  private static boolean atomicWriteFile(final File file, final byte[] content, final boolean syncContent,
      final boolean syncDirectory, final Access access, final Path source) throws IOException {
    // Resolve to an absolute path so getParent() is never null for relative inputs (e.g. new
    // File("ai.json")); this keeps the temp file on the same file store as the target, which is
    // required for the ATOMIC_MOVE below to actually be atomic instead of falling back to a copy.
    final Path target = file.toPath().toAbsolutePath();
    final Path dir = target.getParent();
    createDirectoriesDurably(dir);

    final Set<PosixFilePermission> permissions = switch (access) {
      case PRIVATE, NEW_FILE -> null;
      case SHARED -> posixPermissionsOf(target);
      case AS_SOURCE -> posixPermissionsOf(source);
    };

    // THE NAME deleteAtomicWriteLeftovers() MATCHES: KEEP THE TWO IN STEP
    final String prefix = file.getName() + ".";
    // Without explicit attributes the temporary file is owner-only, and the rename keeps that mode. Asking for
    // rw-rw-rw- at creation is what lets the kernel apply the umask, which Java cannot read
    final boolean asAnyNewFile = access == Access.NEW_FILE || access == Access.SHARED && permissions == null;
    final Path tmp = asAnyNewFile && dir.getFileSystem().supportedFileAttributeViews().contains("posix") ?
        Files.createTempFile(dir, prefix, TEMP_FILE_SUFFIX, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-rw-rw-"))) :
        Files.createTempFile(dir, prefix, TEMP_FILE_SUFFIX);
    try {
      try (final FileOutputStream fos = new FileOutputStream(tmp.toFile())) {
        // After the open, so a read-only mode cannot refuse it, and before the fsync, which then covers the mode too
        if (permissions != null)
          setPosixPermissions(tmp, permissions, target);
        fos.write(content);
        fos.flush();
        if (syncContent)
          sync(fos.getFD(), target);
      }
      return publishAtomically(tmp, target, syncDirectory);
    } finally {
      Files.deleteIfExists(tmp);
    }
  }

  /** The POSIX permissions of {@code file}, or {@code null} when it does not exist or its file system has none. */
  private static Set<PosixFilePermission> posixPermissionsOf(final Path file) throws IOException {
    final PosixFileAttributeView view = Files.getFileAttributeView(file, PosixFileAttributeView.class);
    if (view == null)
      return null;
    try {
      return view.readAttributes().permissions();
    } catch (final NoSuchFileException e) {
      return null;
    }
  }

  /** Best effort: some mounts refuse to change a mode, and that must not stop the content from being written. */
  private static void setPosixPermissions(final Path tmp, final Set<PosixFilePermission> permissions, final Path target) {
    try {
      Files.setPosixFilePermissions(tmp, permissions);
    } catch (final IOException e) {
      LogManager.instance().log(FileUtils.class, Level.WARNING, "Cannot set the permissions of '%s': only its owner can read it (%s)",
          null, target, e.getMessage());
    }
  }

  /**
   * Publishes a byte-identical copy of {@code source} at {@code target} atomically, so a reader of
   * {@code target} sees either its previous complete content or the full copy, never a partial one, and
   * {@code source} is never unlinked in the process. As in {@link #atomicWriteFile(File, byte[])}, the parent
   * directory is fsync'd after the rename so the published name survives a power failure (issue #7465).
   * <p>
   * The copy is a real one: the source is read and the bytes are republished through
   * {@link #atomicWriteFile(File, byte[])}, never decoded. It is deliberately NOT a hard link (issue #11097): a file
   * system can accept {@code createLink} and still lose the data under the second name once the first is replaced
   * (a SeaweedFS FUSE mount does), which no exception announces and which would leave the one file a recovery relies
   * on unreadable.
   * <p>
   * On a POSIX file system the copy gets the permissions of {@code source}, so it is readable by exactly who can read the
   * original (issue #15518).
   *
   * @param source the file to copy; must exist
   * @param target the name to publish the copy under, replaced if it already exists
   */
  public static void atomicCopyFile(final File source, final File target) throws IOException {
    atomicCopyFile(source, target, true);
  }

  /**
   * {@link #atomicCopyFile(File, File)}, with the directory fsync that makes the published name durable left to the
   * caller when {@code syncDirectory} is {@code false} (issue #8635).
   * <p>
   * For a caller that publishes another file into the SAME directory right after, through
   * {@link #atomicWriteFile}: that publication fsyncs the directory, which makes every rename made in it so far
   * durable at once, so a second fsync here buys nothing and costs a full device flush on every call. Until then the
   * copy is published but only process-crash durable: after a power failure {@code target} holds either its previous
   * complete content or the full copy, never a partial one, exactly as with the fsync. The copy's own file is always
   * fsync'd; the directory only when {@code syncDirectory} is true.
   *
   * @param syncDirectory {@code false} only when the caller fsyncs the target's directory itself right after
   */
  public static void atomicCopyFile(final File source, final File target, final boolean syncDirectory) throws IOException {
    final Path path = source.toPath().toAbsolutePath();
    atomicWriteFile(target, Files.readAllBytes(path), true, syncDirectory, Access.AS_SOURCE, path);
  }

  /**
   * {@link #atomicCopyFile(File, File)} with NEITHER flush: the copy is published atomically against a process crash - a
   * reader of {@code target} sees its previous complete content or the full copy, never a partial one - but its bytes and its
   * name are left in the page cache (issue #11514). After a power failure {@code target} can be missing, empty, or name a file
   * whose blocks were never written, so the caller owns making it durable later ({@link #syncFile}) and noticing, after a
   * crash, a copy that did not survive.
   * <p>
   * Only for a copy nothing depends on while its source is intact: the recovery copy of the schema is read back only when the
   * primary is damaged, and the primary is published fully durably right after.
   */
  public static void atomicCopyFileUnsynced(final File source, final File target) throws IOException {
    final Path path = source.toPath().toAbsolutePath();
    atomicWriteFile(target, Files.readAllBytes(path), false, false, Access.AS_SOURCE, path);
  }

  /**
   * Deletes the temporary files that interrupted {@link #atomicWriteFile} / {@link #atomicCopyFile} calls left in
   * {@code directory} for the files named {@code targetNames} (issue #14337). A write stages its bytes in
   * {@code <name>.<random>.tmp} next to the target and removes that file itself only when it returns or throws, so a
   * process killed (or a machine that lost power) between the creation and the rename leaves it behind, and nothing
   * ever reads or deletes it afterwards: one more file per interrupted write, for the life of the directory.
   * <p>
   * Only a caller that owns {@code directory} may call it, at a point where none of its writes of these files can be in
   * flight: a write running meanwhile would have its staging file deleted before the rename and fail. Only the exact
   * shape {@code atomicWriteFile} creates is matched (the target name, a dot, the decimal random part
   * {@link Files#createTempFile} generates, {@code .tmp}), so a file of another name is never touched. Best effort: a
   * leftover that cannot be deleted is logged and left, nothing reads it.
   *
   * @return the number of leftovers deleted
   */
  public static int deleteAtomicWriteLeftovers(final File directory, final String... targetNames) {
    final File[] leftovers = directory.listFiles((dir, name) -> isAtomicWriteLeftoverOf(name, targetNames));
    if (leftovers == null)
      return 0;

    int deleted = 0;
    for (final File leftover : leftovers) {
      try {
        Files.delete(leftover.toPath());
        ++deleted;
      } catch (final NoSuchFileException e) {
        // ALREADY GONE: NOTHING TO DO
      } catch (final IOException e) {
        LogManager.instance().log(FileUtils.class, Level.WARNING, "Cannot delete the temporary file '%s' of an interrupted write", e,
            leftover);
      }
    }
    return deleted;
  }

  /**
   * Whether {@code fileName} is a staging file {@link #atomicWriteFile} creates for one of {@code targetNames}:
   * {@code <target>.<digits>.tmp}.
   */
  static boolean isAtomicWriteLeftoverOf(final String fileName, final String... targetNames) {
    if (!fileName.endsWith(TEMP_FILE_SUFFIX))
      return false;
    final int randomEnd = fileName.length() - TEMP_FILE_SUFFIX.length();
    for (final String target : targetNames) {
      final int randomStart = target.length() + 1;
      if (randomEnd <= randomStart || !fileName.startsWith(target) || fileName.charAt(target.length()) != '.')
        continue;
      boolean digits = true;
      for (int i = randomStart; i < randomEnd && digits; i++) {
        final char c = fileName.charAt(i);
        digits = c >= '0' && c <= '9';
      }
      if (digits)
        return true;
    }
    return false;
  }

  /**
   * fsyncs the content of an existing file, making durable what a reader of it sees now. Skipped while
   * {@link GlobalConfiguration#FILE_SYNC} is off. Opened for writing, never truncated: Windows flushes a file's buffers only
   * through a handle with write access.
   */
  public static void syncFile(final File file) throws IOException {
    if (!GlobalConfiguration.FILE_SYNC.getValueAsBoolean())
      return;

    final Path path = file.toPath().toAbsolutePath();
    final Consumer<Path> hook = TEST_FILE_SYNC_HOOK;
    if (hook != null)
      hook.accept(path);
    try (final FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
      channel.force(true);
    }
  }

  /**
   * Moves {@code tmp} onto {@code target} with {@code ATOMIC_MOVE}, falling back to a plain
   * {@code REPLACE_EXISTING} move when the file store cannot do it atomically.
   * <p>
   * The fallback is kept rather than made fatal on purpose. {@code tmp} is always a sibling of
   * {@code target}, so a same-store move is what the provider is being asked for and
   * {@code AtomicMoveNotSupportedException} is practically unreachable; on the exotic file store where
   * it is not, refusing to write would leave the caller - notably the schema save, whose only error
   * handling is a logged SEVERE - permanently unable to persist anything, which is far worse than one
   * replacement that is merely non-atomic. It is logged once per JVM so the condition is visible.
   *
   * @param syncDirectory whether to fsync the parent directory after the rename; {@code false} only for a caller that
   *                      fsyncs that same directory itself right after (#8635)
   *
   * @return {@code true} when the move was atomic, {@code false} when the non-atomic fallback was taken
   */
  public static boolean publishAtomically(final Path tmp, final Path target, final boolean syncDirectory) throws IOException {
    boolean atomic = true;
    try {
      // REPLACE_EXISTING is required for ATOMIC_MOVE to overwrite an existing target on some
      // platforms (notably Windows), where the move otherwise throws FileAlreadyExistsException.
      Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } catch (final AtomicMoveNotSupportedException e) {
      atomic = false;
      if (NON_ATOMIC_MOVE_REPORTED.compareAndSet(false, true))
        LogManager.instance().log(FileUtils.class, Level.WARNING,
            "File store hosting '%s' cannot replace files atomically: a crash during a replacement can leave the file "
                + "missing or partial. Consider hosting the database on a file store that supports atomic renames.", null, target);
      Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
    }

    // The rename is a DIRECTORY-metadata update, and the fsync the caller already did on the temporary file does not
    // make it durable: after a machine crash the new content can be on disk while the directory still names the old
    // file, or nothing at all (issue #7465). Forcing the parent directory is what turns "the previous complete file
    // or the new complete file" from a statement about a process crash into one about a power failure, which is what
    // both helpers' javadocs claim. Skipped only for a caller that fsyncs this same directory itself next (#8635).
    if (syncDirectory)
      forceDirectory(target.getParent());
    return atomic;
  }

  /**
   * Creates {@code dir} and any missing ancestor, making each new directory's ENTRY durable as it goes.
   * <p>
   * {@link Files#createDirectories} is not enough on its own for the guarantee {@link #atomicWriteFile} states. A
   * directory's name lives in its PARENT, so a power failure right after a publish into a freshly created nested
   * path can lose the new directory - and with it the file that was just fsync'd and atomically renamed inside it,
   * however carefully (CodeRabbit on PR #7855). Creating one level at a time and forcing the parent after each
   * level is what makes the whole path durable rather than only its last component.
   * <p>
   * Costs one {@code isDirectory} stat when the directory already exists, which is every publish after the first.
   */
  public static void createDirectoriesDurably(final Path dir) throws IOException {
    if (Files.isDirectory(dir))
      return;

    // Deepest missing ancestor LAST out of the deque, so every level is created into a parent that exists by then.
    final Deque<Path> missing = new ArrayDeque<>();
    for (Path path = dir; path != null && !Files.isDirectory(path); path = path.getParent())
      missing.push(path);

    for (final Path path : missing) {
      try {
        Files.createDirectory(path);
      } catch (final FileAlreadyExistsException e) {
        // Another thread or process created it between the check and the call: a race this loop is allowed to
        // lose, since the directory it wanted now exists. Anything ELSE under that name - a regular file - is a
        // genuine error, and is reported exactly as createDirectories() would have reported it.
        if (!Files.isDirectory(path))
          throw e;
        continue;
      }
      forceDirectory(path.getParent());
    }
  }

  /**
   * fsyncs a DIRECTORY, so a rename published into it survives a power failure rather than only a process crash.
   * <p>
   * There is no portable API for this. Opening a directory as a read-only {@link FileChannel} and forcing it is the
   * POSIX idiom and works on Linux and macOS; on Windows the open itself throws, since a directory is not a file
   * there, and the platform has no equivalent call - which {@link #NO_DIRECTORY_SYNC_ON_THIS_PLATFORM} answers once,
   * from the platform, so Windows does not build and discard an exception per publish.
   * <p>
   * Everywhere else the attempt is made and its failure TOLERATED, per call: a durability improvement that cannot be
   * had on one file store must neither fail the write nor be inferred into a verdict about the others. The first
   * refusal of the JVM is logged at FINE.
   * <p>
   * An I/O error from {@code force} itself is treated the same way. The bytes and the rename are already on the file
   * store at this point; failing the caller here would turn a weaker durability guarantee into a failed schema save,
   * which is the worse of the two outcomes.
   *
   * Skipped, without opening the directory, while {@link GlobalConfiguration#FILE_SYNC} is off.
   *
   * @param dir the directory to force; ignored when {@code null}
   *
   * @return {@code true} when the directory was fsync'd, {@code false} when it could not be or fsync is off
   * ({@link #directoryForceSkipped()} tells the two apart). {@code FileManager} keeps a file's directory obligation owed
   * after a failed force
   */
  public static boolean forceDirectory(final Path dir) {
    if (dir == null || NO_DIRECTORY_SYNC_ON_THIS_PLATFORM || !GlobalConfiguration.FILE_SYNC.getValueAsBoolean())
      return false;

    // metaData=true: the point of the call is precisely the directory's METADATA, its name entries.
    try (final FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
      channel.force(true);
      return true;
    } catch (final IOException | UnsupportedOperationException e) {
      // IOException covers both the open ("access is denied" on a file store that will not present a directory as a
      // channel) and the force itself; UnsupportedOperationException is a provider refusing the open outright.
      // Narrow on purpose: an unexpected RuntimeException from a custom FileSystemProvider is a fault worth
      // surfacing, not something to absorb into a FINE log (code review on PR #7855).
      reportNoDirectorySync(dir);
      return false;
    }
  }

  /**
   * Whether {@link #forceDirectory} skips every directory without trying: on a platform with no directory fsync, or while
   * {@link GlobalConfiguration#FILE_SYNC} is off. Its {@code false} then is not a failure, and nothing is left to retry.
   */
  public static boolean directoryForceSkipped() {
    return NO_DIRECTORY_SYNC_ON_THIS_PLATFORM || !GlobalConfiguration.FILE_SYNC.getValueAsBoolean();
  }

  /**
   * {@link FileChannel#force(boolean)}, skipped while {@link GlobalConfiguration#FILE_SYNC} is off. Every fsync of a file
   * goes through here or {@link #sync(FileDescriptor)}, so the setting has one meaning.
   */
  public static void force(final FileChannel channel, final boolean metaData) throws IOException {
    if (GlobalConfiguration.FILE_SYNC.getValueAsBoolean())
      channel.force(metaData);
  }

  /**
   * {@link FileDescriptor#sync()}, skipped while {@link GlobalConfiguration#FILE_SYNC} is off.
   */
  public static void sync(final FileDescriptor fd) throws IOException {
    if (GlobalConfiguration.FILE_SYNC.getValueAsBoolean())
      fd.sync();
  }

  /** {@link #sync(FileDescriptor)} of the file to be published as {@code publishedAs}, reported to {@link #TEST_FILE_SYNC_HOOK}. */
  private static void sync(final FileDescriptor fd, final Path publishedAs) throws IOException {
    if (GlobalConfiguration.FILE_SYNC.getValueAsBoolean()) {
      final Consumer<Path> hook = TEST_FILE_SYNC_HOOK;
      if (hook != null)
        hook.accept(publishedAs);
      fd.sync();
    }
  }

  private static void reportNoDirectorySync(final Path dir) {
    if (NO_DIRECTORY_SYNC_REPORTED.compareAndSet(false, true))
      LogManager.instance().log(FileUtils.class, Level.FINE,
          "Cannot fsync directory '%s': an atomically published file is durable against a process crash but, after a "
              + "power failure, the rename that published it may be lost.", null, dir);
  }

  /**
   * Writes every remaining byte of {@code buffer} to {@code channel}, looped rather than trusted to a single call.
   * {@link WritableByteChannel#write(ByteBuffer)} is only obliged to consume SOME of what remains; a caller that
   * takes one call's return value on faith can fsync and publish a short write as a complete one - the file looks
   * published, but its content is truncated, and nothing about the call failing says so (issue #7825).
   * <p>
   * A caller writing through a plain {@link java.io.FileOutputStream} or {@link OutputStreamWriter} instead does
   * not need this: {@code OutputStream.write(byte[])} is specified to loop internally. It is {@link FileChannel}
   * specifically - used for its {@code force(true)} fsync - whose {@code write} contract allows the short return.
   * <p>
   * Requires {@code channel} to make progress on every call that does not throw (true of every blocking channel,
   * {@link FileChannel} among them, which is what every caller today passes). A channel that legitimately returns
   * zero - a non-blocking one with no room to write into right now - is not a channel this method supports: retrying
   * such a zero into an unbounded busy-loop would trade a short write for CPU spent spinning, so it fails fast with
   * an {@link IOException} instead (CodeRabbit review).
   *
   * @param channel the channel to write to
   * @param buffer  the bytes to write; consumed as a side effect, empty on return
   */
  public static void writeFully(final WritableByteChannel channel, final ByteBuffer buffer) throws IOException {
    while (buffer.hasRemaining()) {
      final int written = channel.write(buffer);
      if (written == 0)
        throw new IOException(
            "WritableByteChannel.write() returned 0 with bytes still remaining: the channel made no progress, which "
                + "writeFully() requires to avoid retrying forever (a non-blocking channel with no room to write "
                + "into right now is not supported here)");
    }
  }

  /**
   * Positional twin of {@link #writeFully(WritableByteChannel, ByteBuffer)}: writes every remaining byte of
   * {@code buffer} at {@code position}, continuing each time from where the previous call stopped.
   * {@link FileChannel#write(ByteBuffer, long)} is no more obliged to write everything than the relative call is, and
   * a single unlooped call can leave a record half old and half new (issue #9640). Fails on a zero-progress call for
   * the same reason the relative variant does.
   *
   * @param channel  the channel to write to
   * @param buffer   the bytes to write; consumed as a side effect, empty on return
   * @param position the file position the first remaining byte of {@code buffer} goes to
   */
  public static void writeFully(final FileChannel channel, final ByteBuffer buffer, long position) throws IOException {
    while (buffer.hasRemaining()) {
      final int written = channel.write(buffer, position);
      if (written == 0)
        throw new IOException(
            "FileChannel.write() returned 0 with bytes still remaining at position " + position
                + ": the channel made no progress");
      position += written;
    }
  }

  /**
   * Reads into {@code buffer} from {@code position} until the buffer is full or the end of the file is reached,
   * continuing each time from where the previous call stopped. {@link FileChannel#read(ByteBuffer, long)} may return
   * fewer bytes than are available, so a caller that takes one call's count as the answer decodes whatever was in
   * the buffer before (issue #9640). A result smaller than what the buffer had room for therefore means the file
   * ends there, never that a read came back short.
   *
   * @param channel  the channel to read from
   * @param buffer   where the bytes go; filled from its position
   * @param position the file position to read from
   *
   * @return the number of bytes read, less than the buffer's room only at the end of the file
   */
  public static int readFully(final FileChannel channel, final ByteBuffer buffer, long position) throws IOException {
    int total = 0;
    while (buffer.hasRemaining()) {
      final int read = channel.read(buffer, position);
      if (read < 0)
        break;
      if (read == 0)
        throw new IOException(
            "FileChannel.read() returned 0 with room still remaining at position " + position
                + ": the channel made no progress");
      position += read;
      total += read;
    }
    return total;
  }

  public static void appendContentToFile(final File file, final String content) throws IOException {
    try (final FileOutputStream fos = new FileOutputStream(file, true)) {
      fos.write(content.getBytes());
    }
  }

  public static void writeContentToStream(final OutputStream output, final String iContent) throws IOException {
    try (final OutputStreamWriter os = new OutputStreamWriter(output, DatabaseFactory.getDefaultCharset())) {
      writeContentToStream(os, iContent);
    }
  }

  public static void writeContentToStream(final OutputStreamWriter os, final String iContent) throws IOException {
    final BufferedWriter writer = new BufferedWriter(os);
    writer.write(iContent);
    writer.flush();
  }

  public static String encode(final String value, final String encoding) {
    try {
      return URLEncoder.encode(value, encoding);
    } catch (final UnsupportedEncodingException e) {
      LogManager.instance().log(FileUtils.class, Level.SEVERE, "Error on using encoding " + encoding, e);
      return value;
    }
  }

  public static void gzipFile(final File sourceFile, final File destFile) throws IOException {
    try (final FileInputStream fis = new FileInputStream(sourceFile);
        final FileOutputStream fos = new FileOutputStream(destFile);
        final GZIPOutputStream gzipOS = new GZIPOutputStream(fos)) {
      final byte[] buffer = new byte[1024 * 1024];
      int len;
      while ((len = fis.read(buffer)) != -1) {
        gzipOS.write(buffer, 0, len);
      }
    }
  }

  public static String escapeHTML(final String s) {
    final StringBuilder out = new StringBuilder(Math.max(16, s.length()));
    for (int i = 0; i < s.length(); i++) {
      final char c = s.charAt(i);
      if (c > 127 || c == '"' || c == '\'' || c == '<' || c == '>' || c == '&') {
        out.append("&#");
        out.append((int) c);
        out.append(';');
      } else {
        out.append(c);
      }
    }
    return out.toString();
  }

  public static String printWithLineNumbers(final String text) {
    // COUNT TOTAL LINES FIRST
    int totalLines = 1;
    int maxWidth = 0;
    int currWidth = 0;
    for (int i = 0; i < text.length(); i++) {
      final char current = text.charAt(i);
      if (current == '\n') {
        ++totalLines;

        if (currWidth > maxWidth)
          maxWidth = currWidth;

        currWidth = 0;
      } else
        ++currWidth;
    }

    if (currWidth > maxWidth)
      maxWidth = currWidth;

    final int maxLineDigits = String.valueOf(totalLines).length();

    final StringBuilder result = new StringBuilder();

    // PRINT /10
    for (int i = 0; i < maxLineDigits + 1; i++)
      result.append(" ");

    for (int i = 0; i < maxWidth; i++) {
      final String s = "" + i;
      final char unit = s.charAt(s.length() - 1);
      if (unit == '0') {
        final char decimal = s.length() > 1 ? s.charAt(s.length() - 2) : ' ';
        result.append(decimal);
      } else
        result.append(' ');
    }
    result.append("\n");

    // PRINT UNITS
    result.append(" ".repeat(maxLineDigits + 1));

    for (int i = 0; i < maxWidth; i++) {
      final String s = "" + i;
      final char unit = s.charAt(s.length() - 1);
      result.append(unit);
    }

    result.append(String.format("\n%-" + maxLineDigits + "d: ", 1));
    int line = 1;
    for (int i = 0; i < text.length(); i++) {
      final char current = text.charAt(i);
      final Character next = i + 1 < text.length() ? text.charAt(i + 1) : null;
      if (current == '\n') {
        ++line;
        result.append(String.format("\n%-" + maxLineDigits + "d: ", line));
      } else if (current == '\r' && (next == null || next == '\n')) {
        ++line;
        result.append(String.format("\n%-" + maxLineDigits + "d: ", line));
        ++i;
      } else
        result.append(current);
    }

    return result.toString();
  }

  public static byte[] readInputStreamAsBytes(final InputStream fis) throws IOException {
    return fis.readAllBytes();
  }

  public static byte[] readFileAsBytes(final File file) throws IOException {
    return Files.readAllBytes(file.toPath());
  }

  public static byte[] readFileAsBytes(final File file, final int maxBytes) throws IOException {
    final byte[] bytes = new byte[maxBytes];
    try (FileInputStream fis = new FileInputStream(file)) {
      // readNBytes() loops until the buffer is filled or EOF is reached: FileInputStream.read() may return fewer bytes than requested
      final int read = fis.readNBytes(bytes, 0, maxBytes);
      if (read < maxBytes)
        // file shorter than maxBytes: shrink the result to the bytes actually read instead of returning trailing zeros
        return Arrays.copyOf(bytes, read);
    }
    return bytes;
  }

  /**
   * Returns the directory whose filesystem a disk-space reading must measure, which is the one the databases live
   * on rather than the one the JVM happens to have been started in.
   * <p>
   * Issue #7124 established this for the server's low-disk warning; issue #7223 moved it here because
   * {@code Profiler} - which is what feeds {@code GET /api/v1/server} and the Studio disk bar, and is therefore the
   * number an operator actually reads - was still measuring {@code new File(".")}. On the normal container layout
   * the databases sit on a mounted volume and the process starts in the image's {@code WORKDIR}, so the two are
   * different filesystems and the reported figure described the wrong one in both directions: a nearly-full data
   * volume reads as comfortably empty, a small root filesystem makes a large data volume look critical.
   * <p>
   * Callers must read the returned directory with {@link File#getUsableSpace()} rather than
   * {@link File#getFreeSpace()}: the latter ignores per-user quotas and reservations, so it reports space this
   * process cannot actually write to.
   * <p>
   * Two fallbacks, both because a path that describes no filesystem measures 0 usable and 0 total, which a reader
   * cannot tell apart from a full disk:
   * <ul>
   * <li>the configured directory does not necessarily exist yet - at startup it has not been created - so the walk
   * goes up to the closest existing ancestor, which sits on the filesystem the databases are going to land on;</li>
   * <li>if that WALK bottoms out at the filesystem ROOT, the whole chain is absent and the configuration has said
   * nothing about where the databases will be. That is what an embedded JVM gets, where nobody sets
   * {@code arcadedb.server.rootPath} and the default expands to {@code /databases}; measuring {@code /} there would
   * describe a filesystem chosen by accident, so the working directory is used instead. The test is on having
   * walked, not on the answer being the root: a directory configured AS {@code /} and existing is a deliberate
   * choice and is honoured.</li>
   * </ul>
   *
   * @param configuration the configuration to read {@code arcadedb.server.databaseDirectory} from, or {@code null}
   *                      to measure the working directory without consulting any setting
   *
   * @return a directory to measure, never {@code null}
   */
  public static File resolveDiskSpaceDirectory(final ContextConfiguration configuration) {
    if (configuration != null) {
      try {
        final String configured = configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY);
        if (configured != null && !configured.isBlank()) {
          File dir = new File(configured.trim()).getAbsoluteFile();
          boolean walked = false;
          while (dir != null && !dir.exists()) {
            dir = dir.getParentFile();
            walked = true;
          }

          if (dir != null && !(walked && dir.getParentFile() == null))
            return dir;
        }
      } catch (final Exception e) {
        LogManager.instance()
            .log(FileUtils.class, Level.FINE, "Cannot resolve the configured database directory, falling back to the "
                + "working directory", e);
      }
    }

    return new File(".");
  }

  /** Whether the two paths lead to the same file or directory, also when one is relative or goes through a link. */
  public static boolean isSameFile(final File one, final File other) {
    try {
      return Files.isSameFile(one.toPath(), other.toPath());
    } catch (final IOException e) {
      return one.getAbsoluteFile().equals(other.getAbsoluteFile());
    }
  }
}
