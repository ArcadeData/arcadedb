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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.invocation.InvocationOnMock;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileSystems;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.mockito.Mockito.mockStatic;

class FileUtilsTest {

  @TempDir
  Path tempDir;

  /** Issue #15518: {@code atomicWriteFile} carries secrets, so it keeps publishing files only their owner can read. */
  @Test
  void atomicWriteFilePublishesAnOwnerOnlyFile(@TempDir final Path dir) throws IOException {
    assumePosix();
    final Path target = dir.resolve("secret.json");
    FileUtils.atomicWriteFile(target.toFile(), "{}");
    assertThat(Files.getPosixFilePermissions(target)).isEqualTo(PosixFilePermissions.fromString("rw-------"));

    Files.setPosixFilePermissions(target, PosixFilePermissions.fromString("rw-r--r--"));
    FileUtils.atomicWriteFile(target.toFile(), "{}");
    assertThat(Files.getPosixFilePermissions(target)).isEqualTo(PosixFilePermissions.fromString("rw-------"));
  }

  @Test
  void atomicWriteSharedFileCreatesAFileLikeAnyOtherNewOne(@TempDir final Path dir) throws IOException {
    assumePosix();
    final Path target = dir.resolve("shared.json");
    FileUtils.atomicWriteSharedFile(target.toFile(), "{}");
    assertThat(Files.getPosixFilePermissions(target)).isEqualTo(
        Files.getPosixFilePermissions(Files.createFile(dir.resolve("reference"))));
    assertThat(Files.readString(target)).isEqualTo("{}");
  }

  @Test
  void atomicWriteSharedFileKeepsThePermissionsOfTheReplacedFile(@TempDir final Path dir) throws IOException {
    assumePosix();
    final Path target = dir.resolve("shared.json");
    FileUtils.atomicWriteSharedFile(target.toFile(), "1");
    for (final String mode : new String[] { "rw-------", "rw-rw-rw-", "r--r-----" }) {
      Files.setPosixFilePermissions(target, PosixFilePermissions.fromString(mode));
      FileUtils.atomicWriteSharedFile(target.toFile(), mode);
      assertThat(Files.getPosixFilePermissions(target)).isEqualTo(PosixFilePermissions.fromString(mode));
      assertThat(Files.readString(target)).isEqualTo(mode);
    }
  }

  @Test
  void atomicCopyFileGivesTheCopyThePermissionsOfTheSource(@TempDir final Path dir) throws IOException {
    assumePosix();
    final Path source = Files.writeString(dir.resolve("source"), "content");
    final Path target = dir.resolve("target");
    for (final String mode : new String[] { "rw-r--r--", "rw-------" }) {
      Files.setPosixFilePermissions(source, PosixFilePermissions.fromString(mode));
      FileUtils.atomicCopyFile(source.toFile(), target.toFile());
      assertThat(Files.getPosixFilePermissions(target)).isEqualTo(PosixFilePermissions.fromString(mode));
      FileUtils.atomicCopyFileUnsynced(source.toFile(), target.toFile());
      assertThat(Files.getPosixFilePermissions(target)).isEqualTo(PosixFilePermissions.fromString(mode));
    }
  }

  private static void assumePosix() {
    assumeThat(FileSystems.getDefault().supportedFileAttributeViews()).contains("posix");
  }

  @Test
  void atomicByteWritePreservesContentWithoutCharacterConversion() throws Exception {
    final Path target = tempDir.resolve("previous-schema.json");
    final byte[] content = { 0, 0x7f, (byte) 0x80, (byte) 0xe9, (byte) 0xff };
    Files.writeString(target, "old generation");

    FileUtils.atomicWriteFile(target.toFile(), content);

    assertThat(Files.readAllBytes(target)).isEqualTo(content);
    try (final var files = Files.list(tempDir)) {
      assertThat(files).containsExactly(target);
    }
  }

  @Test
  void atomicCopyPublishesTheSourceBytesWithoutUnlinkingTheSource() throws Exception {
    final Path source = tempDir.resolve("schema.json");
    final Path target = tempDir.resolve("schema.prev.json");
    // Bytes that are not valid UTF-8: a copy that decodes and re-encodes would replace them with U+FFFD.
    final byte[] content = { 0, 0x7f, (byte) 0x80, (byte) 0xe9, (byte) 0xff };
    Files.write(source, content);
    Files.writeString(target, "an older generation");

    FileUtils.atomicCopyFile(source.toFile(), target.toFile());

    assertThat(Files.readAllBytes(target)).isEqualTo(content);
    assertThat(Files.readAllBytes(source)).as("the source must never be moved aside").isEqualTo(content);
    try (final var files = Files.list(tempDir)) {
      assertThat(files).containsExactlyInAnyOrder(source, target);
    }
  }

  @Test
  void atomicCopyDetachesTheTargetFromLaterSourceReplacements() throws Exception {
    // Where the copy is published as a hard link the two names share an inode: replacing the source afterwards
    // must rebind only the source's name, leaving the previous generation readable under the target's.
    final Path source = tempDir.resolve("schema.json");
    final Path target = tempDir.resolve("schema.prev.json");
    Files.writeString(source, "generation-1");

    FileUtils.atomicCopyFile(source.toFile(), target.toFile());
    FileUtils.atomicWriteFile(source.toFile(), "generation-2");

    assertThat(Files.readString(source)).isEqualTo("generation-2");
    assertThat(Files.readString(target)).isEqualTo("generation-1");
  }

  @Test
  void atomicCopyFallsBackToAByteCopyWhenTheFileStoreHasNoLinks() throws Exception {
    final Path source = tempDir.resolve("schema.json");
    final Path target = tempDir.resolve("schema.prev.json");
    final byte[] content = { 0, (byte) 0x80, (byte) 0xff };
    Files.write(source, content);
    try (final MockedStatic<Files> ignored = mockStatic(Files.class, invocation -> {
      if (invocation.getMethod().getName().equals("createLink"))
        throw new UnsupportedOperationException("test filesystem has no hard links");
      return invocation.callRealMethod();
    })) {
      FileUtils.atomicCopyFile(source.toFile(), target.toFile());
    }

    assertThat(Files.readAllBytes(target)).isEqualTo(content);
    assertThat(Files.readAllBytes(source)).isEqualTo(content);
    try (final var files = Files.list(tempDir)) {
      assertThat(files).containsExactlyInAnyOrder(source, target);
    }
  }

  @Test
  void atomicCopyNeverLinksAndWritesAnIndependentFile() throws Exception {
    // Issue #11097: a file system can accept a hard link yet lose the data once the other name is replaced, so the
    // copy must never be a link.
    final Path source = tempDir.resolve("schema.json");
    final Path target = tempDir.resolve("schema.prev.json");
    final byte[] content = { 0, 0x7f, (byte) 0x80, (byte) 0xe9, (byte) 0xff };
    Files.write(source, content);
    Files.writeString(target, "an older generation");

    final AtomicInteger linkAttempts = new AtomicInteger();
    try (final MockedStatic<Files> ignored = mockStatic(Files.class, invocation -> {
      if (invocation.getMethod().getName().equals("createLink"))
        linkAttempts.incrementAndGet();
      return invocation.callRealMethod();
    })) {
      FileUtils.atomicCopyFile(source.toFile(), target.toFile());
    }

    assertThat(linkAttempts.get()).isZero();
    assertThat(Files.isSameFile(source, target)).isFalse();
    assertThat(Files.readAllBytes(target)).isEqualTo(content);
    assertThat(Files.readAllBytes(source)).isEqualTo(content);
    try (final var files = Files.list(tempDir)) {
      assertThat(files).containsExactlyInAnyOrder(source, target);
    }
  }

  @Test
  void defaultAtomicWriteRetainsTheExistingFallbackForUnsupportedFileSystems() throws Exception {
    final Path target = tempDir.resolve("config.json").toAbsolutePath();
    Files.writeString(target, "old");
    final AtomicInteger attempts = new AtomicInteger();
    try (final MockedStatic<Files> ignored = mockStatic(Files.class, invocation -> {
      if (invocation.getMethod().getName().equals("move") && target.equals(invocation.getArgument(1))
          && attempts.incrementAndGet() == 1)
        throw new AtomicMoveNotSupportedException("temporary", target.toString(), "test filesystem");
      return invocation.callRealMethod();
    })) {
      FileUtils.atomicWriteFile(target.toFile(), "new");
    }
    assertThat(attempts.get()).isEqualTo(2);
    assertThat(Files.readString(target)).isEqualTo("new");
    try (final var files = Files.list(tempDir)) {
      assertThat(files).containsExactly(target);
    }
  }

  @Test
  void sizeConstants() {
    // KILOBYTE, MEGABYTE, GIGABYTE are int; TERABYTE is long
    assertThat(FileUtils.KILOBYTE).isEqualTo(1024);
    assertThat(FileUtils.MEGABYTE).isEqualTo(1024 * 1024);
    assertThat(FileUtils.GIGABYTE).isEqualTo(1024 * 1024 * 1024);
    assertThat(FileUtils.TERABYTE).isEqualTo(1024L * 1024L * 1024L * 1024L);
  }

  @Test
  void getStringContentRemovesQuotes() {
    assertThat(FileUtils.getStringContent("\"hello\"")).isEqualTo("hello");
    assertThat(FileUtils.getStringContent("'hello'")).isEqualTo("hello");
    assertThat(FileUtils.getStringContent("hello")).isEqualTo("hello");
  }

  @Test
  void getStringContentWithEmptyString() {
    assertThat(FileUtils.getStringContent("\"\"")).isEmpty();
    assertThat(FileUtils.getStringContent("''")).isEmpty();
  }

  @Test
  void getStringContentWithBackticks() {
    assertThat(FileUtils.getStringContent("`hello`")).isEqualTo("hello");
  }

  @Test
  void getStringContentWithNull() {
    assertThat(FileUtils.getStringContent(null)).isNull();
  }

  @Test
  void isLongWithValidNumber() {
    assertThat(FileUtils.isLong("123")).isTrue();
    assertThat(FileUtils.isLong("0")).isTrue();
    assertThat(FileUtils.isLong("9999999999")).isTrue();
  }

  @Test
  void isLongWithInvalidNumber() {
    assertThat(FileUtils.isLong("abc")).isFalse();
    assertThat(FileUtils.isLong("12.34")).isFalse();
    assertThat(FileUtils.isLong("")).isTrue(); // Empty string has no non-digit chars
    assertThat(FileUtils.isLong("-456")).isFalse(); // Minus sign not allowed
  }

  @Test
  void getSizeAsNumberWithBytes() {
    assertThat(FileUtils.getSizeAsNumber("1024")).isEqualTo(1024L);
    assertThat(FileUtils.getSizeAsNumber("100")).isEqualTo(100L);
  }

  @Test
  void getSizeAsNumberWithKilobytes() {
    assertThat(FileUtils.getSizeAsNumber("1KB")).isEqualTo(FileUtils.KILOBYTE);
    assertThat(FileUtils.getSizeAsNumber("1kb")).isEqualTo(FileUtils.KILOBYTE);
    assertThat(FileUtils.getSizeAsNumber("2KB")).isEqualTo(2 * FileUtils.KILOBYTE);
  }

  @Test
  void getSizeAsNumberWithMegabytes() {
    assertThat(FileUtils.getSizeAsNumber("1MB")).isEqualTo(FileUtils.MEGABYTE);
    assertThat(FileUtils.getSizeAsNumber("1mb")).isEqualTo(FileUtils.MEGABYTE);
    assertThat(FileUtils.getSizeAsNumber("5MB")).isEqualTo(5L * FileUtils.MEGABYTE);
  }

  @Test
  void getSizeAsNumberWithGigabytes() {
    assertThat(FileUtils.getSizeAsNumber("1GB")).isEqualTo(FileUtils.GIGABYTE);
    assertThat(FileUtils.getSizeAsNumber("1gb")).isEqualTo(FileUtils.GIGABYTE);
    assertThat(FileUtils.getSizeAsNumber("2GB")).isEqualTo(2L * FileUtils.GIGABYTE);
  }

  @Test
  void getSizeAsNumberWithTerabytes() {
    assertThat(FileUtils.getSizeAsNumber("1TB")).isEqualTo(FileUtils.TERABYTE);
    assertThat(FileUtils.getSizeAsNumber("1tb")).isEqualTo(FileUtils.TERABYTE);
  }

  /** Issue #12991: the mantissa went through a float, which rounded every size past 16 MiB. */
  @Test
  void getSizeAsNumberIsExactPastTheFloatPrecision() {
    assertThat(FileUtils.getSizeAsNumber("123456789B")).isEqualTo(123456789L);
    assertThat(FileUtils.getSizeAsNumber("3000000001B")).isEqualTo(3000000001L);
    assertThat(FileUtils.getSizeAsNumber("1234567890123B")).isEqualTo(1234567890123L);
    // the same number without a suffix always was exact
    assertThat(FileUtils.getSizeAsNumber("1234567890123")).isEqualTo(1234567890123L);
    assertThat(FileUtils.getSizeAsNumber("16777217KB")).isEqualTo(16777217L * FileUtils.KILOBYTE);
    assertThat(FileUtils.getSizeAsNumber("16777217MB")).isEqualTo(16777217L * FileUtils.MEGABYTE);
    assertThat(FileUtils.getSizeAsNumber("16777217GB")).isEqualTo(16777217L * FileUtils.GIGABYTE);
    assertThat(FileUtils.getSizeAsNumber("1048577tb")).isEqualTo(1048577L * FileUtils.TERABYTE);
  }

  @Test
  void getSizeAsNumberKeepsTheFractionOfADecimalMantissaAndTruncatesTowardZero() {
    // 1.1 * 2^30 = 1181116006.4, 0.1 * 2^30 = 107374182.4, 1023.9 * 2^10 = 1048473.6
    assertThat(FileUtils.getSizeAsNumber("1.1GB")).isEqualTo(1181116006L);
    assertThat(FileUtils.getSizeAsNumber("0.1GB")).isEqualTo(107374182L);
    assertThat(FileUtils.getSizeAsNumber("1023.9KB")).isEqualTo(1048473L);
    assertThat(FileUtils.getSizeAsNumber("2.5MB")).isEqualTo(2621440L);
    assertThat(FileUtils.getSizeAsNumber("-1.5KB")).isEqualTo(-1536L);
    assertThat(FileUtils.getSizeAsNumber("0.5B")).isZero();
  }

  /** The decimal mantissa is parsed as text, not rounded to a double first. */
  @Test
  void getSizeAsNumberParsesADecimalMantissaWithoutRoundingItToADouble() {
    assertThat(FileUtils.getSizeAsNumber("9007199254740993.0B")).isEqualTo(9007199254740993L);
    assertThat(FileUtils.getSizeAsNumber("0.99999999999999999B")).isZero();
    assertThat(FileUtils.getSizeAsNumber("1.5e3B")).isEqualTo(1500L);
    assertThat(FileUtils.getSizeAsNumber("1.5fB")).isEqualTo(1L);
  }

  /** A percentage is a negative number: "50%" is -50. */
  @Test
  void getSizeAsNumberReadsAPercentageAsANegativeNumber() {
    assertThat(FileUtils.getSizeAsNumber("50%")).isEqualTo(-50L);
    assertThat(FileUtils.getSizeAsNumber("12.5%")).isEqualTo(-12L);
  }

  @Test
  void getSizeAsNumberSaturatesAtTheLongRange() {
    assertThat(FileUtils.getSizeAsNumber("9999999999TB")).isEqualTo(Long.MAX_VALUE);
    assertThat(FileUtils.getSizeAsNumber("-9999999999TB")).isEqualTo(Long.MIN_VALUE);
    // the whole mantissa is scaled with a long product: the last product that fits, and the first that does not
    assertThat(FileUtils.getSizeAsNumber("8388607TB")).isEqualTo(8388607L * FileUtils.TERABYTE);
    assertThat(FileUtils.getSizeAsNumber("8388608TB")).isEqualTo(Long.MAX_VALUE);
    assertThat(FileUtils.getSizeAsNumber("-8388608TB")).isEqualTo(Long.MIN_VALUE);
    assertThat(FileUtils.getSizeAsNumber("-8388609TB")).isEqualTo(Long.MIN_VALUE);
    assertThat(FileUtils.getSizeAsNumber("9223372036854775807B")).isEqualTo(Long.MAX_VALUE);
    assertThat(FileUtils.getSizeAsNumber("-9223372036854775808B")).isEqualTo(Long.MIN_VALUE);
    // a percentage negates: the one long with no positive counterpart saturates
    assertThat(FileUtils.getSizeAsNumber("9223372036854775807%")).isEqualTo(-Long.MAX_VALUE);
    assertThat(FileUtils.getSizeAsNumber("-9223372036854775808%")).isEqualTo(Long.MAX_VALUE);
    // and so does a decimal mantissa
    assertThat(FileUtils.getSizeAsNumber("9999999999.5TB")).isEqualTo(Long.MAX_VALUE);
    assertThat(FileUtils.getSizeAsNumber("-9999999999.5TB")).isEqualTo(Long.MIN_VALUE);
    assertThat(FileUtils.getSizeAsNumber("8388607.5TB")).isEqualTo(8388607L * FileUtils.TERABYTE + FileUtils.TERABYTE / 2);
  }

  /** A decimal mantissa with an exponent far outside the long range is answered from its magnitude, never expanded into digits. */
  @Test
  void getSizeAsNumberAnswersAnExtremeExponentFromItsMagnitude() {
    assertThat(FileUtils.getSizeAsNumber("1.0E999999999B")).isEqualTo(Long.MAX_VALUE);
    assertThat(FileUtils.getSizeAsNumber("-1.0E999999999B")).isEqualTo(Long.MIN_VALUE);
    assertThat(FileUtils.getSizeAsNumber("1.0E999999999%")).isEqualTo(Long.MIN_VALUE);
    assertThat(FileUtils.getSizeAsNumber("1.0E-999999999TB")).isZero();
    assertThat(FileUtils.getSizeAsNumber("-1.0E-999999999TB")).isZero();
    assertThat(FileUtils.getSizeAsNumber("0.0E999999999B")).isZero();
    assertThat(FileUtils.getSizeAsNumber("1.0E30B")).isEqualTo(Long.MAX_VALUE);
    assertThat(FileUtils.getSizeAsNumber("1.0E-30TB")).isZero();
    // inside the guard the product is still exact
    assertThat(FileUtils.getSizeAsNumber("1.5E18B")).isEqualTo(1_500_000_000_000_000_000L);
    assertThat(FileUtils.getSizeAsNumber("1.0E-9TB")).isEqualTo(1099L);
  }

  @Test
  void getSizeAsStringForBytes() {
    assertThat(FileUtils.getSizeAsString(500L)).isEqualTo("500b");
    assertThat(FileUtils.getSizeAsString(0L)).isEqualTo("0b");
    // Exactly 1KB returns as bytes since the check uses > not >=
    assertThat(FileUtils.getSizeAsString(FileUtils.KILOBYTE)).isEqualTo("1024b");
  }

  @Test
  void getSizeAsStringForKilobytes() {
    // Values > KILOBYTE are formatted as KB
    assertThat(FileUtils.getSizeAsString(FileUtils.KILOBYTE + 1)).contains("KB");
    assertThat(FileUtils.getSizeAsString(2L * FileUtils.KILOBYTE)).isEqualTo("2.00KB");
  }

  @Test
  void getSizeAsStringForMegabytes() {
    // Values > MEGABYTE are formatted as MB
    assertThat(FileUtils.getSizeAsString(FileUtils.MEGABYTE + 1)).contains("MB");
    assertThat(FileUtils.getSizeAsString(5L * FileUtils.MEGABYTE)).isEqualTo("5.00MB");
  }

  @Test
  void getSizeAsStringForGigabytes() {
    // Values > GIGABYTE are formatted as GB
    assertThat(FileUtils.getSizeAsString((long) FileUtils.GIGABYTE + 1)).contains("GB");
    assertThat(FileUtils.getSizeAsString(3L * FileUtils.GIGABYTE)).isEqualTo("3.00GB");
  }

  @Test
  void getSizeAsStringForTerabytes() {
    // Values > TERABYTE are formatted as TB
    assertThat(FileUtils.getSizeAsString(FileUtils.TERABYTE + 1)).contains("TB");
    assertThat(FileUtils.getSizeAsString(2 * FileUtils.TERABYTE)).isEqualTo("2.00TB");
  }

  @Test
  void writeAndReadFileAsString() throws Exception {
    final Path file = tempDir.resolve("test.txt");
    final String content = "Hello, World!\nLine 2";

    FileUtils.writeFile(file.toFile(), content);

    final String readContent = FileUtils.readFileAsString(file.toFile());
    assertThat(readContent).isEqualTo(content);
  }

  @Test
  void writeAndReadFileAsBytes() throws Exception {
    final Path file = tempDir.resolve("test.bin");
    final byte[] content = {0x01, 0x02, 0x03, 0x04, 0x05};

    Files.write(file, content);

    final byte[] readContent = FileUtils.readFileAsBytes(file.toFile());
    assertThat(readContent).isEqualTo(content);
  }

  // Issue #4575: readFileAsBytes must return the complete file content. A single FileInputStream.read(byte[]) call may
  // return fewer than the requested bytes, so a large file could come back partially read with trailing zero bytes.
  @Test
  void readFileAsBytesReadsLargeFileFully() throws Exception {
    final Path file = tempDir.resolve("large.bin");
    final byte[] content = new byte[5 * 1024 * 1024 + 7];
    for (int i = 0; i < content.length; i++)
      // every byte is non-zero so any unread tail would show up as a 0 mismatch
      content[i] = (byte) ((i % 255) + 1);

    Files.write(file, content);

    final byte[] readContent = FileUtils.readFileAsBytes(file.toFile());
    assertThat(readContent).isEqualTo(content);
  }

  // Issue #4575: the maxBytes overload must also fill the buffer fully instead of dropping the read() return value.
  @Test
  void readFileAsBytesWithMaxBytesReadsFully() throws Exception {
    final Path file = tempDir.resolve("large-max.bin");
    final int size = 3 * 1024 * 1024 + 11;
    final byte[] content = new byte[size];
    for (int i = 0; i < content.length; i++)
      content[i] = (byte) ((i % 255) + 1);

    Files.write(file, content);

    // request exactly the file size: the whole content must come back
    final byte[] full = FileUtils.readFileAsBytes(file.toFile(), size);
    assertThat(full).isEqualTo(content);

    // request fewer than the file size: only the requested prefix must come back
    final int prefix = 1024 * 1024 + 3;
    final byte[] partial = FileUtils.readFileAsBytes(file.toFile(), prefix);
    assertThat(partial).isEqualTo(Arrays.copyOf(content, prefix));

    // request more than the file size: only the available bytes are returned (no trailing zeros)
    final byte[] over = FileUtils.readFileAsBytes(file.toFile(), size + 4096);
    assertThat(over).isEqualTo(content);
  }

  @Test
  void readStreamAsString() throws Exception {
    final String content = "Test content from stream";
    final InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));

    final String result = FileUtils.readStreamAsString(stream, StandardCharsets.UTF_8.name());
    assertThat(result).isEqualTo(content);
  }

  @Test
  void deleteRecursively() throws Exception {
    final Path subDir = tempDir.resolve("subdir");
    Files.createDirectory(subDir);
    Files.createFile(subDir.resolve("file1.txt"));
    Files.createFile(subDir.resolve("file2.txt"));

    FileUtils.deleteRecursively(subDir.toFile());

    assertThat(Files.exists(subDir)).isFalse();
  }

  /** A link whose target is gone first does not exist for {@link File#exists()}: it stayed behind, and kept its directory with it. */
  @Test
  void deleteRecursivelyRemovesALinkWhoseTargetIsGone(@TempDir final Path dir) throws Exception {
    final Path root = Files.createDirectory(dir.resolve("root"));
    Files.createSymbolicLink(Files.createDirectory(root.resolve("sub")).resolve("dangling"), dir.resolve("missing"));
    final Path danglingRoot = Files.createSymbolicLink(dir.resolve("danglingRoot"), dir.resolve("missing"));

    FileUtils.deleteRecursively(root.toFile());
    FileUtils.deleteRecursively(danglingRoot.toFile());

    assertThat(root).doesNotExist();
    assertThat(Files.isSymbolicLink(danglingRoot)).isFalse();
  }

  /** What a link in the directory points to is not part of the directory. */
  @Test
  void deleteRecursivelyDoesNotEmptyTheTargetOfALink(@TempDir final Path dir) throws Exception {
    final Path outside = Files.createDirectory(dir.resolve("outside"));
    final Path kept = Files.writeString(outside.resolve("kept.txt"), "kept");
    final Path root = Files.createDirectory(dir.resolve("root"));
    Files.createSymbolicLink(root.resolve("directoryLink"), outside);
    Files.createSymbolicLink(root.resolve("fileLink"), kept);

    FileUtils.deleteRecursively(root.toFile());

    assertThat(root).doesNotExist();
    assertThat(kept).hasContent("kept");
  }

  @Test
  void deleteFile() throws Exception {
    final Path file = tempDir.resolve("toDelete.txt");
    Files.createFile(file);

    FileUtils.deleteFile(file.toFile());

    assertThat(Files.exists(file)).isFalse();
  }

  @Test
  void copyFile() throws Exception {
    final Path source = tempDir.resolve("source.txt");
    final Path dest = tempDir.resolve("dest.txt");
    final String content = "Content to copy";

    Files.writeString(source, content);

    FileUtils.copyFile(source.toFile(), dest.toFile());

    assertThat(Files.readString(dest)).isEqualTo(content);
  }

  /**
   * Covers the overwrite semantics and a real multi-megabyte transfer. The ~2GB single-call cap of
   * {@code FileChannel.transferTo} that issue #7112 fixed by delegating to {@code Files.copy} is not exercised here: a
   * multi-gigabyte payload is not a unit-test-sized fixture, so that boundary rests on the JDK's own contract.
   */
  @Test
  void copyFileOverwritesExistingDestination() throws Exception {
    final Path source = tempDir.resolve("source.bin");
    final Path dest = tempDir.resolve("dest.bin");
    final byte[] content = new byte[3 * FileUtils.MEGABYTE + 17];
    for (int i = 0; i < content.length; i++)
      content[i] = (byte) (i * 31);
    Files.write(source, content);
    // Longer than the source, so a copy that failed to truncate would leave stale trailing bytes behind
    final byte[] stale = new byte[content.length + FileUtils.MEGABYTE];
    Arrays.fill(stale, (byte) 0x5A);
    Files.write(dest, stale);

    FileUtils.copyFile(source.toFile(), dest.toFile());

    assertThat(Files.size(dest)).isEqualTo(content.length);
    assertThat(Files.readAllBytes(dest)).isEqualTo(content);
  }

  @Test
  void copyDirectory() throws Exception {
    final Path sourceDir = tempDir.resolve("sourceDir");
    final Path destDir = tempDir.resolve("destDir");
    Files.createDirectory(sourceDir);
    Files.writeString(sourceDir.resolve("file.txt"), "content");

    FileUtils.copyDirectory(sourceDir.toFile(), destDir.toFile());

    assertThat(Files.exists(destDir.resolve("file.txt"))).isTrue();
    assertThat(Files.readString(destDir.resolve("file.txt"))).isEqualTo("content");
  }

  @Test
  void escapeHTML() {
    assertThat(FileUtils.escapeHTML("<script>")).contains("&#60;");
    assertThat(FileUtils.escapeHTML(">")).contains("&#62;");
    assertThat(FileUtils.escapeHTML("&")).contains("&#38;");
    assertThat(FileUtils.escapeHTML("\"")).contains("&#34;");
  }

  // Issue #4561: checkValidName must reject both separators on any platform and treat ".." as a path segment.
  @Test
  void checkValidNameAcceptsPlainNames() {
    assertThatCode(() -> FileUtils.checkValidName("database.json")).doesNotThrowAnyException();
    assertThatCode(() -> FileUtils.checkValidName("backup-2026.tgz")).doesNotThrowAnyException();
    // A ".." that is not the whole name is a legal file name (only an exact "." or ".." is rejected).
    assertThatCode(() -> FileUtils.checkValidName("a..b")).doesNotThrowAnyException();
    assertThatCode(() -> FileUtils.checkValidName("file..bak")).doesNotThrowAnyException();
    assertThatCode(() -> FileUtils.checkValidName("....")).doesNotThrowAnyException();
    assertThatCode(() -> FileUtils.checkValidName("...")).doesNotThrowAnyException();
  }

  @Test
  void checkValidNameRejectsForwardSlash() {
    assertThatThrownBy(() -> FileUtils.checkValidName("../etc/passwd")).isInstanceOf(IOException.class);
    assertThatThrownBy(() -> FileUtils.checkValidName("dir/file")).isInstanceOf(IOException.class);
  }

  @Test
  void checkValidNameRejectsBackslash() {
    // On Linux the JVM File.separator is '/', so a backslash used to slip through.
    assertThatThrownBy(() -> FileUtils.checkValidName("..\\windows\\system32")).isInstanceOf(IOException.class);
    assertThatThrownBy(() -> FileUtils.checkValidName("dir\\file")).isInstanceOf(IOException.class);
  }

  @Test
  void checkValidNameRejectsDirectorySentinels() {
    // Both the parent ("..") and current (".") directory sentinels are rejected as whole names.
    assertThatThrownBy(() -> FileUtils.checkValidName("..")).isInstanceOf(IOException.class);
    assertThatThrownBy(() -> FileUtils.checkValidName(".")).isInstanceOf(IOException.class);
  }

  @Test
  void checkValidNameRejectsNullAndEmpty() {
    assertThatThrownBy(() -> FileUtils.checkValidName(null)).isInstanceOf(IOException.class);
    assertThatThrownBy(() -> FileUtils.checkValidName("")).isInstanceOf(IOException.class);
  }

  // Issue #4560: printWithLineNumbers must collapse a CRLF into a single line break and consume the '\r'.
  @Test
  void printWithLineNumbersCollapsesCRLF() {
    final String result = FileUtils.printWithLineNumbers("line1\r\nline2");
    // Two source lines must produce exactly two numbered lines: "1:" and "2:".
    assertThat(result).contains("1:");
    assertThat(result).contains("2:");
    assertThat(result).doesNotContain("3:");
    assertThat(result).contains("line1");
    assertThat(result).contains("line2");
    // The carriage return must be consumed by the lookahead, not emitted as a literal character.
    assertThat(result).doesNotContain("\r");
  }

  @Test
  void printWithLineNumbersHandlesUnixNewline() {
    final String result = FileUtils.printWithLineNumbers("line1\nline2\nline3");
    assertThat(result).contains("1:");
    assertThat(result).contains("2:");
    assertThat(result).contains("3:");
    assertThat(result).doesNotContain("4:");
  }

  @Test
  void atomicWriteFileCreatesDirsAndWritesContent() throws Exception {
    final Path target = tempDir.resolve("nested/dir/config.json");
    FileUtils.atomicWriteFile(target.toFile(), "{\"a\":1}");

    assertThat(Files.exists(target)).isTrue();
    assertThat(new String(Files.readAllBytes(target), StandardCharsets.UTF_8)).isEqualTo("{\"a\":1}");
    // No temporary artifacts must survive a successful write.
    try (var stream = Files.list(target.getParent())) {
      assertThat(stream.map(p -> p.getFileName().toString()).anyMatch(n -> n.endsWith(".tmp"))).isFalse();
    }
  }

  @Test
  void atomicWriteFileReplacesExistingContentAtomically() throws Exception {
    final Path target = tempDir.resolve("value.txt");
    FileUtils.atomicWriteFile(target.toFile(), "first");
    FileUtils.atomicWriteFile(target.toFile(), "second-longer-content");

    assertThat(new String(Files.readAllBytes(target), StandardCharsets.UTF_8)).isEqualTo("second-longer-content");
  }

  @Test
  void atomicWriteFileAlwaysEncodesInUtf8NeverInThePlatformDefault() throws Exception {
    // The FileWriter this replaced in LocalSchema.update() used the JVM's default charset, which is asymmetric with
    // readConfiguration()'s reader on any platform whose default is not UTF-8 (issue #6114).
    final Path target = tempDir.resolve("default-encoded.txt");
    final String content = "caffè-niño-日本";

    FileUtils.atomicWriteFile(target.toFile(), content);

    assertThat(Files.readAllBytes(target)).isEqualTo(content.getBytes(StandardCharsets.UTF_8));
    // NOT VACUOUS: this content really is encoded differently by the two charsets, so the assertion above pins one.
    assertThat(content.getBytes(StandardCharsets.UTF_8))
        .isNotEqualTo(content.getBytes(StandardCharsets.ISO_8859_1));
  }

  @Test
  void atomicCopyFileLeavesNoScratchFileWhenTheSourceIsMissing() {
    final Path source = tempDir.resolve("does-not-exist.json");
    final Path target = tempDir.resolve("target.json");

    assertThatThrownBy(() -> FileUtils.atomicCopyFile(source.toFile(), target.toFile()))
        .isInstanceOf(IOException.class);

    assertThat(target).doesNotExist();
    assertThat(tempDir.toFile().list((dir, name) -> name.endsWith(".tmp")))
        .as("a failed copy must clean up after itself").isEmpty();
  }

  /**
   * Issue #7586: a path can be assembled with either separator convention regardless of which platform the JVM
   * runs on (e.g. a component path built with a literal '/'), so a lookup keyed on this JVM's own
   * {@link File#separator} finds only one of the two and leaves the other's directory in place. Mixing both
   * separators in one path - as the real Windows defect did - exercises that gap on every platform this test runs on.
   */
  @Test
  void lastIndexOfSeparatorFindsWhicheverSeparatorIsRightmost() {
    assertThat(FileUtils.lastIndexOfSeparator("db/dir\\dictionary.0.65536.v1.dict")).isEqualTo(6);
    assertThat(FileUtils.lastIndexOfSeparator("db\\dir/dictionary.0.65536.v1.dict")).isEqualTo(6);
    assertThat(FileUtils.lastIndexOfSeparator("dictionary.0.65536.v1.dict")).isEqualTo(-1);
  }

  @Test
  void getFileNameFromPathStripsADirectoryBuiltWithEitherSeparator() {
    assertThat(FileUtils.getFileNameFromPath("db/dir\\dictionary.0.65536.v1.dict"))
        .isEqualTo("dictionary.0.65536.v1.dict");
    assertThat(FileUtils.getFileNameFromPath("db\\dir/dictionary.0.65536.v1.dict"))
        .isEqualTo("dictionary.0.65536.v1.dict");
    assertThat(FileUtils.getFileNameFromPath("dictionary.0.65536.v1.dict")).isEqualTo("dictionary.0.65536.v1.dict");
  }

  /**
   * Issue #7588, the audit pass that followed #7586: the same "only this JVM's own separator" gap on the OTHER three
   * questions asked of a path - does it end with one, does it start with one, and strip the trailing one.
   */
  @Test
  void endsWithSeparatorAnswersForEitherConvention() {
    assertThat(FileUtils.endsWithSeparator("C:/data/")).isTrue();
    assertThat(FileUtils.endsWithSeparator("C:\\data\\")).isTrue();
    assertThat(FileUtils.endsWithSeparator("C:/data")).isFalse();
    assertThat(FileUtils.endsWithSeparator("")).as("an empty path has no last character to look at").isFalse();
  }

  @Test
  void startsWithSeparatorAnswersForEitherConvention() {
    assertThat(FileUtils.startsWithSeparator("/etc/passwd")).isTrue();
    assertThat(FileUtils.startsWithSeparator("\\windows\\system32")).isTrue();
    assertThat(FileUtils.startsWithSeparator("backups/db.zip")).isFalse();
    assertThat(FileUtils.startsWithSeparator("")).isFalse();
  }

  /**
   * A directory already ending in the OTHER convention's separator must not be given a second one: with a
   * {@code File.separator}-only check, {@code "C:/data/"} on Windows became {@code "C:/data/\\"}.
   */
  @Test
  void appendSeparatorIfMissingDoesNotDoubleUpOnTheOtherConvention() {
    assertThat(FileUtils.appendSeparatorIfMissing("C:/data/")).isEqualTo("C:/data/");
    assertThat(FileUtils.appendSeparatorIfMissing("C:\\data\\")).isEqualTo("C:\\data\\");
    assertThat(FileUtils.appendSeparatorIfMissing("data")).isEqualTo("data" + File.separator);
  }

  /**
   * And the reverse: a trailing separator of either convention is stripped, so the path the database name is then
   * read off does not end in one - which is what used to leave the name EMPTY. A path that IS a single separator is
   * left alone: stripping it would turn the file-system root into the current directory.
   */
  @Test
  void stripTrailingSeparatorRemovesEitherConventionAndNeverTheRoot() {
    assertThat(FileUtils.stripTrailingSeparator("/data/mydb/")).isEqualTo("/data/mydb");
    assertThat(FileUtils.stripTrailingSeparator("C:\\data\\mydb\\")).isEqualTo("C:\\data\\mydb");
    assertThat(FileUtils.stripTrailingSeparator("/data/mydb")).isEqualTo("/data/mydb");
    assertThat(FileUtils.stripTrailingSeparator("/")).as("the root is not the current directory").isEqualTo("/");
    assertThat(FileUtils.stripTrailingSeparator("\\")).isEqualTo("\\");
    assertThat(FileUtils.stripTrailingSeparator("")).isEmpty();
  }

  /**
   * A Windows DRIVE root keeps its separator for the same reason the POSIX root does, and it is the sharper case:
   * {@code "C:"} is not an invalid path that would fail loudly, it is a VALID and drive-RELATIVE one naming the
   * current directory on drive C:. {@code DatabaseFactory} stores this value and {@code LocalDatabase} hands it to
   * {@code new File(...)}, so stripping it silently opens the database somewhere else (PR #7755 review).
   */
  @Test
  void stripTrailingSeparatorKeepsAWindowsDriveRoot() {
    assertThat(FileUtils.stripTrailingSeparator("C:/")).isEqualTo("C:/");
    assertThat(FileUtils.stripTrailingSeparator("C:\\")).isEqualTo("C:\\");
    assertThat(FileUtils.stripTrailingSeparator("z:/")).as("the drive letter's case is not the question").isEqualTo("z:/");

    // A directory UNDER a drive root is an ordinary path, and its trailing separator is ordinary punctuation.
    assertThat(FileUtils.stripTrailingSeparator("C:/data/")).isEqualTo("C:/data");
    assertThat(FileUtils.stripTrailingSeparator("C:\\data\\")).isEqualTo("C:\\data");
    // And a three-character path that is NOT a drive root is stripped as usual.
    assertThat(FileUtils.stripTrailingSeparator("ab/")).isEqualTo("ab");
    assertThat(FileUtils.stripTrailingSeparator("1:/")).as("a digit is not a drive letter").isEqualTo("1:");
  }

  /**
   * "Absolute" has to mean absolute on EITHER platform for a guard that refuses one: a Windows drive-qualified path
   * starts with a letter, so a leading-separator test never sees it, and {@code RestoreSettings} was handing exactly
   * such a path to {@code new File(...)} as a local input (PR #7755 review).
   */
  @Test
  void isAbsolutePathCoversDriveQualifiedPathsToo() {
    assertThat(FileUtils.isAbsolutePath("/etc/passwd")).isTrue();
    assertThat(FileUtils.isAbsolutePath("\\windows\\system32")).isTrue();
    assertThat(FileUtils.isAbsolutePath("C:\\backup.zip")).isTrue();
    assertThat(FileUtils.isAbsolutePath("C:/backup.zip")).isTrue();
    assertThat(FileUtils.isAbsolutePath("C:")).as("a bare drive is still another drive").isTrue();

    assertThat(FileUtils.isAbsolutePath("backups/db.zip")).isFalse();
    assertThat(FileUtils.isAbsolutePath("db.zip")).isFalse();
    assertThat(FileUtils.isAbsolutePath("")).isFalse();
    assertThat(FileUtils.isAbsolutePath("ab:cd")).as("a colon after more than one character is not a drive").isFalse();
  }

  /**
   * Regression test for issue #7825: {@link java.nio.channels.WritableByteChannel#write(ByteBuffer)} is only
   * obliged to consume SOME of what remains in the buffer, so a caller that calls it once and trusts the return
   * value can publish a short write as if it had succeeded. {@link FileUtils#writeFully} has to loop until the
   * buffer is drained instead of trusting one call - this pins the loop against a channel that always writes
   * fewer bytes than it is given, which a real {@link java.nio.channels.FileChannel} on local disk essentially
   * never does, so the bug would not show up against one in a test.
   */
  @Test
  void writeFullyLoopsThroughAShortWritingChannel() throws IOException {
    final byte[] content = "the quick brown fox jumps over the lazy dog".getBytes(StandardCharsets.UTF_8);
    final ByteArrayOutputStream received = new ByteArrayOutputStream();
    final AtomicInteger callCount = new AtomicInteger();

    final WritableByteChannel shortWritingChannel = new WritableByteChannel() {
      @Override
      public int write(final ByteBuffer buffer) {
        callCount.incrementAndGet();
        // Never consumes more than 3 bytes per call, however much the buffer is offering.
        final int n = Math.min(3, buffer.remaining());
        for (int i = 0; i < n; i++)
          received.write(buffer.get());
        return n;
      }

      @Override
      public boolean isOpen() {
        return true;
      }

      @Override
      public void close() {
      }
    };

    FileUtils.writeFully(shortWritingChannel, ByteBuffer.wrap(content));

    assertThat(received.toByteArray()).as("every byte must reach the channel, not just the first short write's worth")
        .isEqualTo(content);
    assertThat(callCount.get()).as("a channel capped at 3 bytes/call needs more than one call to drain the buffer")
        .isGreaterThan(1);
  }

  /**
   * CodeRabbit review: {@link WritableByteChannel#write(ByteBuffer)} may legitimately return 0 with bytes still
   * remaining - a non-blocking channel with no room to write into right now - and {@link FileUtils#writeFully}
   * does not support that case. Retrying such a 0 forever would trade a short write for an unbounded busy-loop
   * burning CPU, so it must fail fast with an {@link IOException} instead.
   */
  @Test
  void writeFullyThrowsRatherThanSpinOnAZeroProgressWrite() {
    final AtomicInteger callCount = new AtomicInteger();
    final WritableByteChannel zeroProgressChannel = new WritableByteChannel() {
      @Override
      public int write(final ByteBuffer buffer) {
        callCount.incrementAndGet();
        return 0;
      }

      @Override
      public boolean isOpen() {
        return true;
      }

      @Override
      public void close() {
      }
    };

    assertThatThrownBy(() -> FileUtils.writeFully(zeroProgressChannel, ByteBuffer.wrap(new byte[] { 1, 2, 3 })))
        .isInstanceOf(IOException.class);
    assertThat(callCount.get()).as("must fail on the first zero-progress call, not retry it").isEqualTo(1);
  }

  /**
   * Issue #14337: the sweep matches the staging name {@code atomicWriteFile} really creates (the JDK's own
   * {@code createTempFile} naming, not a hand-written imitation of it), for the named targets only, and leaves the targets
   * themselves and every other file in place.
   */
  @Test
  void deleteAtomicWriteLeftoversDeletesOnlyTheStagingFilesOfTheNamedTargets(@TempDir final Path dir) throws IOException {
    final Path target = Files.writeString(dir.resolve("schema.json"), "{}");
    final Path other = Files.writeString(dir.resolve("other.json"), "{}");
    final Path staged = Files.createTempFile(dir, "schema.json.", ".tmp");
    final Path stagedOfOther = Files.createTempFile(dir, "other.json.", ".tmp");
    final Path unrelated = Files.writeString(dir.resolve("schema.json.backup.tmp"), "x");

    assertThat(FileUtils.isAtomicWriteLeftoverOf(staged.getFileName().toString(), "schema.json")).isTrue();
    assertThat(FileUtils.isAtomicWriteLeftoverOf("schema.json", "schema.json")).isFalse();
    assertThat(FileUtils.isAtomicWriteLeftoverOf("schema.json.tmp", "schema.json")).isFalse();
    assertThat(FileUtils.isAtomicWriteLeftoverOf("schema.json..tmp", "schema.json")).isFalse();
    assertThat(FileUtils.isAtomicWriteLeftoverOf("xschema.json.1.tmp", "schema.json")).isFalse();
    assertThat(FileUtils.isAtomicWriteLeftoverOf("schema.json.1.2.tmp", "schema.json")).isFalse();

    assertThat(FileUtils.deleteAtomicWriteLeftovers(dir.toFile(), "schema.json")).isEqualTo(1);

    assertThat(staged).doesNotExist();
    assertThat(target).exists();
    assertThat(other).exists();
    assertThat(stagedOfOther).exists();
    assertThat(unrelated).exists();
  }

  @Test
  void deleteAtomicWriteLeftoversOfAMissingDirectoryDeletesNothing(@TempDir final Path dir) {
    assertThat(FileUtils.deleteAtomicWriteLeftovers(dir.resolve("missing").toFile(), "schema.json")).isZero();
  }

  /**
   * Issue #9640: the positional {@link FileChannel#write(ByteBuffer, long)} is no more obliged to write everything
   * than the relative one is. {@link FileUtils#writeFully(FileChannel, ByteBuffer, long)} has to keep writing, at the
   * position the previous call stopped at, until the buffer is drained.
   */
  @Test
  void positionalWriteFullyLoopsThroughAShortWritingFileChannel(@TempDir final Path dir) throws IOException {
    final byte[] content = "the quick brown fox jumps over the lazy dog".getBytes(StandardCharsets.UTF_8);
    final File file = dir.resolve("short-write.bin").toFile();
    try (final RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
      raf.write(new byte[10]);
      final ShortTransferFileChannel channel = new ShortTransferFileChannel(raf.getChannel(), 3);
      final ByteBuffer buffer = ByteBuffer.wrap(content);

      FileUtils.writeFully(channel, buffer, 5);

      assertThat(buffer.hasRemaining()).isFalse();
      assertThat(channel.shortTransfers.get()).as("the cap must have forced short writes").isGreaterThan(1);
    }
    final byte[] onDisk = Files.readAllBytes(file.toPath());
    assertThat(onDisk).hasSize(5 + content.length);
    assertThat(Arrays.copyOfRange(onDisk, 5, onDisk.length)).isEqualTo(content);
  }

  /**
   * Issue #9640: {@link FileUtils#readFully(FileChannel, ByteBuffer, long)} must keep reading through short reads and
   * report the bytes it got, stopping short only at the end of the file - where a single unchecked call took
   * whatever the first read returned as the whole answer.
   */
  @Test
  void positionalReadFullyLoopsThroughAShortReadingFileChannelAndStopsOnlyAtEndOfFile(@TempDir final Path dir)
      throws IOException {
    final byte[] content = "the quick brown fox jumps over the lazy dog".getBytes(StandardCharsets.UTF_8);
    final File file = dir.resolve("short-read.bin").toFile();
    Files.write(file.toPath(), content);
    try (final RandomAccessFile raf = new RandomAccessFile(file, "r")) {
      final ShortTransferFileChannel channel = new ShortTransferFileChannel(raf.getChannel(), 2);

      final ByteBuffer whole = ByteBuffer.allocate(20);
      assertThat(FileUtils.readFully(channel, whole, 4)).isEqualTo(20);
      assertThat(whole.array()).isEqualTo(Arrays.copyOfRange(content, 4, 24));
      assertThat(channel.shortTransfers.get()).as("the cap must have forced short reads").isGreaterThan(1);

      final ByteBuffer pastTheEnd = ByteBuffer.allocate(20);
      assertThat(FileUtils.readFully(channel, pastTheEnd, content.length - 5)).as("only what the file still holds")
          .isEqualTo(5);

      assertThat(FileUtils.readFully(channel, ByteBuffer.allocate(4), content.length)).as("nothing at end of file")
          .isZero();
    }
  }

  /**
   * Regression for #7465.
   * <p>
   * Regression test for issue #7465: {@code FileUtils.atomicWriteFile} and {@code atomicCopyFile} fsync'd the
   * temporary file and then published it with an atomic rename, but never forced the PARENT DIRECTORY. On a POSIX
   * filesystem the rename is a directory-metadata update, and fsyncing the file does not make that entry durable: the
   * guarantee both javadocs state - "a crash leaves the previous valid file untouched" - was exact for a crash of the
   * process and weaker than stated for a crash of the machine.
   * <p>
   * A genuine crash-consistency test would have to kill a process between the rename and the force, which is a
   * harness question rather than a unit test. What IS testable, and what regressed here, is whether the publish path
   * performs the directory fsync at all - so that is what these assert, by observing the one thing that fsync needs:
   * the parent directory opened as a channel. Nothing else on either path opens a DIRECTORY.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class AtomicWriteDirectoryFsync {

    @TempDir
    Path tempDir;

    @BeforeEach
    void fileSyncOn() {
      // these tests are about fsync, which the unit-test lanes turn off (arcadedb.fileSync)
      GlobalConfiguration.FILE_SYNC.setValue(true);
    }

    @AfterEach
    void restoreFileSync() {
      GlobalConfiguration.FILE_SYNC.reset();
    }

    @Test
    void atomicWriteForcesTheParentDirectoryAfterPublishingTheRename() throws Exception {
      final Path target = tempDir.resolve("schema.json");
      Files.writeString(target, "old");

      final int directoryOpens = countDirectoryOpens(() -> FileUtils.atomicWriteFile(target.toFile(), "new"));

      assertThat(directoryOpens)
          .as("the rename that publishes the file is directory metadata and has to be fsync'd on its own")
          .isEqualTo(isWindows() ? 0 : 1);
      assertThat(Files.readString(target)).isEqualTo("new");
    }

    @Test
    void atomicCopyForcesTheParentDirectoryToo() throws Exception {
      final Path source = tempDir.resolve("schema.json");
      final Path target = tempDir.resolve("schema.prev.json");
      Files.writeString(source, "generation-1");

      final int directoryOpens = countDirectoryOpens(() -> FileUtils.atomicCopyFile(source.toFile(), target.toFile()));

      assertThat(directoryOpens).isEqualTo(isWindows() ? 0 : 1);
      assertThat(Files.readString(target)).isEqualTo("generation-1");
      assertThat(Files.readString(source)).as("the source must never be moved aside").isEqualTo("generation-1");
    }

    /**
     * Issue #8635: the schema save publishes schema.prev.json and then schema.json into the same directory, and the
     * second publication's directory fsync makes both renames durable. The copy can therefore leave the fsync to it,
     * which halves the device flushes of every schema change, and the pair still forces the directory exactly once.
     */
    @Test
    void atomicCopyLeavesTheDirectoryFsyncToACallerThatForcesItNext() throws Exception {
      final Path source = tempDir.resolve("schema.json");
      final Path target = tempDir.resolve("schema.prev.json");
      Files.writeString(source, "generation-1");

      assertThat(countDirectoryOpens(() -> FileUtils.atomicCopyFile(source.toFile(), target.toFile(), false))).isZero();
      assertThat(Files.readString(target)).isEqualTo("generation-1");
      assertThat(Files.readString(source)).as("the source must never be moved aside").isEqualTo("generation-1");

      assertThat(countDirectoryOpens(() -> {
        FileUtils.atomicCopyFile(source.toFile(), target.toFile(), false);
        FileUtils.atomicWriteFile(source.toFile(), "generation-2");
      })).isEqualTo(isWindows() ? 0 : 1);
      assertThat(Files.readString(target)).isEqualTo("generation-1");
      assertThat(Files.readString(source)).isEqualTo("generation-2");
    }

    @Test
    void forcingADirectorySucceedsOnEveryPlatformThatCan() {
      // Linux and macOS - where CI and every supported server deployment run - open a directory as a channel and
      // force it. Windows throws on the open instead, and the contract is that this is TOLERATED rather than fatal:
      // a durability improvement a platform cannot provide must never turn into a failed schema save on it.
      if (!isWindows())
        assertThat(FileUtils.forceDirectory(tempDir)).isTrue();
    }

    /**
     * A path that cannot be forced is refused per call and says NOTHING about the rest of the JVM. Whether this
     * platform can fsync a directory at all is decided once from the platform itself, so one uncooperative
     * directory - a network mount, an unusual permission - cannot silently turn the guarantee off for every other
     * database in the process (code review on PR #7855).
     */
    @Test
    void aPathThatCannotBeForcedIsRefusedWithoutDisablingTheFsyncForTheWholeJvm() throws Exception {
      final Path notADirectory = tempDir.resolve("plain.txt");
      Files.writeString(notADirectory, "x");

      assertThatCode(() -> FileUtils.forceDirectory(tempDir.resolve("absent"))).doesNotThrowAnyException();
      assertThatCode(() -> FileUtils.forceDirectory(notADirectory)).doesNotThrowAnyException();
      assertThatCode(() -> FileUtils.forceDirectory(null)).doesNotThrowAnyException();

      if (!isWindows())
        assertThat(FileUtils.forceDirectory(tempDir)).as("a real directory must still be forced afterwards").isTrue();
    }

    /**
     * And the same holds through the publish path: a directory the channel layer refuses leaves the write correct
     * and the NEXT publish, into a directory that works, still fsync'd.
     */
    @Test
    void oneRefusedDirectoryDoesNotStopTheNextPublishFromForcingItsOwn() throws Exception {
      final Path target = tempDir.resolve("schema.json");
      Files.writeString(target, "old");

      try (final MockedStatic<FileChannel> ignored = mockStatic(FileChannel.class, invocation -> {
        if (isDirectoryOpen(invocation))
          throw new IOException("this directory will not open");
        return invocation.callRealMethod();
      })) {
        FileUtils.atomicWriteFile(target.toFile(), "new");
      }

      assertThat(countDirectoryOpens(() -> FileUtils.atomicWriteFile(target.toFile(), "newer")))
          .as("one directory's refusal must not be generalised into a verdict about every other")
          .isEqualTo(isWindows() ? 0 : 1);
      assertThat(Files.readString(target)).isEqualTo("newer");
    }

    @Test
    void aPlatformThatRefusesToForceADirectoryStillPublishesTheFile() throws Exception {
      final Path target = tempDir.resolve("configuration.json");
      Files.writeString(target, "old");

      try (final MockedStatic<FileChannel> ignored = mockStatic(FileChannel.class, invocation -> {
        if (isDirectoryOpen(invocation))
          throw new IOException("this platform does not open directories");
        return invocation.callRealMethod();
      })) {
        FileUtils.atomicWriteFile(target.toFile(), "new");
      }

      assertThat(Files.readString(target)).as("a directory fsync that cannot be had is not a failed write")
          .isEqualTo("new");
    }

    /**
     * A directory created on the way to the target is durable only once its own entry - which lives in ITS parent -
     * has been fsync'd. Without that, a power failure right after a publish into a freshly created nested path can
     * lose the whole directory, taking the carefully fsync'd and atomically renamed file inside it along (CodeRabbit
     * on PR #7855). Every level has to be forced, not only the one the file lands in.
     */
    @Test
    void everyDirectoryCreatedOnTheWayToTheTargetIsForcedAsItIsCreated() throws Exception {
      final Path a = tempDir.resolve("a");
      final Path b = a.resolve("b");
      final Path c = b.resolve("c");

      final List<Path> forced = recordDirectoryOpens(() -> FileUtils.atomicWriteFile(c.resolve("config.json").toFile(), "new"));

      if (!isWindows())
        assertThat(forced)
            .as("each new level's entry lives in its parent, so each parent has to be forced as the level appears")
            .containsExactlyInAnyOrder(tempDir, a, b, c);
      assertThat(Files.readString(c.resolve("config.json"))).isEqualTo("new");
    }

    /** Runs {@code publish} with {@code FileChannel.open} observed, counting the opens of {@link #tempDir} itself. */
    private int countDirectoryOpens(final ThrowingRunnable publish) throws Exception {
      final AtomicInteger opens = new AtomicInteger();
      try (final MockedStatic<FileChannel> ignored = mockStatic(FileChannel.class, invocation -> {
        if (isDirectoryOpen(invocation))
          opens.incrementAndGet();
        return invocation.callRealMethod();
      })) {
        publish.run();
      }
      return opens.get();
    }

    /** As {@link #countDirectoryOpens}, but records WHICH directories were opened rather than how many times. */
    private List<Path> recordDirectoryOpens(final ThrowingRunnable publish) throws Exception {
      final List<Path> opened = new ArrayList<>();
      try (final MockedStatic<FileChannel> ignored = mockStatic(FileChannel.class, invocation -> {
        if ("open".equals(invocation.getMethod().getName()) && invocation.getMethod().getParameterCount() == 2) {
          final Path path = invocation.getArgument(0);
          if (Files.isDirectory(path))
            opened.add(path);
        }
        return invocation.callRealMethod();
      })) {
        publish.run();
      }
      return opened;
    }

    /**
     * {@code FileChannel.open(Path, OpenOption...)} delegates to {@code open(Path, Set, FileAttribute...)}, and the
     * static mock intercepts BOTH - so the varargs form is matched on its parameter count, or one call to it counts
     * as two.
     */
    private boolean isDirectoryOpen(final InvocationOnMock invocation) {
      return "open".equals(invocation.getMethod().getName()) && invocation.getMethod().getParameterCount() == 2
          && tempDir.equals(invocation.getArgument(0));
    }

    private static boolean isWindows() {
      return System.getProperty("os.name").toLowerCase(Locale.ROOT).contains("win");
    }

    private interface ThrowingRunnable {
      void run() throws Exception;
    }
  }

  /**
   * Issue #12825: the database size is summed over a directory that background work (columnar segment replacement, WAL
   * segments) changes concurrently. A file or directory that disappears between being listed and being measured must count
   * as 0 bytes instead of failing the whole sum, while any other I/O error still fails.
   */
  @Nested
  class DirectorySize {

    @Test
    void sumsRegularFilesInNestedDirectories() throws IOException {
      Files.write(tempDir.resolve("a.bin"), new byte[10]);
      final Path sub = Files.createDirectory(tempDir.resolve("sub"));
      Files.write(sub.resolve("b.bin"), new byte[20]);
      Files.createDirectory(sub.resolve("empty"));

      assertThat(FileUtils.getDirectorySize(tempDir)).isEqualTo(30L);
    }

    @Test
    void missingDirectoryMeasuresZero() throws IOException {
      assertThat(FileUtils.getDirectorySize(tempDir.resolve("gone"))).isEqualTo(0L);
    }

    @Test
    void fileThatVanishedBeforeBeingMeasuredCountsAsZero() throws IOException {
      final FileUtils.DirectorySizeVisitor visitor = new FileUtils.DirectorySizeVisitor();
      final Path gone = tempDir.resolve("seg-0000000000000040.acs");

      assertThat(visitor.visitFileFailed(gone, new NoSuchFileException(gone.toString()))).isEqualTo(FileVisitResult.CONTINUE);
      assertThat(visitor.getTotal()).isEqualTo(0L);
    }

    @Test
    void directoryThatVanishedWhileBeingListedCountsAsZero() throws IOException {
      final FileUtils.DirectorySizeVisitor visitor = new FileUtils.DirectorySizeVisitor();
      final Path gone = tempDir.resolve("b1");

      assertThat(visitor.postVisitDirectory(gone, new NoSuchFileException(gone.toString()))).isEqualTo(FileVisitResult.CONTINUE);
      assertThat(visitor.postVisitDirectory(tempDir, null)).isEqualTo(FileVisitResult.CONTINUE);
    }

    @Test
    void otherIOErrorsStillFail() {
      final FileUtils.DirectorySizeVisitor visitor = new FileUtils.DirectorySizeVisitor();
      final AccessDeniedException denied = new AccessDeniedException(tempDir.toString());
      final IOException broken = new IOException("disk error");

      assertThatThrownBy(() -> visitor.visitFileFailed(tempDir, denied)).isSameAs(denied);
      assertThatThrownBy(() -> visitor.postVisitDirectory(tempDir, broken)).isSameAs(broken);
    }

    /**
     * The first file visited deletes every other entry of the directory, which the walker has typically already listed, the
     * way a columnar merge removes the segments it replaced. The walk completes and counts only what was still there.
     */
    @Test
    void entriesRemovedDuringTheWalkAreSkipped() throws IOException {
      final Path dir = Files.createDirectory(tempDir.resolve("db"));
      for (int i = 0; i < 8; i++)
        Files.write(dir.resolve("f" + i), new byte[100 + i]);
      final Path sub = Files.createDirectory(dir.resolve("sub"));
      Files.write(sub.resolve("inner"), new byte[1000]);

      final long[] expected = { -1L };
      final FileUtils.DirectorySizeVisitor visitor = new FileUtils.DirectorySizeVisitor() {
        @Override
        public FileVisitResult visitFile(final Path file, final BasicFileAttributes attrs) throws IOException {
          if (expected[0] < 0 && file.getParent().equals(dir)) {
            // what was counted before (the sub directory if the walker entered it first) plus this file survives
            expected[0] = getTotal() + attrs.size();
            try (DirectoryStream<Path> siblings = Files.newDirectoryStream(dir)) {
              for (final Path sibling : siblings)
                if (!sibling.equals(file))
                  FileUtils.deleteRecursively(sibling.toFile());
            }
          }
          return super.visitFile(file, attrs);
        }
      };

      Files.walkFileTree(dir, visitor);

      assertThat(expected[0]).isGreaterThanOrEqualTo(100L);
      assertThat(visitor.getTotal()).isEqualTo(expected[0]);
    }
  }
}
