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
package com.arcadedb.integration.exporter.format;

import com.arcadedb.integration.exporter.ExportException;
import com.arcadedb.integration.exporter.ExporterContext;
import com.arcadedb.integration.exporter.ExporterSettings;
import com.arcadedb.integration.importer.ConsoleLogger;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.GroupPrincipal;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.UserPrincipal;
import java.nio.file.attribute.UserPrincipalNotFoundException;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15976 review: the no-overwrite commit must never replace a target that already exists.
 * {@code Files.move} with {@code ATOMIC_MOVE} and without {@code REPLACE_EXISTING} does not guarantee that -
 * on OpenJDK it performs a plain rename and replaces the target - so the commit publishes with
 * {@link Files#createLink(Path, Path)}, which fails atomically when the target is there. On a filesystem
 * without hard links it falls back to a rename after rechecking the target, which the export claim makes
 * safe against other ArcadeDB exports.
 */
class CommitExportFileNoOverwriteTest {

  @TempDir
  Path directory;

  /**
   * A minimal concrete exporter exposing the staging helpers. The database is never touched by them.
   */
  private static class TestExporter extends AbstractExporterFormat {
    private IOException       ioFailure;
    private RuntimeException  runtimeFailure;
    private boolean           failOwnership;
    private UserPrincipal     recordedOwner;
    private GroupPrincipal    recordedGroup;

    TestExporter(final boolean overwrite) {
      super(null, settings(overwrite), new ExporterContext(), new ConsoleLogger(0));
    }

    void failLinkWith(final IOException failure) {
      ioFailure = failure;
    }

    void failLinkWith(final RuntimeException failure) {
      runtimeFailure = failure;
    }

    @Override
    protected void applyPreservedOwnerAndGroup(final PosixFileAttributeView tempView, final UserPrincipal owner,
        final GroupPrincipal group) throws IOException {
      recordedOwner = owner;
      recordedGroup = group;
      if (failOwnership)
        throw new IOException("simulated setOwner/setGroup failure");
      super.applyPreservedOwnerAndGroup(tempView, owner, group);
    }

    @Override
    protected void linkTempToTarget(final Path target, final Path temp) throws IOException {
      if (runtimeFailure != null)
        throw runtimeFailure;
      if (ioFailure != null)
        throw ioFailure;
      super.linkTempToTarget(target, temp);
    }

    private static ExporterSettings settings(final boolean overwrite) {
      final ExporterSettings settings = new ExporterSettings();
      settings.overwriteFile = overwrite;
      return settings;
    }

    @Override
    public void exportDatabase() {
    }

    @Override
    public String getName() {
      return "test";
    }
  }

  @Test
  void noOverwriteCommitRefusesToReplaceAnExistingTarget() throws Exception {
    final TestExporter exporter = new TestExporter(false);
    final File target = directory.resolve("export.jsonl.tgz").toFile();
    final File temp = exporter.createTempExportFile(target);
    try {
      Files.writeString(temp.toPath(), "new-export", StandardCharsets.UTF_8);
      Files.writeString(target.toPath(), "previous-export", StandardCharsets.UTF_8);

      assertThatThrownBy(() -> exporter.commitExportFile(temp, target))
          .isInstanceOfAny(FileAlreadyExistsException.class, ExportException.class);

      assertThat(Files.readString(target.toPath(), StandardCharsets.UTF_8))
          .as("the existing target after a refused no-overwrite commit").isEqualTo("previous-export");
      assertThat(temp).as("the staged temp the caller must clean up after a refused commit").exists();
    } finally {
      exporter.deleteTempExportFile(temp);
    }
  }

  @Test
  void noOverwriteCommitPublishesWhenTheTargetIsAbsent() throws Exception {
    final TestExporter exporter = new TestExporter(false);
    final File target = directory.resolve("export.jsonl.tgz").toFile();
    final File temp = exporter.createTempExportFile(target);
    Files.writeString(temp.toPath(), "new-export", StandardCharsets.UTF_8);

    exporter.commitExportFile(temp, target);

    assertThat(Files.readString(target.toPath(), StandardCharsets.UTF_8)).isEqualTo("new-export");
    assertThat(temp).as("the temp name once its content is published at the target").doesNotExist();
  }

  @Test
  void fallbackPublishesByRenameWhenHardLinkingIsUnsupported() throws Exception {
    final TestExporter exporter = new TestExporter(false);
    exporter.failLinkWith(new UnsupportedOperationException("no hard links on this filesystem"));
    fallbackPublishes(exporter);
  }

  @Test
  void fallbackPublishesByRenameWhenHardLinkingThrowsIoException() throws Exception {
    final TestExporter exporter = new TestExporter(false);
    exporter.failLinkWith(new IOException("simulated filesystem without hard links"));
    fallbackPublishes(exporter);
  }

  private void fallbackPublishes(final TestExporter exporter) throws Exception {
    final File target = directory.resolve("export.jsonl.tgz").toFile();
    final File temp = exporter.createTempExportFile(target);
    Files.writeString(temp.toPath(), "new-export", StandardCharsets.UTF_8);

    exporter.commitExportFile(temp, target);

    assertThat(Files.readString(target.toPath(), StandardCharsets.UTF_8)).isEqualTo("new-export");
    assertThat(temp).as("the temp name after publishing by rename").doesNotExist();
  }

  @Test
  void fallbackRefusesToReplaceAnExistingTarget() throws Exception {
    final TestExporter exporter = new TestExporter(false);
    exporter.failLinkWith(new IOException("simulated filesystem without hard links"));
    final File target = directory.resolve("export.jsonl.tgz").toFile();
    final File temp = exporter.createTempExportFile(target);
    try {
      Files.writeString(temp.toPath(), "new-export", StandardCharsets.UTF_8);
      Files.writeString(target.toPath(), "previous-export", StandardCharsets.UTF_8);

      assertThatThrownBy(() -> exporter.commitExportFile(temp, target)).isInstanceOf(FileAlreadyExistsException.class);

      assertThat(Files.readString(target.toPath(), StandardCharsets.UTF_8))
          .as("the existing target after a refused fallback commit").isEqualTo("previous-export");
      assertThat(temp).as("the staged temp the caller must clean up after a refused commit").exists();
    } finally {
      exporter.deleteTempExportFile(temp);
    }
  }

  /**
   * When overwriting, the staged temp must carry the existing target's permissions from the moment it is
   * created, not only from the commit: until then the writer fills it with a database dump, and a temp created
   * with umask permissions (0644 at umask 022) would let other local users read that dump while the export
   * runs, even when the previous export was deliberately restricted (issue #15976 review).
   */
  @Test
  void stagedTempGetsExistingTargetPermissionsAtCreationWhenOverwriting() throws Exception {
    Assumptions.assumeTrue(Files.getFileAttributeView(directory, PosixFileAttributeView.class) != null);
    final TestExporter exporter = new TestExporter(true);
    final File target = directory.resolve("export.jsonl.tgz").toFile();
    Files.writeString(target.toPath(), "previous-export", StandardCharsets.UTF_8);
    final Set<PosixFilePermission> restricted = EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE,
        PosixFilePermission.GROUP_READ);
    Files.setPosixFilePermissions(target.toPath(), restricted);

    final File temp = exporter.createTempExportFile(target);
    try {
      assertThat(Files.getPosixFilePermissions(temp.toPath()))
          .as("permissions of the staged temp before anything is written to it").isEqualTo(restricted);
    } finally {
      exporter.deleteTempExportFile(temp);
    }
  }

  /**
   * An overwrite must publish the staged temp with the previous export's owner and group, not the creating
   * user's defaults: truncating in place kept both, while a rename of a fresh temp would hand a 0640 dump to
   * the creator's group and take it from the previous export's group (issue #15976 review).
   */
  @Test
  void stagedTempPreservesOwnerGroupAndModeOfExistingTarget() throws Exception {
    Assumptions.assumeTrue(Files.getFileAttributeView(directory, PosixFileAttributeView.class) != null);
    final TestExporter exporter = new TestExporter(true);
    final File target = directory.resolve("export.jsonl.tgz").toFile();
    Files.writeString(target.toPath(), "previous-export", StandardCharsets.UTF_8);
    final Set<PosixFilePermission> restricted = EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE,
        PosixFilePermission.GROUP_READ);
    Files.setPosixFilePermissions(target.toPath(), restricted);
    final PosixFileAttributes targetAttrs = Files.readAttributes(target.toPath(), PosixFileAttributes.class);

    final File temp = exporter.createTempExportFile(target);
    try {
      assertThat(exporter.recordedOwner).as("the owner preserve was asked to apply").isEqualTo(targetAttrs.owner());
      assertThat(exporter.recordedGroup).as("the group preserve was asked to apply").isEqualTo(targetAttrs.group());
      final PosixFileAttributes tempAttrs = Files.readAttributes(temp.toPath(), PosixFileAttributes.class);
      assertThat(tempAttrs.owner()).isEqualTo(targetAttrs.owner());
      assertThat(tempAttrs.group()).isEqualTo(targetAttrs.group());
      assertThat(tempAttrs.permissions()).isEqualTo(restricted);
    } finally {
      exporter.deleteTempExportFile(temp);
    }

    // ON A MACHINE WHERE THE USER BELONGS TO A SECOND GROUP, THE STAGED TEMP MUST REALLY TAKE THAT GROUP
    final String otherGroup = otherGroupOfCurrentUser(targetAttrs.group().getName());
    if (otherGroup != null) {
      final GroupPrincipal other;
      try {
        // lookupPrincipalByGroupName, not lookupPrincipalByName: the latter resolves a user, and a
        // group name that is no user's name fails with UserPrincipalNotFoundException.
        other = directory.getFileSystem().getUserPrincipalLookupService().lookupPrincipalByGroupName(otherGroup);
      } catch (final UserPrincipalNotFoundException e) {
        // The group is listed in /etc/group but cannot be resolved on this machine: the checks above
        // already verified the preserve, so skip only this part instead of failing the test.
        return;
      }
      Files.getFileAttributeView(target.toPath(), PosixFileAttributeView.class).setGroup(other);
      final File regroupedTemp = exporter.createTempExportFile(target);
      try {
        assertThat(Files.readAttributes(regroupedTemp.toPath(), PosixFileAttributes.class).group().getName())
            .as("the group of a staged temp for a target in another group").isEqualTo(otherGroup);
      } finally {
        exporter.deleteTempExportFile(regroupedTemp);
      }
    }
  }

  private String otherGroupOfCurrentUser(final String primaryGroup) throws Exception {
    final Path etcGroup = Path.of("/etc/group");
    if (!Files.exists(etcGroup))
      return null;
    final String user = System.getProperty("user.name");
    for (final String line : Files.readAllLines(etcGroup)) {
      final String[] fields = line.split(":");
      if (fields.length == 4 && !fields[0].equals(primaryGroup) && List.of(fields[3].split(",")).contains(user))
        return fields[0];
    }
    return null;
  }

  /**
   * If the preserved owner/group cannot be applied, the export must fail without publishing and without
   * touching the previous export - silently publishing with the creator's group would widen access to the dump.
   */
  @Test
  void ownershipFailureAtCreationLeavesNoTempBehind() throws Exception {
    final TestExporter exporter = new TestExporter(true);
    exporter.failOwnership = true;
    final File target = directory.resolve("export.jsonl.tgz").toFile();
    Files.writeString(target.toPath(), "previous-export", StandardCharsets.UTF_8);

    assertThatThrownBy(() -> exporter.createTempExportFile(target)).isInstanceOf(IOException.class);
    assertThat(Files.readString(target.toPath(), StandardCharsets.UTF_8)).isEqualTo("previous-export");
    try (var entries = Files.list(directory)) {
      assertThat(entries.map(p -> p.getFileName().toString()).filter(name -> name.startsWith(".arcadedb-export-")))
          .as("staged temps left behind").isEmpty();
    }
  }

  @Test
  void ownershipFailureAtCommitDoesNotPublishOverThePreviousExport() throws Exception {
    final TestExporter exporter = new TestExporter(true);
    final File target = directory.resolve("export.jsonl.tgz").toFile();
    Files.writeString(target.toPath(), "previous-export", StandardCharsets.UTF_8);
    final File temp = exporter.createTempExportFile(target);
    try {
      Files.writeString(temp.toPath(), "new-export", StandardCharsets.UTF_8);
      exporter.failOwnership = true;

      assertThatThrownBy(() -> exporter.commitExportFile(temp, target)).isInstanceOf(IOException.class);

      assertThat(Files.readString(target.toPath(), StandardCharsets.UTF_8))
          .as("the previous export after a refused commit").isEqualTo("previous-export");
      assertThat(temp).as("the staged temp the caller must clean up after a refused commit").exists();
    } finally {
      exporter.deleteTempExportFile(temp);
    }
  }

  @Test
  void stagingStaysBoundedForALongTargetName() throws Exception {
    final TestExporter exporter = new TestExporter(false);
    // 230 CHARACTERS FIT A 255-BYTE LIMIT ALONGSIDE THE .exporting LOCK, BUT NOT AS A TEMP PREFIX ON TOP OF THEM
    final File target = directory.resolve("a".repeat(230) + ".tgz").toFile();
    final File temp = exporter.createTempExportFile(target);
    try {
      assertThat(temp.getName()).startsWith(".arcadedb-export-").hasSizeLessThan(60);
      Files.writeString(temp.toPath(), "new-export", StandardCharsets.UTF_8);
      exporter.commitExportFile(temp, target);
      assertThat(Files.readString(target.toPath(), StandardCharsets.UTF_8)).isEqualTo("new-export");
    } finally {
      exporter.deleteTempExportFile(temp);
      target.delete();
    }
  }
}
