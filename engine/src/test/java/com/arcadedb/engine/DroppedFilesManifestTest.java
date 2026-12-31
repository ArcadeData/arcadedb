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
package com.arcadedb.engine;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.log.WarningCapture;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** What an open does with the files a dropped type left behind, from the manifest the drop wrote (issue #14339). */
class DroppedFilesManifestTest extends TestHelper {
  private static final String DROPPED       = "T_0.900.65536.v1.bucket";
  private static final String ALSO_DROPPED  = "Größe_0.901.65536.v1.bucket";
  private static final String OTHER_VERSION = DroppedFilesManifest.checksumOf("another schema".getBytes(StandardCharsets.UTF_8));

  private Path databasePath;
  private Path manifest;

  @BeforeEach
  void createSchema() {
    database.getSchema().createDocumentType("Kept");
    databasePath = Path.of(database.getDatabasePath()).toAbsolutePath().normalize();
    manifest = databasePath.resolve(DroppedFilesManifest.FILE_NAME);
  }

  @Test
  void theManifestIsWrittenInItsDocumentedFormat() throws IOException {
    DroppedFilesManifest.write(databasePath, List.of(new DroppedFilesManifest.Entry(DROPPED, List.of("aa", "bb"))));

    assertThat(new JSONObject(Files.readString(manifest)).toMap()).isEqualTo(new JSONObject(
        "{\"version\":1,\"files\":[{\"path\":\"" + DROPPED + "\",\"schemaChecksums\":[\"aa\",\"bb\"]}]}").toMap());

    DroppedFilesManifest.remove(databasePath);
    assertThat(manifest).doesNotExist();
    DroppedFilesManifest.remove(databasePath);
  }

  @Test
  void theChecksumIsTheSha256OfTheBytes() {
    assertThat(DroppedFilesManifest.checksumOf("abc".getBytes(StandardCharsets.UTF_8))).isEqualTo(
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
  }

  @Test
  void aMatchingSchemaDeletesTheListedFilesAndTheManifest() throws IOException {
    final Path sideFile = createFile(DROPPED);
    final Path nonAscii = createFile(ALSO_DROPPED);
    final Path unlisted = createFile("T_1.902.65536.v1.bucket");
    final ComponentFile registered = register(databasePath, "Registered_0");
    writeManifest(entry(DROPPED, schemaChecksum()), entry(ALSO_DROPPED, schemaChecksum()),
        entry(registered.getFileName(), schemaChecksum()));

    assertThat(recover()).isEmpty();

    assertThat(sideFile).doesNotExist();
    assertThat(nonAscii).doesNotExist();
    assertThat(registered.getOSFile()).doesNotExist();
    assertThat(fileManager().existsFile(registered.getFileId())).isFalse();
    assertThat(unlisted).exists();
    assertThat(manifest).doesNotExist();
  }

  /** Two files can carry one component name: the one created since the drop must stay. */
  @Test
  void aFileIsMatchedByItsPathAndNotByItsComponentName() throws IOException {
    final ComponentFile dropped = register(databasePath, "Twin_0");
    final ComponentFile live = register(databasePath, "Twin_0");
    writeManifest(entry(dropped.getFileName(), schemaChecksum()));

    recover();

    assertThat(dropped.getOSFile()).doesNotExist();
    assertThat(live.getOSFile()).exists();
    assertThat(fileManager().getFileByComponentName("Twin_0")).isSameAs(live);

    fileManager().dropFile(live.getFileId());
  }

  @Test
  void anotherSchemaKeepsTheFilesAndRemovesTheManifest() throws IOException {
    final Path file = createFile(DROPPED);
    final Path other = createFile(ALSO_DROPPED);
    writeManifest(entry(DROPPED, OTHER_VERSION), entry(ALSO_DROPPED, OTHER_VERSION));

    final List<String> warnings = recover();

    assertThat(file).exists();
    assertThat(other).exists();
    assertThat(manifest).doesNotExist();
    assertThat(String.join("\n", warnings)).contains(DROPPED, ALSO_DROPPED);
  }

  /** The schema is read back from its previous copy then, which is not the one the drop was published in. */
  @Test
  void aMissingSchemaMatchesNothing() throws IOException {
    final Path file = createFile(DROPPED);
    writeManifest(entry(DROPPED, schemaChecksum()));
    final Path schema = databasePath.resolve(LocalSchema.SCHEMA_FILE_NAME);
    final byte[] content = Files.readAllBytes(schema);
    Files.delete(schema);
    try {
      recover();
    } finally {
      Files.write(schema, content);
    }

    assertThat(file).exists();
    assertThat(manifest).doesNotExist();
  }

  /** The save that would have published the second drop did not happen: only the leftover of the one before it goes. */
  @Test
  void aLeftoverFromAnEarlierSaveGoesWithEitherChecksum() throws IOException {
    final Path leftover = createFile(DROPPED);
    final Path queuedByTheLastSave = createFile(ALSO_DROPPED);
    writeManifest(entry(DROPPED, schemaChecksum(), OTHER_VERSION), entry(ALSO_DROPPED, OTHER_VERSION));

    recover();

    assertThat(leftover).doesNotExist();
    assertThat(queuedByTheLastSave).exists();
    assertThat(manifest).doesNotExist();

    createFile(DROPPED);
    writeManifest(entry(DROPPED, OTHER_VERSION, schemaChecksum()), entry(ALSO_DROPPED, schemaChecksum()));

    recover();

    assertThat(leftover).doesNotExist();
    assertThat(queuedByTheLastSave).doesNotExist();
    assertThat(manifest).doesNotExist();
  }

  @Test
  void aManifestCutShortIsRemovedAndDeletesNothing() throws IOException {
    final Path file = createFile(ALSO_DROPPED);
    writeManifest(entry(ALSO_DROPPED, schemaChecksum()));
    final byte[] whole = Files.readAllBytes(manifest);
    final int insideCharacter = new String(whole, StandardCharsets.ISO_8859_1).indexOf("Gr") + 3;
    assertThat(whole[insideCharacter - 1]).as("the first byte of a two-byte character").isEqualTo((byte) 0xC3);

    for (final int length : new int[] { 0, 1, insideCharacter, whole.length / 2, whole.length - 1 }) {
      Files.write(manifest, Arrays.copyOf(whole, length));

      final List<String> warnings = recover();

      assertThat(manifest).as("cut at %d", length).doesNotExist();
      assertThat(file).as("cut at %d", length).exists();
      assertThat(warnings).as("cut at %d", length).anyMatch(w -> w.contains(DroppedFilesManifest.FILE_NAME));
    }
  }

  @Test
  void anUnknownVersionFailsTheOpen() throws IOException {
    final Path file = createFile(DROPPED);
    Files.writeString(manifest, "{\"version\":2,\"files\":[]}");

    assertThatThrownBy(() -> DroppedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_WRITE))
        .isInstanceOf(IOException.class).hasMessageContaining("version").hasMessageContaining(manifest.toString());

    assertThat(manifest).exists();
    assertThat(file).exists();
  }

  @Test
  void readOnlyChangesNothing() throws IOException {
    final Path file = createFile(DROPPED);
    writeManifest(entry(DROPPED, schemaChecksum()));

    DroppedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_ONLY);

    assertThat(file).exists();
    assertThat(manifest).exists();
  }

  /** The load also runs on a live database, whose queue owns the files the manifest lists. */
  @Test
  void aQueueThatIsNotEmptyKeepsTheManifest() throws IOException {
    final ComponentFile queued = register(databasePath, "Queued_0");
    writeManifest(entry(queued.getFileName(), schemaChecksum()));
    fileManager().beginDeferringDrops();
    try {
      fileManager().dropFile(queued.getFileId());
    } finally {
      fileManager().endDeferringDrops();
    }

    recover();

    assertThat(queued.getOSFile()).exists();
    assertThat(manifest).exists();
    assertThat(fileManager().deletePendingDrops()).isTrue();
  }

  /** As after a crash between the deletions and the removal of the manifest. */
  @Test
  void runTwiceIsHarmless() throws IOException {
    final Path file = createFile(DROPPED);
    writeManifest(entry(DROPPED, schemaChecksum()));
    final byte[] content = Files.readAllBytes(manifest);

    recover();
    Files.write(manifest, content);
    assertThat(recover()).isEmpty();
    assertThat(recover()).isEmpty();

    assertThat(file).doesNotExist();
    assertThat(manifest).doesNotExist();
  }

  @Test
  void aPathOutsideTheDatabaseAndItsExternalBucketPathIsRefused(@TempDir final Path outside) throws IOException {
    final Path relative = Files.createFile(databasePath.resolveSibling("outside-the-database.bucket"));
    final Path absolute = Files.createFile(outside.resolve(DROPPED));
    try {
      writeManifest(entry("../" + relative.getFileName(), schemaChecksum()), entry(absolute.toString(), schemaChecksum()),
          entry("", schemaChecksum()));

      final String warnings = String.join("\n", recover());

      assertThat(relative).exists();
      assertThat(absolute).exists();
      assertThat(databasePath).exists();
      assertThat(warnings).contains(relative.getFileName().toString(), absolute.toString());
    } finally {
      Files.deleteIfExists(relative);
    }
  }

  /** The file manager scans the external bucket path, so it has the files of it registered. */
  @Test
  void aFileInTheExternalBucketPathIsDeleted(@TempDir final Path external) throws IOException {
    final ComponentFile file = register(external, "External_0");
    writeManifest(entry(file.getFilePath(), schemaChecksum()));

    assertThat(recover()).isEmpty();
    assertThat(file.getOSFile()).doesNotExist();
    assertThat(fileManager().existsFile(file.getFileId())).isFalse();
    assertThat(manifest).doesNotExist();

    // The crash after the deletion: the scan does not find the file any more
    writeManifest(entry(file.getFilePath(), schemaChecksum()));
    assertThat(recover()).isEmpty();
    assertThat(manifest).doesNotExist();
  }

  /** A directory that is not empty stands for any file the file system does not let go. */
  @Test
  void aFileThatCannotBeDeletedStaysInTheManifest() throws IOException {
    final Path deletable = createFile(DROPPED);
    final Path stuck = Files.createDirectory(databasePath.resolve("stuck"));
    final Path inside = Files.createFile(stuck.resolve("file"));
    writeManifest(entry(DROPPED, schemaChecksum()), entry("stuck", schemaChecksum()));

    final List<String> warnings = recover();

    assertThat(deletable).doesNotExist();
    assertThat(stuck).exists();
    assertThat(String.join("\n", warnings)).contains("stuck").doesNotContain(DROPPED);
    final JSONObject kept = new JSONObject(Files.readString(manifest));
    assertThat(kept.getJSONArray("files").length()).isEqualTo(1);
    assertThat(kept.getJSONArray("files").getJSONObject(0).getString("path")).isEqualTo("stuck");

    Files.delete(inside);
    assertThat(recover()).isEmpty();
    assertThat(stuck).doesNotExist();
    assertThat(manifest).doesNotExist();
  }

  /** The failed deletion closed the file, so the schema load that follows must not find it. */
  @Test
  void aRegisteredFileThatCannotBeDeletedLeavesTheFileManager(@TempDir final Path external) throws IOException {
    assumeTrue(Files.getFileStore(external).supportsFileAttributeView("posix"));
    final ComponentFile file = register(external, "Stuck_0");
    writeManifest(entry(file.getFilePath(), schemaChecksum()));
    Files.setPosixFilePermissions(external, PosixFilePermissions.fromString("r-xr-xr-x"));
    try {
      assumeFalse(Files.isWritable(external), "the superuser is refused nothing");

      assertThat(String.join("\n", recover())).contains(file.getFileName());

      assertThat(file.getOSFile()).exists();
      assertThat(manifest).exists();
      assertThat(fileManager().existsFile(file.getFileId())).isFalse();
      assertThat(fileManager().getPendingDrops()).containsExactly(file.getOSFile().toPath());
    } finally {
      Files.setPosixFilePermissions(external, PosixFilePermissions.fromString("rwxr-xr-x"));
    }
    assertThat(fileManager().deletePendingDrops()).isTrue();
    assertThat(file.getOSFile()).doesNotExist();
    recover();
    assertThat(manifest).doesNotExist();
  }

  /** Whether a file exists cannot be told in a directory that denies the search, which is not the same as gone. */
  @Test
  void aFileInADirectoryThatDeniesAccessStaysInTheManifest(@TempDir final Path external) throws IOException {
    assumeTrue(Files.getFileStore(external).supportsFileAttributeView("posix"));
    final ComponentFile file = register(external, "Denied_0");
    writeManifest(entry(file.getFilePath(), schemaChecksum()));
    Files.setPosixFilePermissions(external, PosixFilePermissions.fromString("---------"));
    try {
      assumeFalse(Files.isExecutable(external), "the superuser is refused nothing");

      final List<String> warnings = recover();

      assertThat(manifest).exists();
      assertThat(String.join("\n", warnings)).contains(file.getFileName());
    } finally {
      Files.setPosixFilePermissions(external, PosixFilePermissions.fromString("rwxr-xr-x"));
    }
    assertThat(file.getOSFile()).exists();
    assertThat(fileManager().deletePendingDrops()).isTrue();
    assertThat(file.getOSFile()).doesNotExist();
  }

  @Test
  void aRefusedFileInADirectoryThatDeniesAccessIsReported(@TempDir final Path outside) throws IOException {
    assumeTrue(Files.getFileStore(outside).supportsFileAttributeView("posix"));
    final Path file = Files.createFile(outside.resolve(DROPPED));
    writeManifest(entry(file.toString(), schemaChecksum()));
    Files.setPosixFilePermissions(outside, PosixFilePermissions.fromString("---------"));
    try {
      assumeFalse(Files.isExecutable(outside), "the superuser is refused nothing");

      final List<String> warnings = recover();

      assertThat(String.join("\n", warnings)).contains("Refusing", file.toString());
      assertThat(manifest).exists();
    } finally {
      Files.setPosixFilePermissions(outside, PosixFilePermissions.fromString("rwxr-xr-x"));
    }
    assertThat(file).exists();
  }

  /** Issue #15775: a manifest that is whole and is not one is not what a crash leaves, and the error has to say which file it is. */
  @Test
  void aManifestThatParsesAndIsNotOneFailsTheOpenNamingIt() throws IOException {
    final Path file = createFile(DROPPED);
    for (final String content : new String[] { "{\"version\":1}", "{\"version\":1,\"files\":[{\"schemaChecksums\":[]}]}",
        "{\"version\":1,\"files\":[{\"path\":\"" + DROPPED + "\"}]}",
        "{\"version\":1,\"files\":[{\"path\":\"a\\u0000b\",\"schemaChecksums\":[]}]}" }) {
      Files.writeString(manifest, content);

      assertThatThrownBy(() -> DroppedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_WRITE)).as(content)
          .isInstanceOf(IOException.class).hasMessageContaining(manifest.toString());

      assertThat(manifest).exists();
      assertThat(file).exists();
    }
    Files.delete(manifest);
  }

  /** Issue #15775: an external bucket path that is not mounted at this open holds its file out of reach, which is not gone. */
  @Test
  void aFileWhoseExternalDirectoryIsNotThereStaysInTheManifest(@TempDir final Path outside) throws IOException {
    final Path unmounted = outside.resolve("unmounted");
    final Path deletable = createFile(DROPPED);
    writeManifest(entry(DROPPED, schemaChecksum()), entry(unmounted.resolve(ALSO_DROPPED).toString(), schemaChecksum()));

    recover();

    assertThat(deletable).doesNotExist();
    final JSONObject kept = new JSONObject(Files.readString(manifest));
    assertThat(kept.getJSONArray("files").length()).isEqualTo(1);
    assertThat(kept.getJSONArray("files").getJSONObject(0).getString("path")).isEqualTo(unmounted.resolve(ALSO_DROPPED).toString());

    // The path is back, and the file is not in it
    Files.createDirectory(unmounted);
    assertThat(recover()).isEmpty();
    assertThat(manifest).doesNotExist();
  }

  @Test
  void theStagingFileOfAnInterruptedWriteIsRemovedAtOpen() throws IOException {
    database.close();
    final Path staging = Files.createFile(databasePath.resolve(DroppedFilesManifest.FILE_NAME + ".1234567890.tmp"));

    database = factory.open();

    assertThat(staging).doesNotExist();
  }

  private List<String> recover() {
    return WarningCapture.captureWarnings(() -> {
      try {
        DroppedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_WRITE);
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    });
  }

  private void writeManifest(final DroppedFilesManifest.Entry... entries) throws IOException {
    DroppedFilesManifest.write(databasePath, List.of(entries));
    assertThat(manifest).exists();
  }

  private static DroppedFilesManifest.Entry entry(final String path, final String... schemaChecksums) {
    return new DroppedFilesManifest.Entry(path, List.of(schemaChecksums));
  }

  private String schemaChecksum() throws IOException {
    return DroppedFilesManifest.checksumOf(Files.readAllBytes(databasePath.resolve(LocalSchema.SCHEMA_FILE_NAME)));
  }

  private Path createFile(final String name) throws IOException {
    return Files.createFile(databasePath.resolve(name));
  }

  private ComponentFile register(final Path directory, final String componentName) throws IOException {
    final int fileId = fileManager().newFileId();
    final Path path = directory.resolve(componentName + "." + fileId + ".65536.v1." + LocalBucket.BUCKET_EXT);
    return fileManager().getOrCreateFile(fileId, path.toString());
  }

  private FileManager fileManager() {
    return ((DatabaseInternal) database).getFileManager();
  }
}
