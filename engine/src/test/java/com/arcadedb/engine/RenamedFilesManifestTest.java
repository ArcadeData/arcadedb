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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.DatabaseMetadataException;
import com.arcadedb.log.WarningCapture;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * What an open does with the files a type rename moved before a crash, from the manifest the rename wrote (issue #15775).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class RenamedFilesManifestTest extends TestHelper {
  private static final String OLD           = "Old_shard_0.ts.sealed";
  private static final String NEW           = "Größe_shard_0.ts.sealed";
  private static final String OTHER_VERSION = DroppedFilesManifest.checksumOf("another schema".getBytes(StandardCharsets.UTF_8));

  private Path databasePath;
  private Path manifest;

  @BeforeEach
  void createSchema() {
    database.getSchema().createDocumentType("Kept");
    databasePath = Path.of(database.getDatabasePath()).toAbsolutePath().normalize();
    manifest = databasePath.resolve(RenamedFilesManifest.FILE_NAME);
  }

  @Test
  void theManifestIsWrittenInItsDocumentedFormat() throws IOException {
    RenamedFilesManifest.write(databasePath, "aa", List.of(new RenamedFilesManifest.Entry(OLD, NEW)));

    assertThat(new JSONObject(Files.readString(manifest)).toMap()).isEqualTo(new JSONObject(
        "{\"version\":1,\"schemaChecksum\":\"aa\",\"files\":[{\"from\":\"" + OLD + "\",\"to\":\"" + NEW + "\"}]}").toMap());

    RenamedFilesManifest.remove(databasePath);
    assertThat(manifest).doesNotExist();
    RenamedFilesManifest.remove(databasePath);
  }

  @Test
  void theManifestIsNodeLocal() {
    assertThat(NodeLocalFiles.isNodeLocalFileName(RenamedFilesManifest.FILE_NAME)).isTrue();
  }

  @Test
  void aMoveMadeUnderTheSchemaOnDiskIsUndone() throws IOException {
    final Path moved = createFile(NEW);
    final ComponentFile registered = register(databasePath, "Renamed_0");
    final String oldFileName = registered.getFileName().replace("Renamed_0", "Old_0");
    writeManifest(schemaChecksum(), entry(OLD, NEW), entry(oldFileName, registered.getFileName()));

    final List<String> warnings = recover();

    assertThat(moved).doesNotExist();
    assertThat(databasePath.resolve(OLD)).exists();
    assertThat(databasePath.resolve(oldFileName)).exists();
    // The file manager follows the file: the schema load that comes next finds it by the name the schema knows
    assertThat(fileManager().getFileByComponentName("Old_0")).isSameAs(registered);
    assertThat(fileManager().getFileByComponentName("Renamed_0")).isNull();
    assertThat(registered.getFileName()).isEqualTo(oldFileName);
    assertThat(manifest).doesNotExist();
    assertThat(String.join("\n", warnings)).contains("2 file(s)");

    fileManager().dropFile(registered.getFileId());
    Files.delete(databasePath.resolve(OLD));
  }

  /** The last entry is undone first: a file moved twice goes back through the name in between. */
  @Test
  void theMovesAreUndoneLastToFirst() throws IOException {
    final Path twice = createFile("C.ts.sealed");
    final Path ontoTheNameLeft = createFile("A.ts.sealed");
    Files.writeString(twice, "first");
    Files.writeString(ontoTheNameLeft, "second");
    writeManifest(schemaChecksum(), entry("A.ts.sealed", "B.ts.sealed"), entry("B.ts.sealed", "C.ts.sealed"),
        entry("D.ts.sealed", "A.ts.sealed"));

    recover();

    assertThat(databasePath.resolve("A.ts.sealed")).hasContent("first");
    assertThat(databasePath.resolve("D.ts.sealed")).hasContent("second");
    assertThat(databasePath.resolve("B.ts.sealed")).doesNotExist();
    assertThat(databasePath.resolve("C.ts.sealed")).doesNotExist();
    assertThat(manifest).doesNotExist();

    Files.delete(databasePath.resolve("A.ts.sealed"));
    Files.delete(databasePath.resolve("D.ts.sealed"));
  }

  /** Listed before it is made: the crash came first, or the rename moved the file back itself. */
  @Test
  void aMoveThatWasNotMadeIsLeftAlone() throws IOException {
    final Path notMoved = createFile(OLD);
    writeManifest(schemaChecksum(), entry(OLD, NEW), entry("Absent.ts.sealed", "AbsentToo.ts.sealed"));

    assertThat(recover()).isEmpty();

    assertThat(notMoved).exists();
    assertThat(databasePath.resolve(NEW)).doesNotExist();
    assertThat(manifest).doesNotExist();
    Files.delete(notMoved);
  }

  /** Nothing tells which of the two is the file of the type: neither is touched. */
  @Test
  void aFileUnderEachNameIsLeftAlone() throws IOException {
    final Path old = createFile(OLD);
    final Path renamed = createFile(NEW);
    Files.writeString(old, "old");
    Files.writeString(renamed, "new");
    writeManifest(schemaChecksum(), entry(OLD, NEW));

    recover();

    assertThat(old).hasContent("old");
    assertThat(renamed).hasContent("new");
    assertThat(manifest).doesNotExist();
    Files.delete(old);
    Files.delete(renamed);
  }

  /** The schema was saved after the moves and names the files as they are: the crash came before the manifest was removed. */
  @Test
  void anotherSchemaMovesNothingAndRemovesTheManifest() throws IOException {
    final Path moved = createFile(NEW);
    writeManifest(OTHER_VERSION, entry(OLD, NEW));

    assertThat(recover()).isEmpty();

    assertThat(moved).exists();
    assertThat(databasePath.resolve(OLD)).doesNotExist();
    assertThat(manifest).doesNotExist();
    Files.delete(moved);
  }

  @Test
  void aManifestCutShortIsRemovedAndMovesNothing() throws IOException {
    final Path moved = createFile(NEW);
    writeManifest(schemaChecksum(), entry(OLD, NEW));
    final byte[] whole = Files.readAllBytes(manifest);
    final int insideCharacter = new String(whole, StandardCharsets.ISO_8859_1).indexOf("Gr") + 3;
    assertThat(whole[insideCharacter - 1]).as("the first byte of a two-byte character").isEqualTo((byte) 0xC3);

    for (final int length : new int[] { 0, 1, insideCharacter, whole.length / 2, whole.length - 1 }) {
      Files.write(manifest, Arrays.copyOf(whole, length));

      final List<String> warnings = recover();

      assertThat(manifest).as("cut at %d", length).doesNotExist();
      assertThat(moved).as("cut at %d", length).exists();
      assertThat(warnings).as("cut at %d", length).anyMatch(w -> w.contains(RenamedFilesManifest.FILE_NAME));
    }
    Files.delete(moved);
  }

  @Test
  void aManifestThatParsesAndIsNotOneFailsTheOpenNamingIt(@TempDir final Path outside) throws IOException {
    final Path moved = createFile(NEW);
    final String checksum = schemaChecksum();
    for (final String content : new String[] { "{\"version\":2,\"files\":[]}", "{\"version\":1,\"schemaChecksum\":\"" + checksum + "\"}",
        "{\"version\":1,\"schemaChecksum\":\"" + checksum + "\",\"files\":[{\"from\":\"" + OLD + "\"}]}",
        "{\"version\":1,\"schemaChecksum\":\"" + checksum + "\",\"files\":[{\"from\":\"a\\u0000b\",\"to\":\"" + NEW + "\"}]}",
        // A rename never takes a file to another directory
        new JSONObject().put("version", 1).put("schemaChecksum", checksum).put("files",
            List.of(new JSONObject().put("from", outside.resolve(OLD).toString()).put("to", NEW))).toString() }) {
      Files.writeString(manifest, content);

      assertThatThrownBy(() -> RenamedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_WRITE)).as(content)
          .isInstanceOf(IOException.class).hasMessageContaining(manifest.toString());

      assertThat(manifest).exists();
      assertThat(moved).exists();
      assertThat(outside.resolve(OLD)).doesNotExist();
    }
    Files.delete(manifest);
    Files.delete(moved);
  }

  /** The file manager scans the external bucket path, so a file of the database out there is a registered one: any other is not its. */
  @Test
  void aFileOutsideTheDatabaseThatIsNotOneOfItsComponentsIsRefused(@TempDir final Path outside) throws IOException {
    final Path moved = Files.createFile(outside.resolve(NEW));
    writeManifest(schemaChecksum(), entry(outside.resolve(OLD).toString(), moved.toString()));

    assertThatThrownBy(() -> RenamedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_WRITE))
        .isInstanceOf(IOException.class).hasMessageContaining(manifest.toString()).hasMessageContaining(moved.toString());

    assertThat(moved).exists();
    assertThat(outside.resolve(OLD)).doesNotExist();
    assertThat(manifest).exists();
    Files.delete(manifest);
  }

  @Test
  void aFileInTheExternalBucketPathIsMovedBack(@TempDir final Path external) throws IOException {
    final ComponentFile registered = register(external, "Renamed_0");
    final Path oldPath = external.resolve(registered.getFileName().replace("Renamed_0", "Old_0"));
    writeManifest(schemaChecksum(), entry(oldPath.toString(), registered.getFilePath()));

    recover();

    assertThat(oldPath).exists();
    assertThat(fileManager().getFileByComponentName("Old_0")).isSameAs(registered);
    assertThat(manifest).doesNotExist();
    fileManager().dropFile(registered.getFileId());
  }

  @Test
  void readOnlyIsRefusedWhenAFileHasToMoveAndChangesNothingOtherwise() throws IOException {
    final Path notMoved = createFile(OLD);
    writeManifest(schemaChecksum(), entry(OLD, NEW));

    RenamedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_ONLY);

    assertThat(notMoved).exists();
    assertThat(manifest).exists();

    Files.move(notMoved, databasePath.resolve(NEW));
    assertThatThrownBy(() -> RenamedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_ONLY))
        .isInstanceOf(DatabaseMetadataException.class).hasMessageContaining("read only");

    assertThat(databasePath.resolve(NEW)).exists();
    assertThat(notMoved).doesNotExist();
    assertThat(manifest).exists();

    // Under another schema the moves are published, and a READ_ONLY open still removes nothing
    writeManifest(OTHER_VERSION, entry(OLD, NEW));
    RenamedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_ONLY);
    assertThat(manifest).exists();

    Files.delete(manifest);
    Files.delete(databasePath.resolve(NEW));
  }

  /** As after a crash between the moves and the removal of the manifest. */
  @Test
  void runTwiceIsHarmless() throws IOException {
    final Path moved = createFile(NEW);
    writeManifest(schemaChecksum(), entry(OLD, NEW));
    final byte[] content = Files.readAllBytes(manifest);

    recover();
    Files.write(manifest, content);
    assertThat(recover()).isEmpty();

    assertThat(moved).doesNotExist();
    assertThat(databasePath.resolve(OLD)).exists();
    assertThat(manifest).doesNotExist();
    Files.delete(databasePath.resolve(OLD));
  }

  /**
   * Two sealed files that swapped their names through a third: once they are back, the names alone say that the last move is still
   * to undo. A move that was undone leaves the manifest, so the open that starts over does not look at it again.
   */
  @Test
  void anOpenThatStartsOverDoesNotUndoAMoveTwice() throws IOException {
    Files.writeString(createFile("A.ts.sealed"), "of B");
    Files.writeString(createFile("B.ts.sealed"), "of A");
    writeManifest(schemaChecksum(), entry("A.ts.sealed", "T.ts.sealed"), entry("B.ts.sealed", "A.ts.sealed"),
        entry("T.ts.sealed", "B.ts.sealed"));

    // The open dies while it takes the second move it undid out of the manifest. The unit tests run without the sync the hook is on
    final int[] writes = new int[1];
    final boolean fileSync = GlobalConfiguration.FILE_SYNC.getValueAsBoolean();
    GlobalConfiguration.FILE_SYNC.setValue(true);
    FileUtils.TEST_FILE_SYNC_HOOK = path -> {
      if (path.equals(manifest) && ++writes[0] == 2)
        throw new UncheckedIOException(new IOException("No space left on device"));
    };
    try {
      assertThatThrownBy(() -> RenamedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_WRITE))
          .isInstanceOf(UncheckedIOException.class);
    } finally {
      FileUtils.TEST_FILE_SYNC_HOOK = null;
      GlobalConfiguration.FILE_SYNC.setValue(fileSync);
    }
    assertThat(new JSONObject(Files.readString(manifest)).getJSONArray("files").length()).isEqualTo(2);

    recover();

    assertThat(databasePath.resolve("A.ts.sealed")).hasContent("of A");
    assertThat(databasePath.resolve("B.ts.sealed")).hasContent("of B");
    assertThat(databasePath.resolve("T.ts.sealed")).doesNotExist();
    assertThat(manifest).doesNotExist();

    // And with every move undone, what is left of the manifest moves nothing
    writeManifest(schemaChecksum(), entry("A.ts.sealed", "T.ts.sealed"));
    assertThat(recover()).isEmpty();
    assertThat(databasePath.resolve("A.ts.sealed")).hasContent("of A");
    assertThat(databasePath.resolve("B.ts.sealed")).hasContent("of B");

    Files.delete(databasePath.resolve("A.ts.sealed"));
    Files.delete(databasePath.resolve("B.ts.sealed"));
  }

  /** An external bucket path that is not mounted now: its files are out of reach, not gone, and the manifest is what brings them back. */
  @Test
  void aDirectoryThatIsNotThereKeepsTheManifest(@TempDir final Path outside) throws IOException {
    final Path notMounted = outside.resolve("not-mounted");
    writeManifest(schemaChecksum(), entry(notMounted.resolve(OLD).toString(), notMounted.resolve(NEW).toString()));

    assertThatThrownBy(() -> RenamedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_WRITE))
        .isInstanceOf(IOException.class).hasMessageContaining(manifest.toString()).hasMessageContaining(OLD);

    assertThat(manifest).exists();
    Files.delete(manifest);
  }

  /**
   * A directory that cannot be forced to disk keeps the manifest: a move back in it is not known to survive a power loss. That holds
   * for a file an earlier open moved back too, which reads as one that never moved: the force is owed before the manifest goes.
   */
  @Test
  void aDirectoryThatCannotBeForcedKeepsTheManifest(@TempDir final Path external) throws IOException {
    assumeTrue(Files.getFileStore(external).supportsFileAttributeView("posix"));
    final ComponentFile registered = register(external, "Renamed_0");
    final Path oldPath = external.resolve(registered.getFileName().replace("Renamed_0", "Old_0"));
    writeManifest(schemaChecksum(), entry(oldPath.toString(), registered.getFilePath()));

    // Files can be moved in it, and it cannot be opened to be forced. The unit tests run without the sync
    final Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(external);
    Files.setPosixFilePermissions(external, PosixFilePermissions.fromString("-wx------"));
    final boolean fileSync = GlobalConfiguration.FILE_SYNC.getValueAsBoolean();
    GlobalConfiguration.FILE_SYNC.setValue(true);
    try {
      // Not for a user the permissions do not bind
      assumeTrue(!Files.isReadable(external) && !FileUtils.directoryForceSkipped());

      assertThatThrownBy(() -> RenamedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_WRITE))
          .isInstanceOf(IOException.class).hasMessageContaining(manifest.toString()).hasMessageContaining(external.toString());
      assertThat(manifest).exists();

      // What an open that moved the file back, and died on the force, leaves to the next one: an entry that reads as never made
      Files.move(Path.of(registered.getFilePath()), oldPath);
      assertThatThrownBy(() -> RenamedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_WRITE))
          .isInstanceOf(IOException.class).hasMessageContaining(manifest.toString());
      assertThat(manifest).exists();
      Files.move(oldPath, Path.of(registered.getFilePath()));
    } finally {
      GlobalConfiguration.FILE_SYNC.setValue(fileSync);
      Files.setPosixFilePermissions(external, permissions);
    }

    recover();

    assertThat(oldPath).exists();
    assertThat(manifest).doesNotExist();
    fileManager().dropFile(registered.getFileId());
  }

  /**
   * A replica that applied an entry renaming a type and creating one under the name it left, and died before the schema of the entry
   * was saved: the renamed file stays where it is, as two files of one component name fail the open. The leftover of a type dropped
   * earlier carries the name too, with a lower file id, and is no reason to leave the file.
   */
  @Test
  void aFileWhoseOldNameANewerFileTookIsLeftAlone() throws IOException {
    final ComponentFile leftover = register(databasePath, "Old_0");
    final ComponentFile renamed = register(databasePath, "Renamed_0");
    final String renamedFileName = renamed.getFileName();
    final String oldFileName = renamedFileName.replace("Renamed_0", "Old_0");
    writeManifest(schemaChecksum(), entry(oldFileName, renamedFileName));

    assertThat(String.join("\n", recover())).contains("1 file(s)");
    assertThat(renamed.getFileName()).isEqualTo(oldFileName);
    assertThat(fileManager().getFileByComponentName("Old_0")).isSameAs(renamed);

    final ComponentFile again = register(databasePath, "Renamed_0");
    final ComponentFile newer = register(databasePath, "Old_0");
    writeManifest(schemaChecksum(), entry(again.getFileName().replace("Renamed_0", "Old_0"), again.getFileName()));

    assertThat(String.join("\n", recover())).contains(newer.getFileName()).doesNotContain("file(s) back");
    assertThat(again.getComponentName()).isEqualTo("Renamed_0");
    assertThat(databasePath.resolve(again.getFileName())).exists();
    assertThat(manifest).doesNotExist();

    for (final ComponentFile file : List.of(leftover, renamed, again, newer))
      fileManager().dropFile(file.getFileId());
  }

  @Test
  void theStagingFileOfAnInterruptedWriteIsRemovedAtOpen() throws IOException {
    database.close();
    final Path staging = Files.createFile(databasePath.resolve(RenamedFilesManifest.FILE_NAME + ".1234567890.tmp"));

    database = factory.open();

    assertThat(staging).doesNotExist();
  }

  private List<String> recover() {
    return WarningCapture.captureWarnings(() -> {
      try {
        RenamedFilesManifest.recover((DatabaseInternal) database, ComponentFile.MODE.READ_WRITE);
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    });
  }

  private void writeManifest(final String schemaChecksum, final RenamedFilesManifest.Entry... entries) throws IOException {
    RenamedFilesManifest.write(databasePath, schemaChecksum, List.of(entries));
    assertThat(manifest).exists();
  }

  private static RenamedFilesManifest.Entry entry(final String from, final String to) {
    return new RenamedFilesManifest.Entry(from, to);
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
