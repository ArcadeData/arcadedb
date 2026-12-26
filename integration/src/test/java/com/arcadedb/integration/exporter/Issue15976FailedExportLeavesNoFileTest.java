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
package com.arcadedb.integration.exporter;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.integration.exporter.format.AbstractExporterFormat;
import com.arcadedb.integration.exporter.format.JsonlExporterFormat;
import com.arcadedb.integration.importer.ConsoleLogger;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15976: a failed {@code EXPORT DATABASE} (for example a user with {@code backupDatabase} but no
 * {@code readRecord} on a type) left the half-written archive in {@code exports/} under the requested name, so
 * the next export to that name was refused as "already exists" - and with {@code overwrite = true} the failure
 * had already truncated the previous good export. A failed export must leave no file at the target, must not
 * touch a previous export, and the next export to the same name must work.
 */
class Issue15976FailedExportLeavesNoFileTest {
  private static final String DATABASE_PATH = "target/databases/Issue15976FailedExportLeavesNoFileTest";

  private String   exportName;
  private File     exportFile;
  private Database database;

  @BeforeEach
  void setUp() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    exportName = "issue15976-" + UUID.randomUUID() + ".jsonl.tgz";
    exportFile = new File("exports", exportName);
    // WITH A SECURITY MANAGER: WITHOUT ONE NO USER IS EVER ASKED FOR readRecord, AND THE FAILURE BELOW CANNOT HAPPEN
    database = new DatabaseFactory(DATABASE_PATH).setSecurity(db -> {
    }).create();
  }

  @AfterEach
  void tearDown() {
    if (database != null && database.isOpen()) {
      unbindCurrentUser();
      database.drop();
    }
    deleteLeftovers();
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    TestHelper.checkActiveDatabases();
  }

  @Test
  void failedExportLeavesNoFileAndNoTempOrLockBehind() throws IOException {
    createPeople("Ann", "Bob");

    bindUserWithNoRights();
    assertThatThrownBy(() -> newExporter().exportDatabase()).isInstanceOf(ExportException.class);
    unbindCurrentUser();

    assertThat(exportFile.exists()).as("the half-written archive under the requested name").isFalse();
    assertThat(leftovers()).as("temp and lock files of the failed export").isEmpty();

    // THE SAME NAME WORKS AGAIN: THE FAILURE MUST NOT BLOCK THE NEXT EXPORT
    newExporter().exportDatabase();
    assertThat(exportedContent()).contains("Ann").contains("Bob");
  }

  @Test
  void failedOverwriteKeepsThePreviousExportUntouched() throws IOException {
    createPeople("Ann", "Bob", "Cid");
    newExporter().exportDatabase();
    final byte[] firstExport = Files.readAllBytes(exportFile.toPath());
    assertThat(firstExport).isNotEmpty();

    createPeople("Dee");

    bindUserWithNoRights();
    assertThatThrownBy(() -> newExporter().exportDatabase()).isInstanceOf(ExportException.class);
    unbindCurrentUser();

    assertThat(Files.readAllBytes(exportFile.toPath())).as("the previous export after a failed overwrite").isEqualTo(firstExport);
    assertThat(leftovers()).as("temp and lock files of the failed export").isEmpty();

    // AND A SUCCESSFUL OVERWRITE STILL REPLACES IT
    newExporter().exportDatabase();
    assertThat(exportedContent()).contains("Cid").contains("Dee");
  }

  /**
   * The staged temporary must not publish owner-only permissions: {@code Files.createTempFile} would make every
   * export {@code 0600} on POSIX, whatever the umask, and a rename would publish exactly that. A new export gets
   * the permissions a plain file creation in the same directory gets, and an overwrite keeps the permissions the
   * previous export already had - truncating in place never changed them (issue #15976 review).
   */
  @Test
  void exportedFileKeepsCreationPermissionsAndOverwriteKeepsExistingOnes() throws IOException {
    Assumptions.assumeTrue(Files.getFileAttributeView(Path.of("."), PosixFileAttributeView.class) != null);

    createPeople("Ann");

    // WHAT A PLAIN FILE CREATION IN THIS DIRECTORY GETS: THE UMASK-DERIVED PERMISSIONS OF THE OLD DIRECT WRITE
    // (THE DIRECTORY FIRST: ON A CLEAN CHECKOUT RUNNING ONLY THIS TEST, exports/ DOES NOT EXIST YET)
    Files.createDirectories(exportFile.getParentFile().toPath());
    final File probe = Files.createFile(exportFile.getParentFile().toPath().resolve(".issue15976-permissions-probe")).toFile();
    final Set<PosixFilePermission> creationPermissions = Files.getPosixFilePermissions(probe.toPath());
    probe.delete();

    newExporter().exportDatabase();
    assertThat(Files.getPosixFilePermissions(exportFile.toPath())).as("permissions of a new export").isEqualTo(creationPermissions);

    final Set<PosixFilePermission> restricted = EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE,
        PosixFilePermission.GROUP_READ);
    Files.setPosixFilePermissions(exportFile.toPath(), restricted);
    newExporter().exportDatabase();
    assertThat(Files.getPosixFilePermissions(exportFile.toPath())).as("permissions of an overwritten export").isEqualTo(restricted);
  }

  /**
   * A failure that is an {@link Error} rather than an {@link Exception} - an {@link OutOfMemoryError} half way through a large
   * export, for example - must run the same cleanup as any other failure: a {@code catch (Exception)} never sees it, so the
   * {@code .exporting} lock and the staged temp stayed behind and blocked the next export to the same name, and
   * {@code exportedVertices} was never cleared. The GraphML and GraphSON exporters already clean up from a {@code finally};
   * the JSONL one does too now (issue #15976 review).
   */
  @Test
  void errorDuringExportLeavesNoLockNoTempAndClearsExportedVertices() throws Exception {
    createVertexPeople("Ann", "Bob");

    final ExporterSettings settings = new ExporterSettings();
    settings.file = "exports/" + exportName;
    settings.overwriteFile = true;
    final FailingWithErrorExporter failing = new FailingWithErrorExporter((DatabaseInternal) database, settings,
        new ExporterContext(), new ConsoleLogger(0));

    assertThatThrownBy(failing::exportDatabase).as("the injected Error").isInstanceOf(OutOfMemoryError.class);

    assertThat(exportFile.exists()).as("the half-written archive under the requested name").isFalse();
    assertThat(leftovers()).as("temp and lock files of the failed export").isEmpty();
    final Field exportedVertices = JsonlExporterFormat.class.getDeclaredField("exportedVertices");
    exportedVertices.setAccessible(true);
    assertThat(exportedVertices.get(failing)).as("exportedVertices after an Error").isNull();

    // THE SAME NAME WORKS AGAIN: THE LEFTOVER LOCK MUST NOT BLOCK THE NEXT EXPORT
    newExporter().exportDatabase();
    assertThat(exportedContent()).contains("Ann").contains("Bob");
  }

  /**
   * A skipped record makes the export incomplete, and {@link Exporter} reports that only after
   * {@code exportDatabase} returns (issue #6471). Publishing first would replace the previous good export with
   * the incomplete one before that report, so an overwrite of an existing target must not commit a temp with
   * skipped records; the temp is deleted and the previous export stays. The error is still Exporter's to
   * raise, and says that the file under that name is the previous export, not an incomplete one.
   */
  @Test
  void skippedRecordOverwriteKeepsThePreviousExport() throws Exception {
    createVertexPeople("Ann", "Bob");
    newExporter().exportDatabase();
    final byte[] firstExport = Files.readAllBytes(exportFile.toPath());
    assertThat(firstExport).isNotEmpty();

    assertThatThrownBy(() -> newExporterSkippingBob().exportDatabase()).isInstanceOf(ExportException.class)
        .hasMessageContaining("1 record(s) skipped").hasMessageContaining("was not published")
        .hasMessageContaining("previous export was kept").hasMessageNotContaining("the exported file is incomplete");

    assertThat(Files.readAllBytes(exportFile.toPath())).as("the previous export after an overwrite with a skipped record")
        .isEqualTo(firstExport);
    assertThat(leftovers()).as("temp and lock files after the refused commit").isEmpty();
  }

  /**
   * The other half of #6471: with no previous export to protect, a temp with skipped records is still published
   * as the best-effort archive, and Exporter then reports the gap.
   */
  @Test
  void skippedRecordFreshTargetStillPublishesTheBestEffortArchive() throws Exception {
    createVertexPeople("Ann", "Bob");

    assertThatThrownBy(() -> newExporterSkippingBob().exportDatabase()).isInstanceOf(ExportException.class)
        .hasMessageContaining("1 record(s) skipped").hasMessageContaining("the exported file is incomplete");

    assertThat(exportFile.exists()).as("the best-effort archive of a fresh export with a skipped record").isTrue();
    assertThat(exportedContent()).contains("Ann").doesNotContain("Bob");
    assertThat(leftovers()).as("temp and lock files after publishing").isEmpty();
  }

  /** The whole {@link Exporter}, not the format alone: the error a user sees for a skipped record is raised there. */
  private Exporter newExporterSkippingBob() {
    final Exporter exporter = new Exporter(database, "exports/" + exportName) {
      @Override
      protected AbstractExporterFormat createFormatImplementation() {
        return new SkippingBobExporter(database, settings, context, logger);
      }
    };
    exporter.setOverwrite(true);
    return exporter;
  }

  /**
   * A JSONL exporter that fails to serialize one named vertex: the per-record catch counts it as skipped
   * (issue #6471) and the walk continues with the rest, which is the incomplete-but-completed export the
   * skipped-records tests above need.
   */
  private static class SkippingBobExporter extends JsonlExporterFormat {
    SkippingBobExporter(final DatabaseInternal database, final ExporterSettings settings, final ExporterContext context,
        final ConsoleLogger logger) {
      super(database, settings, context, logger);
    }

    @Override
    protected void writeJsonLine(final String type, final JSONObject json) throws IOException {
      if ("v".equals(type) && json.toString().contains("Bob"))
        throw new IOException("injected serialization failure for Bob (issue #15976 test)");
      super.writeJsonLine(type, json);
    }
  }

  /**
   * A JSONL exporter that fails with an {@link Error} on the first vertex line: by then the temp file exists, the claim is
   * held, the writer is open and {@code exportedVertices} has been allocated, which is exactly the state a cleanup that
   * only catches {@link Exception} leaves behind.
   */
  private static class FailingWithErrorExporter extends JsonlExporterFormat {
    FailingWithErrorExporter(final DatabaseInternal database, final ExporterSettings settings, final ExporterContext context,
        final ConsoleLogger logger) {
      super(database, settings, context, logger);
    }

    @Override
    protected void writeJsonLine(final String type, final JSONObject json) throws IOException {
      if ("v".equals(type))
        throw new OutOfMemoryError("injected failure during export (issue #15976 test)");
      super.writeJsonLine(type, json);
    }
  }

  private void createVertexPeople(final String... names) {
    if (!database.getSchema().existsType("Person"))
      database.getSchema().createVertexType("Person");
    database.transaction(() -> {
      for (final String name : names)
        database.newVertex("Person").set("name", name).save();
    });
  }

  private Exporter newExporter() {
    final Exporter exporter = new Exporter(database, "exports/" + exportName);
    exporter.setFormat("jsonl");
    exporter.setOverwrite(true);
    return exporter;
  }

  private void createPeople(final String... names) {
    if (!database.getSchema().existsType("Person"))
      database.getSchema().createDocumentType("Person");
    database.transaction(() -> {
      for (final String name : names)
        database.newDocument("Person").set("name", name).save();
    });
  }

  private String exportedContent() throws IOException {
    try (final InputStream in = new GZIPInputStream(new FileInputStream(exportFile))) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  private List<String> leftovers() {
    final File[] files = exportFile.getParentFile().listFiles();
    if (files == null)
      return List.of();
    // The staged temp files carry a short fixed prefix, not the target name; the lock carries the target name.
    return Arrays.stream(files).map(File::getName)
        .filter(name -> name.startsWith(".arcadedb-export-") || (name.startsWith(exportName) && !name.equals(exportName))).sorted()
        .toList();
  }

  private void deleteLeftovers() {
    exportFile.delete();
    for (final String name : leftovers())
      new File(exportFile.getParentFile(), name).delete();
  }

  private void bindUserWithNoRights() {
    final SecurityDatabaseUser user = new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "reader";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return false;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return false;
      }

      @Override
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return false;
      }

      @Override
      public long getResultSetLimit() {
        return -1;
      }

      @Override
      public long getReadTimeout() {
        return -1;
      }
    };
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user);
  }

  private void unbindCurrentUser() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
  }
}
