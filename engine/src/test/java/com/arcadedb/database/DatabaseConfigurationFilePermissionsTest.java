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
package com.arcadedb.database;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * Issue #15541: {@code configuration.json} was always {@code 0600}, so another OS user opened a read-only database on default
 * settings. It is shared as the schema files are when every entry is known to hold no secret, and private otherwise.
 */
class DatabaseConfigurationFilePermissionsTest {
  private static final Set<PosixFilePermission> PRIVATE = PosixFilePermissions.fromString("rw-------");
  private static final String                   SECRET  = "secret15541";

  @TempDir
  Path tempDir;
  private final boolean fileSync = GlobalConfiguration.FILE_SYNC.getValueAsBoolean();

  @BeforeEach
  void assumePosix() {
    assumeThat(FileSystems.getDefault().supportedFileAttributeViews()).contains("posix");
  }

  @AfterEach
  void removeHook() {
    FileUtils.TEST_FILE_SYNC_HOOK = null;
    GlobalConfiguration.FILE_SYNC.setValue(fileSync);
  }

  @Test
  void aNewFileWithoutSecretsGetsTheSamePermissionsAsAnyOtherNewFile() throws IOException {
    assertThat(permissions(create("empty", null, null))).isEqualTo(normalCreatePermissions());
    assertThat(permissions(create("tuned", GlobalConfiguration.TX_RETRIES.getKey(), 7))).isEqualTo(normalCreatePermissions());
  }

  /** Hidden, holding credentials without being hidden, of another scope, and declared by nothing: none is known to be harmless. */
  @ParameterizedTest
  @CsvSource({ "arcadedb.server.rootPassword", "arcadedb.SSL.keystorePASSWORD", "arcadedb.server.defaultDatabases",
      "arcadedb.serverMetrics.otlp.endpoint", "arcadedb.myPlugin.apiKey", "myPluginApiKey" })
  void aNewFileWithAnEntryNotKnownToBeHarmlessIsPrivate(final String key) throws IOException {
    final Path file = create("db", key, SECRET);

    assertThat(Files.readString(file)).contains(SECRET);
    assertThat(permissions(file)).isEqualTo(PRIVATE);
  }

  @Test
  void aSharedFileIsNarrowedBeforeASecretIsWrittenToIt() throws IOException {
    final Path file = create("db", null, null);
    Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-rw-rw-"));

    try (final DatabaseFactory factory = new DatabaseFactory(file.getParent().toString());
        final LocalDatabase database = (LocalDatabase) factory.open();
        // Whoever opened the shared file before the change must not read the secret through it
        final InputStream openedBefore = Files.newInputStream(file)) {
      final List<String> readableByOthers = recordFilesHoldingTheSecretThatOthersCanRead(file);

      database.getConfiguration().setValue("arcadedb.myPlugin.apiKey", SECRET);
      database.saveConfiguration();

      assertThat(readableByOthers).containsExactly("checked");
      assertThat(new String(openedBefore.readAllBytes(), StandardCharsets.UTF_8)).doesNotContain(SECRET);
    }
    assertThat(Files.readString(file)).contains(SECRET);
    assertThat(permissions(file)).isEqualTo(PRIVATE);
  }

  /** What an older peer accepted is applied, not refused, and written as privately as if it had been set here. */
  @Test
  void aReplicatedSettingOfAnotherScopeIsAppliedAndNarrowsTheFile() throws IOException {
    final Path file = create("db", null, null);
    final String changes = new JSONObject().put("configuration", new JSONObject().put("ssl.keyStorePassword", SECRET)).toString();

    try (final DatabaseFactory factory = new DatabaseFactory(file.getParent().toString());
        final LocalDatabase database = (LocalDatabase) factory.open()) {
      final List<String> readableByOthers = recordFilesHoldingTheSecretThatOthersCanRead(file);
      database.applyConfigurationChanges(changes);

      assertThat(readableByOthers).containsExactly("checked");
      assertThat(database.getConfiguration().getValueAsString(GlobalConfiguration.NETWORK_SSL_KEYSTORE_PASSWORD)).isEqualTo(SECRET);
      assertThat(permissions(file)).isEqualTo(PRIVATE);

      Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-r--r--"));
      database.writeConfigurationChanges(changes);
      assertThat(permissions(file)).isEqualTo(PRIVATE);
    }
  }

  /** A mode chosen before, by an older version, by an operator or because of a secret since removed, is not widened. */
  @Test
  void anExistingFileKeepsItsPermissionsWhenItHoldsNoSecret() throws IOException {
    final Path file = create("db", null, null);
    try (final DatabaseFactory factory = new DatabaseFactory(file.getParent().toString());
        final LocalDatabase database = (LocalDatabase) factory.open()) {
      int retries = 5;
      for (final String mode : new String[] { "rw-------", "rw-r-----", "rw-rw-r--" }) {
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString(mode));
        database.getConfiguration().setValue(GlobalConfiguration.TX_RETRIES, ++retries);
        database.saveConfiguration();
        assertThat(PosixFilePermissions.toString(permissions(file))).isEqualTo(mode);
      }

      database.getConfiguration().setValue("arcadedb.myPlugin.apiKey", SECRET);
      database.saveConfiguration();
      database.getConfiguration().setValue("arcadedb.myPlugin.apiKey", null);
      database.saveConfiguration();
      assertThat(Files.readString(file)).doesNotContain(SECRET);
      assertThat(permissions(file)).isEqualTo(PRIVATE);
    }
  }

  @Test
  void aReadOnlyOpenAppliesTheSettingsOfTheSharedFile() throws IOException {
    final Path file = create("db", GlobalConfiguration.TX_RETRIES.getKey(), 7);
    try (final DatabaseFactory factory = new DatabaseFactory(file.getParent().toString());
        final Database database = factory.open(ComponentFile.MODE.READ_ONLY)) {
      assertThat(database.getConfiguration().getValueAsInteger(GlobalConfiguration.TX_RETRIES)).isEqualTo(7);
    }
  }

  /** What an archive holds is known only once it is extracted, so the file starts private and is shared afterwards. */
  @Test
  void anExtractedFileIsPrivateUntilItsContentIsKnown() throws IOException {
    final Path file = Files.createFile(tempDir.resolve(LocalDatabase.CONFIGURATION_FILE_NAME));
    DatabaseConfigurationFile.createForExtraction(file.toFile());
    assertThat(permissions(file)).isEqualTo(PRIVATE);

    // A document that cannot be judged is not shared: cut short, with a member no version writes, or with text the parser drops
    for (final String content : new String[] { "", "{\"configuration\":{\"txRetries\"", "{\"configuration\":\"x\"}",
        "{\"configuration\":{},\"other\":\"x\"}",
        "{\"configuration\":{\"ssl.keyStorePassword\":\"s\"},\"configuration\":{\"txRetries\":7}}",
        "{\"configuration\":{\"txRetries\":\"s\",\"txRetries\":7}}", "{\"configuration\":{/* s */\"txRetries\":7}}",
        "{\"configuration\":{\"txRetries\":7}} s" }) {
      Files.writeString(file, content);
      DatabaseConfigurationFile.shareExtractedFile(file.toFile());
      assertThat(permissions(file)).as(content).isEqualTo(PRIVATE);
    }

    // What a database writes is shared, whatever the types of its values and the characters in them
    final ContextConfiguration settings = new ContextConfiguration();
    settings.setValue(GlobalConfiguration.TX_RETRIES, 7);
    settings.setValue(GlobalConfiguration.TX_WAL, false);
    settings.setValue(GlobalConfiguration.DATE_FORMAT, "dd/MM/yyyy '\u00e8 <\u2028>'");
    settings.setValue(GlobalConfiguration.DATE_IMPLEMENTATION, LocalDate.class);
    Files.writeString(file, settings.toJSON());
    DatabaseConfigurationFile.shareExtractedFile(file.toFile());
    assertThat(permissions(file)).isEqualTo(normalCreatePermissions());
    assertThat(Files.readString(file)).isEqualTo(settings.toJSON());
  }

  /**
   * Looks at the directory at the moment a write of the configuration has its content on disk and has not replaced the file
   * yet: the staging file is the one that must not be readable. "checked" proves the write was seen.
   */
  private static List<String> recordFilesHoldingTheSecretThatOthersCanRead(final Path file) {
    final List<String> found = new ArrayList<>();
    // The hook is called where the fsync is, which the unit tests turn off
    GlobalConfiguration.FILE_SYNC.setValue(true);
    FileUtils.TEST_FILE_SYNC_HOOK = published -> {
      if (!published.getFileName().equals(file.getFileName()))
        return;
      try (final Stream<Path> files = Files.list(file.getParent())) {
        for (final Path candidate : files.filter(f -> f.getFileName().toString().startsWith("configuration.json")).toList())
          if (Files.readString(candidate).contains(SECRET))
            found.add(permissions(candidate).equals(PRIVATE) ? "checked" : candidate + " " + permissions(candidate));
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    };
    return found;
  }

  private Path create(final String name, final String key, final Object value) {
    final Path path = tempDir.resolve(name);
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString())) {
      if (key != null)
        factory.getContextConfiguration().setValue(key, value);
      factory.create().close();
    }
    return path.resolve(LocalDatabase.CONFIGURATION_FILE_NAME);
  }

  private Set<PosixFilePermission> normalCreatePermissions() throws IOException {
    final Path reference = tempDir.resolve("reference");
    Files.deleteIfExists(reference);
    return permissions(Files.createFile(reference));
  }

  private static Set<PosixFilePermission> permissions(final Path file) throws IOException {
    return Files.getPosixFilePermissions(file);
  }
}
