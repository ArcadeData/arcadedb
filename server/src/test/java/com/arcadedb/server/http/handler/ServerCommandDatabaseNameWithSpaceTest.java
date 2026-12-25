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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15762: {@code create database} accepts a name with a space, and the server commands that take such a name
 * followed by a second argument cut it at the first space: {@code restore database}, {@code import database},
 * {@code restore backup} and {@code delete backup}. The command grammar has no quoting, so such a database could not be
 * restored, imported into, restored from its own backup, or have a backup deleted.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class ServerCommandDatabaseNameWithSpaceTest extends BaseGraphServerTest {
  private static final String   SOURCE    = "my db";
  private static final String   TYPE      = "Doc";
  private static final int      RECORDS   = 7;
  // Every database and backup folder a test can leave behind
  private static final String[] DATABASES = { SOURCE, "my", "my db restored", "my db from url", "my imported db", "amb", "amb x" };

  private final File importDirectory = new File("target/issue 15762 import");

  @Override
  protected boolean isCreateDatabases() {
    return false;
  }

  @AfterEach
  void cleanUp() {
    final ArcadeDBServer server = getServer(0);
    server.getConfiguration().setValue(GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS, false);

    final Path backupDirectory = new ServerControlPlane(server).resolveBackupDirectory();
    for (final String name : DATABASES) {
      try {
        if (server.existsDatabase(name))
          server.getDatabaseForOperator(name).getEmbedded().drop();
      } catch (final Exception ignore) {
        // best-effort
      }
      FileUtils.deleteRecursively(backupDirectory.resolve(name).toFile());
    }
    FileUtils.deleteRecursively(importDirectory);
  }

  @Test
  void theNameEndsWhereTheUrlBegins() {
    // ONE SPACE: NOTHING CHANGES
    assertThat(split("mydb https://host/backup.zip")).containsExactly("mydb", "https://host/backup.zip");
    assertThat(split("mydb   https://host/backup.zip")).containsExactly("mydb", "https://host/backup.zip");
    assertThat(split("mydb file:///backups/x.zip")).containsExactly("mydb", "file:///backups/x.zip");

    // A NAME WITH SPACES
    assertThat(split("my db https://host/backup.zip")).containsExactly("my db", "https://host/backup.zip");
    assertThat(split("my own db file:///backups/x.zip")).containsExactly("my own db", "file:///backups/x.zip");
    assertThat(split("my db /backups/x.zip")).containsExactly("my db", "/backups/x.zip");
    assertThat(split("my db C:\\backups\\x.zip")).containsExactly("my db", "C:\\backups\\x.zip");
    assertThat(split("my db classpath://x.zip")).containsExactly("my db", "classpath://x.zip");

    // A PATH WITH SPACES, WHICH THE SERVER ACCEPTS WHEN LOCAL URLS ARE ALLOWED: A SPLIT AT THE LAST SPACE WOULD BREAK IT
    assertThat(split("mydb file:///my backups/x y.zip")).containsExactly("mydb", "file:///my backups/x y.zip");
    assertThat(split("my db file:///my backups/x y.zip")).containsExactly("my db", "file:///my backups/x y.zip");
    assertThat(split("my db /my backups/x y.zip")).containsExactly("my db", "/my backups/x y.zip");

    // NO SEPARATOR AT ALL: THE LAST SPACE
    assertThat(split("my db backup.zip")).containsExactly("my db", "backup.zip");

    // A SEPARATOR IN THE NAME: THE FIRST SPACE, AS BEFORE, SO THAT THE NAME IS REFUSED AS A NAME
    assertThat(split("../evil https://host/backup.zip")).containsExactly("../evil", "https://host/backup.zip");
    assertThat(split("a/b c https://host/backup.zip")).containsExactly("a/b", "c https://host/backup.zip");

    // NOTHING TO SPLIT
    assertThat(PostServerCommandHandler.endOfNameBeforeUrl("mydb")).isEqualTo(-1);
    assertThat(PostServerCommandHandler.endOfNameBeforeUrl("")).isEqualTo(-1);
    assertThat(PostServerCommandHandler.endOfNameBeforeUrl("https://host/backup.zip")).isEqualTo(-1);
  }

  @Test
  void backupRestoreAndDeleteOfADatabaseWithASpace() throws Exception {
    createSource();

    final HttpResponse<String> trigger = postCommand("trigger backup " + SOURCE);
    assertThat(trigger.statusCode()).as(trigger.body()).isEqualTo(200);
    final String fileName = new JSONObject(trigger.body()).getString("fileName");
    // THE ARCHIVE IS NAMED AFTER THE DATABASE, SO THE FILE NAME HOLDS THE SAME SPACE: NO FIXED SPLIT POINT IS RIGHT
    assertThat(fileName).startsWith(SOURCE + "-backup-").endsWith(".zip");

    final HttpResponse<String> restore = postCommand("restore backup " + SOURCE + " " + fileName + " as my db restored");
    assertThat(restore.statusCode()).as(restore.body()).isEqualTo(200);
    assertThat(countRecords("my db restored")).isEqualTo(RECORDS);

    // AN ARCHIVE THAT IS NOT THERE IS REFUSED WITH THE MESSAGE OF THE SPLIT AT THE FIRST SPACE, AS BEFORE
    final HttpResponse<String> missing = postCommand("delete backup " + SOURCE + " missing.zip");
    assertThat(missing.statusCode()).isEqualTo(400);
    assertThat(missing.body()).contains("Backup file not found: db missing.zip");

    // A TRAVERSAL IS REFUSED AT EVERY SPLIT
    final HttpResponse<String> traversal = postCommand("delete backup " + SOURCE + " ../../evil.zip");
    assertThat(traversal.statusCode()).isEqualTo(400);
    final HttpResponse<String> traversalInName = postCommand("delete backup .. " + SOURCE + " " + fileName);
    assertThat(traversalInName.statusCode()).isEqualTo(400);

    final HttpResponse<String> delete = postCommand("delete backup " + SOURCE + " " + fileName);
    assertThat(delete.statusCode()).as(delete.body()).isEqualTo(200);

    final HttpResponse<String> list = postCommand("list backups " + SOURCE);
    assertThat(list.statusCode()).isEqualTo(200);
    assertThat(new JSONObject(list.body()).getJSONArray("backups").length()).isZero();
  }

  @Test
  void restoreDatabaseIntoANameWithASpace() throws Exception {
    createSource();

    final HttpResponse<String> trigger = postCommand("trigger backup " + SOURCE);
    assertThat(trigger.statusCode()).as(trigger.body()).isEqualTo(200);
    // THE ARCHIVE IS IN THE FOLDER OF ITS DATABASE: THE DIRECTORY OF THE URL HOLDS A SPACE, AND SO DOES THE FILE NAME
    final File archive = new ServerControlPlane(getServer(0)).resolveBackupFile(SOURCE,
        new JSONObject(trigger.body()).getString("fileName")).toFile();
    assertThat(archive.getParentFile().getName()).isEqualTo(SOURCE);

    // THE URL IS WHAT THE GUARD READS, NOT "db http://...": THE REFUSAL IS ABOUT THE HOST, NOT ABOUT A MALFORMED URL
    final HttpResponse<String> refused = postCommand("restore database my db from url http://127.0.0.1:9/backup.zip");
    assertThat(refused.statusCode()).isEqualTo(403);
    assertThat(refused.body()).contains("private, loopback or link-local");
    assertThat(getServer(0).existsDatabase("my db from url")).isFalse();
    assertThat(getServer(0).existsDatabase("my")).isFalse();

    getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS, true);

    final HttpResponse<String> restore = postCommand("restore database my db from url file://" + archive.getPath());
    assertThat(restore.statusCode()).as(restore.body()).isEqualTo(200);
    assertThat(getServer(0).existsDatabase("my")).isFalse();
    assertThat(countRecords("my db from url")).isEqualTo(RECORDS);

    // A NAME THAT IS NOT ONE IS STILL REFUSED AS A NAME
    final HttpResponse<String> traversal = postCommand("restore database ../evil file://" + archive.getPath());
    assertThat(traversal.statusCode()).isEqualTo(400);
    assertThat(traversal.body()).contains("invalid characters");
    final HttpResponse<String> dots = postCommand("restore database my ..db file://" + archive.getPath());
    assertThat(dots.statusCode()).isEqualTo(400);
    assertThat(dots.body()).contains("invalid characters");
    final HttpResponse<String> reserved = postCommand("restore database .arcadedb my db file://" + archive.getPath());
    assertThat(reserved.statusCode()).isEqualTo(400);
    assertThat(reserved.body()).contains("is reserved");
  }

  @Test
  void importDatabaseIntoANameWithASpace() throws Exception {
    importDirectory.mkdirs();
    final File source = new File(importDirectory, "rows.json").getAbsoluteFile();
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++)
      json.append(i > 0 ? "," : "").append("{\"k\":").append(i).append('}');
    Files.writeString(source.toPath(), json.append(']').toString(), StandardCharsets.UTF_8);

    getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS, true);

    final HttpResponse<String> imported = postCommand("import database my imported db file://" + source.getPath());
    assertThat(imported.statusCode()).as(imported.body()).isEqualTo(200);
    assertThat(getServer(0).existsDatabase("my")).isFalse();
    assertThat(getServer(0).getDatabaseForOperator("my imported db").countType("Document", true)).isEqualTo(RECORDS);
  }

  @Test
  void missingArgumentsStillAnswerTheUsage() throws Exception {
    for (final String command : new String[] { "restore database onlyname", "import database onlyname", "delete backup onlyname",
        "restore backup onlyname as target", "restore backup onlyname backup.zip" }) {
      final HttpResponse<String> response = postCommand(command);
      assertThat(response.statusCode()).as(command).isEqualTo(400);
      assertThat(response.body()).as(command).contains("Usage: " + command.substring(0, command.indexOf(" onlyname")));
    }
  }

  @Test
  void twoArchivesTheCommandCanNameAreRefusedAsAmbiguous() throws Exception {
    final Path backupDirectory = new ServerControlPlane(getServer(0)).resolveBackupDirectory();
    // "amb x y.zip" IS BOTH THE ARCHIVE "x y.zip" OF "amb" AND THE ARCHIVE "y.zip" OF "amb x"
    final Path first = Files.createDirectories(backupDirectory.resolve("amb")).resolve("x y.zip");
    final Path second = Files.createDirectories(backupDirectory.resolve("amb x")).resolve("y.zip");
    Files.writeString(first, "not an archive");
    Files.writeString(second, "not an archive");

    final HttpResponse<String> delete = postCommand("delete backup amb x y.zip");
    assertThat(delete.statusCode()).isEqualTo(400);
    assertThat(delete.body()).contains("Ambiguous").contains("'amb'").contains("'amb x'");
    assertThat(first).exists();
    assertThat(second).exists();

    final HttpResponse<String> restore = postCommand("restore backup amb x y.zip as my db restored");
    assertThat(restore.statusCode()).isEqualTo(400);
    assertThat(restore.body()).contains("Ambiguous");
    assertThat(getServer(0).existsDatabase("my db restored")).isFalse();

    // ONCE ONE OF THE TWO IS GONE THE COMMAND NAMES THE OTHER
    Files.delete(first);
    final HttpResponse<String> deleteSecond = postCommand("delete backup amb x y.zip");
    assertThat(deleteSecond.statusCode()).as(deleteSecond.body()).isEqualTo(200);
    assertThat(second).doesNotExist();
  }

  private static String[] split(final String args) {
    final int space = PostServerCommandHandler.endOfNameBeforeUrl(args);
    return new String[] { args.substring(0, space).trim(), args.substring(space + 1).trim() };
  }

  private void createSource() throws Exception {
    final HttpResponse<String> create = postCommand("create database " + SOURCE);
    assertThat(create.statusCode()).as(create.body()).isEqualTo(200);

    final Database database = getServer(0).getDatabaseForOperator(SOURCE);
    database.command("sql", "CREATE DOCUMENT TYPE " + TYPE);
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        database.newDocument(TYPE).set("k", i).save();
    });
  }

  private long countRecords(final String databaseName) {
    assertThat(getServer(0).existsDatabase(databaseName)).isTrue();
    return getServer(0).getDatabaseForOperator(databaseName).countType(TYPE, false);
  }

  private HttpResponse<String> postCommand(final String command) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .header("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString()))
        .build();
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
  }
}
