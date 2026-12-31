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
package com.arcadedb.e2e.readonly;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.DatabaseIsReadOnlyException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.ResultSet;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collection;
import java.util.HexFormat;
import java.util.stream.Stream;

/**
 * Runs INSIDE a container of the image under test, against the jars of that image: {@code <mode> <database path>}. It talks
 * to the test through standard output, one {@code OK <check>} or {@code FAIL <check>: <reason>} line per check.
 */
public class ReadOnlyProbe {
  static final String LONG_TYPE = "EvidenceCommunicationRecordRelationshipAnnotationArchive";

  private static final int PEOPLE   = 2_000;
  private static final int READINGS = 1_000;
  /** Not the default, so only the database's configuration.json can give it. */
  private static final int TX_RETRIES = 17;

  private static int failures = 0;

  private interface Check {
    void run() throws Exception;
  }

  public static void main(final String[] args) throws Exception {
    final String mode = args[0];
    final String path = args[1];

    // evidence for the test that what it asked to be read-only really is
    for (final String mount : Files.readAllLines(Path.of("/proc/mounts")))
      if (mount.contains(" / ") || mount.contains(" /data "))
        System.out.println("MOUNT " + mount);

    switch (mode) {
    case "create" -> check("create fixture", () -> create(path));
    case "check" -> verify(path);
    case "check-timeseries" -> verifyTimeSeries(path);
    case "hash" -> hash(Path.of(path));
    case "dirty" -> check("leave database.lck behind", () -> Files.createFile(Path.of(path, "database.lck")));
    case "dirty-check" -> check("unclean database refused", () -> expectRefusal(path));
    default -> throw new IllegalArgumentException("Unknown mode: " + mode);
    }

    System.exit(failures == 0 ? 0 : 1);
  }

  private static void create(final String path) {
    try (final DatabaseFactory factory = new DatabaseFactory(path); final Database db = factory.create()) {
      db.command("sql", "ALTER DATABASE `arcadedb.txRetries` " + TX_RETRIES);
      db.command("sql", "CREATE VERTEX TYPE Person");
      db.command("sql", "CREATE PROPERTY Person.id LONG");
      db.command("sql", "CREATE PROPERTY Person.grp INTEGER");
      db.command("sql", "CREATE PROPERTY Person.bio STRING");
      db.command("sql", "CREATE PROPERTY Person.embedding ARRAY_OF_FLOATS");
      db.command("sql", "CREATE INDEX ON Person (id) UNIQUE");
      db.command("sql", "CREATE INDEX ON Person (grp) NOTUNIQUE");
      db.command("sql", "CREATE INDEX ON Person (bio) FULL_TEXT");
      db.command("sql", "CREATE INDEX ON Person (embedding) LSM_VECTOR METADATA {dimensions: 4, similarity: 'COSINE'}");
      db.command("sql", "CREATE EDGE TYPE Knows");
      db.command("sql", "CREATE VERTEX TYPE " + LONG_TYPE);
      db.command("sql", "CREATE TIMESERIES TYPE Reading TIMESTAMP ts TAGS (sensor STRING) FIELDS (value DOUBLE)");

      db.transaction(() -> {
        MutableVertex previous = null;
        for (int i = 0; i < PEOPLE; i++) {
          final MutableVertex person = db.newVertex("Person").set("id", (long) i).set("grp", i % 10)
              .set("bio", i % 100 == 0 ? "alpha witness" : "ordinary person")
              .set("embedding", new float[] { 1, i % 7, i % 11, i % 13 }).save();
          if (previous != null)
            previous.newEdge("Knows", person);
          previous = person;
        }
        for (int i = 0; i < 100; i++)
          db.newVertex(LONG_TYPE).set("n", i).save();
      });

      db.transaction(() -> {
        for (int i = 0; i < READINGS; i++)
          db.command("sql", "INSERT INTO Reading SET ts = ?, sensor = ?, value = ?", 1_700_000_000_000L + i * 1_000L, "s" + i % 4,
              (double) i);
      });
    }
  }

  private static void verify(final String path) {
    try (final DatabaseFactory factory = new DatabaseFactory(path)) {
      try (final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
        check("settings of the database",
            () -> expect(db.getConfiguration().getValueAsInteger(GlobalConfiguration.TX_RETRIES), TX_RETRIES));
        check("count", () -> expect(count(db, "sql", "SELECT count(*) AS c FROM Person"), PEOPLE));
        check("long type name", () -> expect(count(db, "sql", "SELECT count(*) AS c FROM " + LONG_TYPE), 100));
        check("index lookup", () -> expect(rows(db, "sql", "SELECT FROM Person WHERE id = 1234"), 1));
        check("traversal",
            () -> expect(count(db, "opencypher", "MATCH (a:Person {id: 0})-[:Knows*3]->(b) RETURN b.id AS c"), 3));
        check("shortest path", () -> expect(
            count(db, "opencypher", "MATCH p = shortestPath((a:Person {id: 0})-[:Knows*]->(b:Person {id: 10})) RETURN length(p) AS c"),
            10));
        check("full-text", () -> expect(
            count(db, "sql", "SELECT count(*) AS c FROM Person WHERE SEARCH_INDEX('Person[bio]', 'alpha') = true"), 20));
        check("vector", () -> {
          try (final ResultSet result = db.query("sql", "SELECT vectorNeighbors('Person[embedding]', [1, 1, 1, 1], 5) AS n")) {
            expect(((Collection<?>) result.next().getProperty("n")).size(), 5);
          }
        });
        check("order by", () -> expect(rows(db, "sql", "SELECT FROM Person ORDER BY bio DESC, id"), PEOPLE));
        check("group by", () -> expect(rows(db, "sql", "SELECT grp, count(*) FROM Person GROUP BY grp"), 10));

        refused(db, "insert refused", "sql", "INSERT INTO Person SET id = -1");
        refused(db, "update refused", "sql", "UPDATE Person SET grp = 99 WHERE id = 1");
        refused(db, "delete refused", "sql", "DELETE FROM Person WHERE id = 1");
        refused(db, "cypher create refused", "opencypher", "CREATE (:Person {id: -2})");
        check("schema change refused", () -> expectReadOnly(() -> db.command("sql", "CREATE VERTEX TYPE Intruder")));
      }

      check("second open", () -> {
        try (final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
          expect(count(db, "sql", "SELECT count(*) AS c FROM Person"), PEOPLE);
        }
      });
    }
  }

  private static void verifyTimeSeries(final String path) {
    try (final DatabaseFactory factory = new DatabaseFactory(path);
        final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
      check("time series", () -> expect(count(db, "sql", "SELECT count(*) AS c FROM Reading"), READINGS));
    }
  }

  private static void expectRefusal(final String path) {
    try (final DatabaseFactory factory = new DatabaseFactory(path);
        final Database ignored = factory.open(ComponentFile.MODE.READ_ONLY)) {
      throw new AssertionError("an uncleanly closed database was opened");
    } catch (final RuntimeException e) {
      if (!String.valueOf(e.getMessage()).contains("needs recovery"))
        throw e;
    }
  }

  private static void refused(final Database db, final String name, final String language, final String command) {
    check(name, () -> expectReadOnly(() -> db.transaction(() -> db.command(language, command))));
  }

  private static void expectReadOnly(final Runnable write) {
    try {
      write.run();
    } catch (final RuntimeException e) {
      for (Throwable cause = e; cause != null; cause = cause.getCause())
        if (cause instanceof DatabaseIsReadOnlyException)
          return;
      throw e;
    }
    throw new AssertionError("the write was accepted");
  }

  private static long count(final Database db, final String language, final String query) {
    try (final ResultSet result = db.query(language, query)) {
      return ((Number) result.next().getProperty("c")).longValue();
    }
  }

  private static long rows(final Database db, final String language, final String query) {
    try (final ResultSet result = db.query(language, query)) {
      long rows = 0;
      for (; result.hasNext(); result.next())
        rows++;
      return rows;
    }
  }

  private static void expect(final long actual, final long expected) {
    if (actual != expected)
      throw new AssertionError("expected " + expected + " but got " + actual);
  }

  private static void check(final String name, final Check check) {
    try {
      check.run();
      System.out.println("OK " + name);
    } catch (final Exception | AssertionError e) {
      failures++;
      System.out.println("FAIL " + name + ": " + e);
      e.printStackTrace(System.out);
    }
  }

  private static void hash(final Path root) throws IOException {
    try (final Stream<Path> files = Files.walk(root)) {
      files.filter(Files::isRegularFile).sorted().forEach(file -> {
        try (final InputStream in = Files.newInputStream(file)) {
          final MessageDigest digest = MessageDigest.getInstance("SHA-256");
          new DigestInputStream(in, digest).transferTo(OutputStream.nullOutputStream());
          System.out.println("HASH " + HexFormat.of().formatHex(digest.digest()) + " " + root.relativize(file));
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        } catch (final NoSuchAlgorithmException e) {
          throw new IllegalStateException(e);
        }
      });
    }
  }
}
