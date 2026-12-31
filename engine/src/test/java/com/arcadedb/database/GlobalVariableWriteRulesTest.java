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

import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Writing a global variable asks for createRecord or updateRecord on at least one type of the database, reading asks nothing, and
 * the variables of one database hold a bounded share of the heap.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GlobalVariableWriteRulesTest {
  private static final String PATH  = "target/databases/GlobalVariableWriteRulesTest";
  private static final int    CHARS = 1024 * 1024;

  private DatabaseFactory  factory;
  private DatabaseInternal database;

  @BeforeEach
  void setUp() {
    // grants are only asked with a security manager
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = (DatabaseInternal) factory.create();
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "SET GLOBAL shared = 'original'");
  }

  @AfterEach
  void tearDown() {
    bindUser(null);
    database.drop();
    factory.close();
  }

  @Test
  void setGlobalNeedsAWriteGrantOnSomeType() {
    bindUser(new User(Map.of("Doc", List.of(SecurityDatabaseUser.ACCESS.READ_RECORD, SecurityDatabaseUser.ACCESS.DELETE_RECORD))));

    assertThatThrownBy(() -> database.command("sql", "SET GLOBAL shared = 'changed'")).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> database.command("sql", "SET GLOBAL shared = NULL")).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> database.command("sql", "SET GLOBAL other = 1")).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> database.command("sqlscript", "LET $a = 1; SET GLOBAL other = $a;")).isInstanceOf(
        SecurityException.class);
    assertThatThrownBy(() -> database.setGlobalVariable("shared", "changed")).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> database.setGlobalVariableIfAbsent("other", 1)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> database.setGlobalVariableIfPresent("shared", 1)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> database.computeGlobalVariable("shared", current -> 1)).isInstanceOf(SecurityException.class);

    final ConcurrentMap<String, Object> store = database.getGlobalVariableStore();
    assertThatThrownBy(() -> store.put("shared", 1)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> store.putIfAbsent("other", 1)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> store.remove("shared")).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> store.computeIfPresent("shared", (key, current) -> 1)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(store::clear).isInstanceOf(SecurityException.class);

    // reading stays open
    assertThat(database.getGlobalVariables()).hasSize(1);
    try (final ResultSet rs = database.query("sql", "SELECT $shared AS shared")) {
      assertThat(rs.next().<String>getProperty("shared")).isEqualTo("original");
    }
  }

  @Test
  void createOrUpdateOnOneTypeIsEnough() {
    database.command("sql", "CREATE DOCUMENT TYPE Locked");
    for (final SecurityDatabaseUser.ACCESS grant : List.of(SecurityDatabaseUser.ACCESS.CREATE_RECORD,
        SecurityDatabaseUser.ACCESS.UPDATE_RECORD)) {
      bindUser(new User(Map.of("Doc", List.of(grant))));

      database.command("sql", "SET GLOBAL own = 'x'");
      assertThat(database.getGlobalVariable("own")).isEqualTo("x");
      database.command("sql", "SET GLOBAL own = NULL");
      assertThat(database.getGlobalVariable("own")).isNull();
    }
  }

  @Test
  void inADatabaseWithNoTypeTheDefaultTypeGrantAnswers() {
    database.command("sql", "DROP TYPE Doc");

    bindUser(new User(Map.of("*", List.of(SecurityDatabaseUser.ACCESS.READ_RECORD))));
    assertThatThrownBy(() -> database.command("sql", "SET GLOBAL own = 1")).isInstanceOf(SecurityException.class);

    bindUser(new User(Map.of("*", List.of(SecurityDatabaseUser.ACCESS.CREATE_RECORD))));
    database.command("sql", "SET GLOBAL own = 1");
    assertThat(database.getGlobalVariable("own")).isEqualTo(1);
  }

  @Test
  void theVariablesOfADatabaseHoldABoundedShareOfTheHeap() {
    // one string under many names: each name is charged for it, the heap holds it once
    final String large = "a".repeat(CHARS);
    final int accepted = fill(() -> large);

    assertThatThrownBy(() -> database.setGlobalVariable("one_more", large)).isInstanceOf(
        HeapLimitExceededException.class);
    assertThat(database.getGlobalVariable("one_more")).isNull();
    assertThat(database.getGlobalVariable("shared")).isEqualTo("original");
    assertThatThrownBy(() -> database.command("sql", "SET GLOBAL one_more = $v0")).isInstanceOf(HeapLimitExceededException.class);

    // a value that takes no more than the one it replaces, a smaller one and a removal are accepted
    database.setGlobalVariable("v0", large);
    database.setGlobalVariable("v0", "small");
    database.setGlobalVariable("v1", null);
    database.setGlobalVariable("one_more", large);
    assertThat(database.getGlobalVariables()).hasSize(accepted + 1);
  }

  @Test
  void aValueOfAnyKindIsMeasuredAndKept() {
    final String text = "a".repeat(100_000);
    final JSONObject json = new JSONObject().put("text", text);
    final MutableDocument document = database.newDocument("Doc").set("text", text);
    for (final Object value : new Object[] { text, json, document, new long[100_000], List.of(text, json, document), Map.of("k", text) }) {
      database.setGlobalVariable("any", value);
      assertThat(database.getGlobalVariable("any")).isNotNull();
    }
  }

  @Test
  void everyElementOfACollectionCounts() {
    final String large = "a".repeat(CHARS);
    // the large element sits after many small ones, several levels down
    fill(() -> {
      final List<Object> list = new ArrayList<>();
      for (int i = 0; i < 100; i++)
        list.add(i);
      list.add(Map.of("a", List.of(List.of(List.of(List.of(List.of(large)))))));
      return list;
    });
  }

  @Test
  void theNamesOfAJSONObjectCount() {
    final JSONObject json = new JSONObject().put("a", new JSONArray().put(new JSONObject().put("n".repeat(CHARS), 1)));
    fill(() -> json);
  }

  @Test
  void aLongChainOfResultsIsMeasuredOrRefused() {
    Object chain = "end";
    for (int i = 0; i < 200_000; i++)
      chain = new ResultInternal(chain);
    final Object value = chain;
    try {
      database.setGlobalVariable("chain", value);
    } catch (final HeapLimitExceededException e) {
      assertThat(database.getGlobalVariable("chain")).isNull();
    }
  }

  @Test
  void aLazyUnionCountsWhatItHolds() {
    database.setGlobalVariable("big", List.of("a".repeat(CHARS)));
    int accepted = 0;
    boolean refused = false;
    while (!refused && accepted < maxNames())
      try {
        database.command("sql", "SET GLOBAL u" + accepted + " = unionall($big, $big)");
        accepted++;
      } catch (final HeapLimitExceededException e) {
        refused = true;
      }
    assertThat(refused).isTrue();
  }

  /** Stores {@code value} under new names until it is refused, and answers how many were accepted. */
  private int fill(final Supplier<Object> value) {
    int accepted = 0;
    while (accepted < maxNames())
      try {
        database.setGlobalVariable("v" + accepted, value.get());
        accepted++;
      } catch (final HeapLimitExceededException e) {
        assertThat(accepted).isPositive();
        return accepted;
      }
    throw new AssertionError("Accepted " + accepted + " values of 1MB with a max heap of " + Runtime.getRuntime().maxMemory());
  }

  /** More names than the values of 1MB a whole heap holds. */
  private static long maxNames() {
    return Runtime.getRuntime().maxMemory() / CHARS + 1;
  }

  private void bindUser(final SecurityDatabaseUser user) {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user);
  }

  /** A user with the given grants by type name, {@code *} for the types not named. */
  private record User(Map<String, List<ACCESS>> grants) implements SecurityDatabaseUser {
    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return false;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return true;
    }

    @Override
    public boolean requestAccessOnType(final String typeName, final ACCESS access) {
      return grants.getOrDefault(typeName, grants.getOrDefault("*", List.of())).contains(access);
    }

    @Override
    public String getName() {
      return "limited";
    }

    @Override
    public long getResultSetLimit() {
      return -1L;
    }

    @Override
    public long getReadTimeout() {
      return -1L;
    }
  }
}
