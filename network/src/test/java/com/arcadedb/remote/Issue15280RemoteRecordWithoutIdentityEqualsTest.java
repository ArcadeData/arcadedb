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
package com.arcadedb.remote;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.database.DetachedDocument;
import com.arcadedb.database.Document;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15280: a document the server sends with no {@code @rid} (an embedded document of a result) is built by the remote client as
 * a {@code RemoteImmutableDocument} with no identity, which used to be equal to any other such document, whatever its type and
 * content, while its hash code was its identity hash code. It is now equal by content to another embedded document, with the same
 * hash code, as an embedded document is in the embedded API. The rows fed here are the JSON the server writes, so no server is needed:
 * the schema is the one a stub answers.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15280RemoteRecordWithoutIdentityEqualsTest {
  private static final class StubbedRemoteDatabase extends RemoteDatabase {
    StubbedRemoteDatabase() {
      super("localhost", 2480, "testdb", "root", "test", new ContextConfiguration());
    }

    @Override
    void requestClusterConfiguration() {
      // NO HTTP CALLS IN A UNIT TEST
    }

    @Override
    protected ResultSet commandUncounted(final String language, final String command, final Map<String, Object> params) {
      final InternalResultSet resultSet = new InternalResultSet();
      if (command.contains("schema:types")) {
        resultSet.add(type("Address"));
        resultSet.add(type("Phone"));
      } else if (command.contains("schema:buckets")) {
        resultSet.add(new ResultInternal(Map.of("name", "Address_0")));
        resultSet.add(new ResultInternal(Map.of("name", "Phone_0")));
      } else
        throw new AssertionError("Unexpected command: " + command);
      return resultSet;
    }

    private static ResultInternal type(final String name) {
      final Map<String, Object> row = new HashMap<>();
      row.put("name", name);
      row.put("type", "document");
      row.put("records", 0);
      row.put("buckets", List.of(name + "_0"));
      row.put("parentTypes", List.of());
      row.put("properties", List.of());
      return new ResultInternal(row);
    }
  }

  private StubbedRemoteDatabase database;

  @BeforeEach
  void setUp() {
    database = new StubbedRemoteDatabase();
  }

  @AfterEach
  void tearDown() {
    if (database.isOpen())
      database.close();
  }

  private Document record(final String json) {
    final Result row = database.json2Result(new JSONObject(json));
    assertThat(row.isElement()).isTrue();
    return row.getElement().get().asDocument();
  }

  @Test
  void embeddedDocumentsOfAResultAreEqualByContent() {
    final Document rome = record("{\"@type\":\"Address\",\"@cat\":\"d\",\"city\":\"Rome\"}");
    final Document romeAgain = record("{\"@type\":\"Address\",\"@cat\":\"d\",\"city\":\"Rome\"}");
    final Document milan = record("{\"@type\":\"Address\",\"@cat\":\"d\",\"city\":\"Milan\"}");
    final Document phone = record("{\"@type\":\"Phone\",\"@cat\":\"d\",\"number\":\"555\"}");

    assertThat(rome).isInstanceOf(RemoteImmutableDocument.class);
    assertThat(rome.getIdentity()).isNull();

    assertThat(rome).isEqualTo(romeAgain).hasSameHashCodeAs(romeAgain);
    assertThat(romeAgain).isEqualTo(rome);

    // ANOTHER CONTENT OR ANOTHER TYPE IS ANOTHER DOCUMENT: ALL OF THESE USED TO BE EQUAL TO EACH OTHER
    assertThat(rome).isNotEqualTo(milan).isNotEqualTo(phone);
    assertThat(milan).isNotEqualTo(rome).isNotEqualTo(phone);
    assertThat(phone).isNotEqualTo(rome).isNotEqualTo(milan);
    assertThat(new HashSet<>(List.of(rome, romeAgain, milan, phone))).hasSize(3);

    // A DETACHED COPY OF IT IS A COPY OF AN EMBEDDED DOCUMENT TOO
    final DetachedDocument detached = rome.detach();
    assertThat(detached).isEqualTo(rome).hasSameHashCodeAs(rome);
    assertThat(rome).isEqualTo(detached);
    assertThat(detached).isNotEqualTo(milan);
  }

  @Test
  void aDocumentWithAnIdentityIsNotEqualToAnEmbeddedOneWithTheSameContent() {
    final Document stored = record("{\"@rid\":\"#1:0\",\"@type\":\"Address\",\"@cat\":\"d\",\"city\":\"Rome\"}");
    final Document embedded = record("{\"@type\":\"Address\",\"@cat\":\"d\",\"city\":\"Rome\"}");

    assertThat(stored).isNotEqualTo(embedded);
    assertThat(embedded).isNotEqualTo(stored);
  }
}
