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
package com.arcadedb.schema;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.StallAwareStopwatch;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DocumentValidationTest extends TestHelper {

  @Test
  void readOnly() {
    final DocumentType embeddedClazz = database.getSchema().createDocumentType("EmbeddedValidation");
    embeddedClazz.createProperty("int", Type.INTEGER).setReadonly(true);

    final DocumentType clazz = database.getSchema().createDocumentType("Validation");
    clazz.createProperty("int", Type.INTEGER).setReadonly(true);
    clazz.createProperty("long", Type.LONG).setReadonly(true);
    clazz.createProperty("float", Type.FLOAT).setReadonly(true);
    clazz.createProperty("boolean", Type.BOOLEAN).setReadonly(true);
    clazz.createProperty("binary", Type.BINARY).setReadonly(true);
    clazz.createProperty("byte", Type.BYTE).setReadonly(true);
    clazz.createProperty("date", Type.DATE).setReadonly(true);
    clazz.createProperty("datetime", Type.DATETIME).setReadonly(true);
    clazz.createProperty("decimal", Type.DECIMAL).setReadonly(true);
    clazz.createProperty("double", Type.DOUBLE).setReadonly(true);
    clazz.createProperty("short", Type.SHORT).setReadonly(true);
    clazz.createProperty("string", Type.STRING).setReadonly(true);
    clazz.createProperty("embedded", Type.EMBEDDED).setReadonly(true);
    clazz.createProperty("embeddedList", Type.LIST).setReadonly(true);
    clazz.createProperty("embeddedMap", Type.MAP).setReadonly(true);

    final MutableDocument d = database.newDocument("Validation");
    d.set("int", 10);
    d.set("long", 10);
    d.set("float", 10);
    d.set("boolean", 10);
    d.set("binary", new byte[] {});
    d.set("byte", 10);
    d.set("date", new Date());
    d.set("datetime", new Date());
    d.set("decimal", 10);
    d.set("double", 10);
    d.set("short", 10);
    d.set("string", "yeah");
    d.set("embeddedList", new ArrayList<RID>());
    d.set("embeddedMap", new HashMap<String, RID>());

    final MutableDocument embedded = d.newEmbeddedDocument("EmbeddedValidation", "embedded");
    embedded.set("int", 20);
    embedded.set("long", 20);

    final MutableDocument embeddedInList = d.newEmbeddedDocument("EmbeddedValidation", "embeddedList");
    embeddedInList.set("int", 30);
    embeddedInList.set("long", 30);
    final ArrayList<Document> embeddedList = new ArrayList<Document>();
    embeddedList.add(embeddedInList);

    final MutableDocument embeddedInMap = d.newEmbeddedDocument("EmbeddedValidation", "embeddedMap", "key");
    embeddedInMap.set("int", 30);
    embeddedInMap.set("long", 30);
    final Map<String, Document> embeddedMap = new HashMap<>();
    embeddedMap.put("testEmbedded", embeddedInMap);

    database.transaction(() -> {
      d.save();

      checkReadOnlyField(d, "int");
      checkReadOnlyField(d, "long");
      checkReadOnlyField(d, "float");
      checkReadOnlyField(d, "boolean");
      checkReadOnlyField(d, "binary");
      checkReadOnlyField(d, "byte");
      checkReadOnlyField(d, "date");
      checkReadOnlyField(d, "datetime");
      checkReadOnlyField(d, "decimal");
      checkReadOnlyField(d, "double");
      checkReadOnlyField(d, "short");
      checkReadOnlyField(d, "string");
      checkReadOnlyField(d, "embedded");
      checkReadOnlyField(d, "embeddedList");
      checkReadOnlyField(d, "embeddedMap");
    });
  }

  @Test
  void requiredValidationAPI() {
    final DocumentType embeddedClazz = database.getSchema().createDocumentType("EmbeddedValidation");
    embeddedClazz.createProperty("int", Type.INTEGER).setMandatory(true);

    final DocumentType clazz = database.getSchema().createDocumentType("Validation");
    clazz.createProperty("int", Type.INTEGER).setMandatory(true);
    clazz.createProperty("long", Type.LONG).setMandatory(true);
    clazz.createProperty("float", Type.FLOAT).setMandatory(true);
    clazz.createProperty("boolean", Type.BOOLEAN).setMandatory(true);
    clazz.createProperty("binary", Type.BINARY).setMandatory(true);
    clazz.createProperty("byte", Type.BYTE).setMandatory(true);
    clazz.createProperty("date", Type.DATE).setMandatory(true);
    clazz.createProperty("datetime", Type.DATETIME).setMandatory(true);
    clazz.createProperty("decimal", Type.DECIMAL).setMandatory(true);
    clazz.createProperty("double", Type.DOUBLE).setMandatory(true);
    clazz.createProperty("short", Type.SHORT).setMandatory(true);
    clazz.createProperty("string", Type.STRING).setMandatory(true);
    clazz.createProperty("embedded", Type.EMBEDDED).setMandatory(true);

    clazz.createProperty("embeddedList", Type.LIST).setMandatory(true);
    clazz.createProperty("embeddedMap", Type.MAP).setMandatory(true);

    final MutableDocument d = database.newDocument("Validation");
    d.set("int", 10);
    d.set("long", 10);
    d.set("float", 10);
    d.set("boolean", 10);
    d.set("binary", new byte[] {});
    d.set("byte", 10);
    d.set("date", new Date());
    d.set("datetime", new Date());
    d.set("decimal", 10);
    d.set("double", 10);
    d.set("short", 10);
    d.set("string", "yeah");

    d.set("embeddedList", new ArrayList<RID>());
    d.set("embeddedMap", new HashMap<String, RID>());

    final MutableDocument embedded = d.newEmbeddedDocument("EmbeddedValidation", "embedded");
    embedded.set("int", 20);
    embedded.set("long", 20);

    final MutableDocument embeddedInList = d.newEmbeddedDocument("EmbeddedValidation", "embeddedList");
    embeddedInList.set("int", 30);
    embeddedInList.set("long", 30);
    final ArrayList<Document> embeddedList = new ArrayList<Document>();
    embeddedList.add(embeddedInList);

    final MutableDocument embeddedInMap = d.newEmbeddedDocument("EmbeddedValidation", "embeddedMap", "key");
    embeddedInMap.set("int", 30);
    embeddedInMap.set("long", 30);
    final Map<String, Document> embeddedMap = new HashMap<>();
    embeddedMap.put("testEmbedded", embeddedInMap);

    d.validate();

    checkRequireField(d, "int");
    checkRequireField(d, "long");
    checkRequireField(d, "float");
    checkRequireField(d, "boolean");
    checkRequireField(d, "binary");
    checkRequireField(d, "byte");
    checkRequireField(d, "date");
    checkRequireField(d, "datetime");
    checkRequireField(d, "decimal");
    checkRequireField(d, "double");
    checkRequireField(d, "short");
    checkRequireField(d, "string");
    checkRequireField(d, "embedded");
    checkRequireField(d, "embeddedList");
    checkRequireField(d, "embeddedMap");
  }

  @Test
  void defaultValueIsSetWithSQL() {
    final DocumentType clazz = database.getSchema().createDocumentType("Validation");

    database.command("sql", "create property Validation.long LONG (default 1)");
    database.command("sql", "create property Validation.string STRING (default \"1\")");
    // sysdate()'s only argument is a zone id, not a format (issue #6388): the string passed here was never a valid
    // java.time pattern either, it was simply ignored.
    database.command("sql", "create property Validation.dat DATETIME (default sysdate())");

    assertThat(clazz.getProperty("long").getDefaultValue()).isEqualTo(1L);
    assertThat(clazz.getProperty("string").getDefaultValue()).isEqualTo("1");
    assertThat(clazz.getProperty("dat").getDefaultValue() instanceof Date).isTrue();

    database.transaction(() -> {
      final MutableDocument d = database.newDocument("Validation");
      d.save();
      assertThat(d.get("long")).isEqualTo(1L);
      assertThat(d.get("string")).isEqualTo("1");
      assertThat(d.get("dat") instanceof Date);
    });
  }

  @Test
  void defaultNotNullValueIsSetWithSQL() {
    final DocumentType clazz = database.getSchema().createDocumentType("Validation");

    database.command("sql", "create property Validation.string STRING (notnull, default \"1\")");

    assertThat(clazz.getProperty("string").getDefaultValue()).isEqualTo("1");

    database.transaction(() -> {
      final MutableDocument d = database.newDocument("Validation");
      d.save();
      assertThat(d.get("string")).isEqualTo("1");
    });
  }

  @Test
  void defaultNotNullMandatoryValueIsSetWithSQL() {
    final DocumentType clazz = database.getSchema().createDocumentType("Validation");

    database.command("sql", "create property Validation.string STRING (mandatory true, notnull true, default \"Hi\")");
    // Issue #6134: a default that evaluates to null fills in nothing, so the property is left absent rather than
    // explicitly set to null - which means it can no longer satisfy MANDATORY either, hence no `mandatory true` here.
    // See nullDefaultCannotSatisfyAMandatoryProperty().
    database.command("sql", "create property Validation.dat DATETIME (default null)");

    assertThat(clazz.getProperty("string").getDefaultValue()).isEqualTo("Hi");
    assertThat(clazz.getProperty("dat").getDefaultValue()).isNull();

    database.transaction(() -> {
      final MutableDocument d = database.newDocument("Validation");
      d.save();
      assertThat(d.get("string")).isEqualTo("Hi");
      assertThat(d.has("dat")).isFalse();

      // The default fills a property the statement leaves out. An explicit NULL is a value, so NOTNULL refuses it (issue #10194)
      final ResultSet resultSet = database.command("sql", "insert into Validation set other = 1");

      assertThat(resultSet.hasNext()).isTrue();
      final Result result = resultSet.next();

      assertThat(result.<String>getProperty("string")).isEqualTo("Hi");
      assertThat(result.hasProperty("dat")).isFalse();

      assertThatThrownBy(() -> database.command("sql", "insert into Validation set string = null")).isInstanceOf(ValidationException.class)
          .hasMessageContaining("cannot be null");
    });
  }

  /**
   * Issue #6134: a MANDATORY property whose DEFAULT evaluates to null is not filled in by the default, so the record is
   * rejected as missing the property. It used to be accepted with the property present and null - and a NOTNULL
   * property in the same shape was rejected with "cannot be null", an error pointing at the caller's data rather than
   * at the schema default that actually caused it.
   */
  @Test
  void nullDefaultCannotSatisfyAMandatoryProperty() {
    database.getSchema().createDocumentType("Validation");
    database.command("sql", "create property Validation.dat DATETIME (mandatory true, default null)");

    database.transaction(() -> assertThatThrownBy(() -> database.newDocument("Validation").save()).isInstanceOf(
        ValidationException.class).hasMessageContaining("Validation.dat").hasMessageContaining("mandatory"));
  }

  @Test
  void requiredValidationSQL() {
    final DocumentType clazz = database.getSchema().createDocumentType("Validation");

    database.command("sql", "create property Validation.int INTEGER (mandatory true)");

    assertThat(clazz.getProperty("int").isMandatory()).isTrue();

    final MutableDocument d = database.newDocument("Validation");
    d.set("int", 10);

    d.validate();

    checkRequireField(d, "int");
  }

  @Test
  void requiredValidationEdge() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");

    database.command("sql", "create property E.id STRING (mandatory true)");

    database.transaction(() -> {
      final MutableVertex v1 = database.newVertex("V").save();
      final MutableVertex v2 = database.newVertex("V").save();
      assertThatThrownBy(() -> v1.newEdge("E", v2))
          .isInstanceOf(ValidationException.class);

      final MutableEdge e = v1.newEdge("E", v2, "id", "12345");
      assertThat(e.getString("id")).isEqualTo("12345");
    });
  }

  @Test
  void requiredValidationEdgeSQL() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");

    database.command("sql", "create property E.a STRING (mandatory true)");
    database.command("sql", "create property E.b STRING (mandatory true)");
    database.command("sql", "create property E.c STRING (mandatory true)");

    database.transaction(() -> {
      final MutableVertex v1 = database.newVertex("V").save();
      final MutableVertex v2 = database.newVertex("V").save();
      assertThatThrownBy(() -> database.command("sql", "create edge E from ? to ?", v1, v2))
          .isInstanceOf(ValidationException.class);

      assertThatThrownBy(() -> database.command("sql", "create edge E from ? to ? set a = '12345'", v1, v2))
          .isInstanceOf(ValidationException.class);

      assertThatThrownBy(() -> database.command("sql", "create edge E from ? to ? set a = '12345', b = '4444'", v1, v2))
          .isInstanceOf(ValidationException.class);

      final Edge e = database.command("sql", "create edge E from ? to ? set a = '12345', b = '4444', c = '2222'", v1, v2)
          .nextIfAvailable().getEdge().get();
      assertThat(e.getString("a")).isEqualTo("12345");
      assertThat(e.getString("b")).isEqualTo("4444");
      assertThat(e.getString("c")).isEqualTo("2222");
    });
  }

  @Test
  void validationNotValidEmbedded() {
    final DocumentType embeddedClazz = database.getSchema().createDocumentType("EmbeddedValidation");
    embeddedClazz.createProperty("int", Type.INTEGER).setMandatory(true);

    final DocumentType clazz = database.getSchema().createDocumentType("Validation");
    clazz.createProperty("int", Type.INTEGER).setMandatory(true);
    clazz.createProperty("long", Type.LONG).setMandatory(true);
    clazz.createProperty("embedded", Type.EMBEDDED).setMandatory(true);

    final MutableDocument d = database.newDocument("Validation");
    d.set("int", 30);
    d.set("long", 30);

    final MutableDocument embedded = d.newEmbeddedDocument("EmbeddedValidation", "embedded");
    embedded.set("test", "test");
    assertThatThrownBy(() -> d.validate())
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("int");
  }

  @Test
  void validationNotValidEmbeddedList() {
    final DocumentType embeddedClazz = database.getSchema().createDocumentType("EmbeddedValidation");
    embeddedClazz.createProperty("int", Type.INTEGER).setMandatory(true);
    embeddedClazz.createProperty("long", Type.LONG).setMandatory(true);

    final DocumentType clazz = database.getSchema().createDocumentType("Validation");
    clazz.createProperty("int", Type.INTEGER).setMandatory(true);
    clazz.createProperty("long", Type.LONG).setMandatory(true);
    clazz.createProperty("embeddedList", Type.LIST).setMandatory(true);

    final MutableDocument d = database.newDocument(clazz.getName());
    d.set("int", 30);
    d.set("long", 30);

    final ArrayList<Document> embeddedList = new ArrayList<>();
    d.set("embeddedList", embeddedList);

    final MutableDocument embeddedInList = d.newEmbeddedDocument("EmbeddedValidation", "embeddedList");
    embeddedInList.set("int", 30);
    embeddedInList.set("long", 30);

    final MutableDocument embeddedInList2 = d.newEmbeddedDocument("EmbeddedValidation", "embeddedList");
    embeddedInList2.set("int", 30);

    assertThatThrownBy(() -> d.validate())
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("long");
  }

  @Test
  void validationNotValidEmbeddedMap() {
    final DocumentType embeddedClazz = database.getSchema().createDocumentType("EmbeddedValidation");
    embeddedClazz.createProperty("int", Type.INTEGER).setMandatory(true);
    embeddedClazz.createProperty("long", Type.LONG).setMandatory(true);

    final DocumentType clazz = database.getSchema().createDocumentType("Validation");
    clazz.createProperty("int", Type.INTEGER).setMandatory(true);
    clazz.createProperty("long", Type.LONG).setMandatory(true);
    clazz.createProperty("embeddedMap", Type.MAP).setMandatory(true);

    final MutableDocument d = database.newDocument(clazz.getName());
    d.set("int", 30);
    d.set("long", 30);
    final Map<String, Document> embeddedMap = new HashMap<String, Document>();
    d.set("embeddedMap", embeddedMap);

    final MutableDocument embeddedInMap = d.newEmbeddedDocument("EmbeddedValidation", "embeddedList");
    embeddedInMap.set("int", 30);
    embeddedInMap.set("long", 30);
    embeddedMap.put("1", embeddedInMap);

    final MutableDocument embeddedInMap2 = d.newEmbeddedDocument("EmbeddedValidation", "embeddedList");
    embeddedInMap2.set("int", 30);
    embeddedMap.put("2", embeddedInMap2);

    assertThatThrownBy(() -> d.validate())
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("long");
  }

  @Test
  void maxValidation() {
    final DocumentType clazz = database.getSchema().createDocumentType("Validation");
    clazz.createProperty("int", Type.INTEGER).setMax("11");
    clazz.createProperty("long", Type.LONG).setMax("11");
    clazz.createProperty("float", Type.FLOAT).setMax("11");
    clazz.createProperty("binary", Type.BINARY).setMax("11");
    clazz.createProperty("byte", Type.BYTE).setMax("11");
    Calendar cal = Calendar.getInstance();
    cal.add(Calendar.DAY_OF_MONTH, 1);
    clazz.createProperty("date", Type.DATE).setMax(asBound(cal, database.getSchema().getDateFormat()));
    cal = Calendar.getInstance();
    cal.add(Calendar.HOUR, 1);
    clazz.createProperty("datetime", Type.DATETIME).setMax(asBound(cal, database.getSchema().getDateTimeFormat()));

    clazz.createProperty("decimal", Type.DECIMAL).setMax("11");
    clazz.createProperty("double", Type.DOUBLE).setMax("11");
    clazz.createProperty("short", Type.SHORT).setMax("11");
    clazz.createProperty("string", Type.STRING).setMax("11");
    clazz.createProperty("embeddedList", Type.LIST).setMax("2");
    clazz.createProperty("embeddedMap", Type.MAP).setMax("2");

    final MutableDocument d = database.newDocument(clazz.getName());
    d.set("int", 11);
    d.set("long", 11);
    d.set("float", 11);
    d.set("binary", new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 });
    d.set("byte", 11);
    d.set("date", new Date());
    d.set("datetime", new Date());
    d.set("decimal", 10);
    d.set("double", 10);
    d.set("short", 10);
    d.set("string", "yeah");
    d.set("embeddedList", Arrays.asList("a", "b"));
    final HashMap<String, String> cont = new HashMap<String, String>();
    cont.put("one", "one");
    cont.put("two", "one");
    d.set("embeddedMap", cont);

    d.validate();

    checkFieldValue(d, "int", 12);
    checkFieldValue(d, "long", 12);
    checkFieldValue(d, "float", 20);
    checkFieldValue(d, "binary", new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13 });

    checkFieldValue(d, "byte", 20);
    cal = Calendar.getInstance();
    cal.add(Calendar.DAY_OF_MONTH, 2);
    checkFieldValue(d, "date", cal.getTime());
    checkFieldValue(d, "datetime", cal.getTime());
    checkFieldValue(d, "decimal", 20);
    checkFieldValue(d, "double", 20);
    checkFieldValue(d, "short", 20);
    checkFieldValue(d, "string", "0123456789101112");
    checkFieldValue(d, "embeddedList", Arrays.asList("a", "b", "d"));
    final HashMap<String, String> con1 = new HashMap<>();
    con1.put("one", "one");
    con1.put("two", "one");
    con1.put("three", "one");

    checkFieldValue(d, "embeddedMap", con1);
  }

  @Test
  void minValidation() {
    final DocumentType clazz = database.getSchema().createDocumentType("Validation");
    clazz.createProperty("int", Type.INTEGER).setMin("11");
    clazz.createProperty("long", Type.LONG).setMin("11");
    clazz.createProperty("float", Type.FLOAT).setMin("11");
    // clazz.createProperty("boolean", Type.BOOLEAN) //no meaning
    clazz.createProperty("binary", Type.BINARY).setMin("11");
    clazz.createProperty("byte", Type.BYTE).setMin("11");
    Calendar cal = Calendar.getInstance();
    cal.add(Calendar.HOUR, cal.get(Calendar.HOUR) == 11 ? 0 : 1);
    clazz.createProperty("date", Type.DATE).setMin(asBound(cal, database.getSchema().getDateFormat()));
    cal = Calendar.getInstance();
    cal.add(Calendar.HOUR, 1);
    clazz.createProperty("datetime", Type.DATETIME).setMin(asBound(cal, database.getSchema().getDateTimeFormat()));

    clazz.createProperty("decimal", Type.DECIMAL).setMin("11");
    clazz.createProperty("double", Type.DOUBLE).setMin("11");
    clazz.createProperty("short", Type.SHORT).setMin("11");
    clazz.createProperty("string", Type.STRING).setMin("11");

    clazz.createProperty("embeddedList", Type.LIST).setMin("1");
    clazz.createProperty("embeddedMap", Type.MAP).setMin("1");

    final MutableDocument d = database.newDocument(clazz.getName());
    d.set("int", 11);
    d.set("long", 11);
    d.set("float", 11);
    d.set("binary", new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 });
    d.set("byte", 11);

    cal = Calendar.getInstance();
    cal.add(Calendar.DAY_OF_MONTH, 1);
    d.set("date", cal.getTime());
    d.set("datetime", cal.getTime());
    d.set("decimal", 12);
    d.set("double", 12);
    d.set("short", 12);
    d.set("string", "yeahyeahyeah");
    d.set("embeddedList", Arrays.asList("a"));
    final Map<String, String> map = new HashMap<>();
    map.put("some", "value");
    d.set("embeddedMap", map);

    d.validate();

    checkFieldValue(d, "int", 10);
    checkFieldValue(d, "long", 10);
    checkFieldValue(d, "float", 10);
    checkFieldValue(d, "binary", new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });
    checkFieldValue(d, "byte", 10);

    cal = Calendar.getInstance();
    cal.add(Calendar.DAY_OF_MONTH, -1);
    checkFieldValue(d, "date", cal.getTime());
    checkFieldValue(d, "datetime", new Date());
    checkFieldValue(d, "decimal", 10);
    checkFieldValue(d, "double", 10);
    checkFieldValue(d, "short", 10);
    checkFieldValue(d, "string", "01234");
    checkFieldValue(d, "embeddedList", new ArrayList<>());
    checkFieldValue(d, "embeddedMap", new HashMap<>());
  }

  @Test
  void maxValidationDoubleBeyondFloatRange() {
    // Issue #5919 - Site C: the DOUBLE arm of validateMaxValue() compared fieldValue.floatValue()
    // against the double bound. A value beyond Float.MAX_VALUE (~3.4e38) narrows to
    // Float.POSITIVE_INFINITY, which is always > any finite bound, so a value that is actually
    // well within range was falsely rejected.
    final DocumentType clazz = database.getSchema().createDocumentType("MaxDoubleBeyondFloat");
    clazz.createProperty("value", Type.DOUBLE).setMax("1e300");

    final MutableDocument d = database.newDocument(clazz.getName());
    d.set("value", 5e250d); // finite, way beyond Float.MAX_VALUE, but well below the 1e300 max
    d.validate();

    d.set("value", 2e300d); // genuinely above the max
    assertThatThrownBy(d::validate).isInstanceOf(ValidationException.class);
  }

  @Test
  void minValidationDoubleBeyondFloatRange() {
    // Issue #5919 - Site C: the DOUBLE arm of validateMinValue() compared fieldValue.floatValue()
    // against the double bound. A value beyond -Float.MAX_VALUE narrows to
    // Float.NEGATIVE_INFINITY, which is always < any finite bound, so a value that is actually
    // well within range was falsely rejected.
    final DocumentType clazz = database.getSchema().createDocumentType("MinDoubleBeyondFloat");
    clazz.createProperty("value", Type.DOUBLE).setMin("-1e300");

    final MutableDocument d = database.newDocument(clazz.getName());
    d.set("value", -5e250d); // finite, way beyond -Float.MAX_VALUE, but well above the -1e300 min
    d.validate();

    d.set("value", -2e300d); // genuinely below the min
    assertThatThrownBy(d::validate).isInstanceOf(ValidationException.class);
  }

  @Test
  void notNullValidation() {
    database.getSchema().createDocumentType("EmbeddedValidation");

    final DocumentType clazz = database.getSchema().createDocumentType("Validation");
    clazz.createProperty("int", Type.INTEGER).setNotNull(true);
    clazz.createProperty("long", Type.LONG).setNotNull(true);
    clazz.createProperty("float", Type.FLOAT).setNotNull(true);
    clazz.createProperty("boolean", Type.BOOLEAN).setNotNull(true);
    clazz.createProperty("binary", Type.BINARY).setNotNull(true);
    clazz.createProperty("byte", Type.BYTE).setNotNull(true);
    clazz.createProperty("date", Type.DATE).setNotNull(true);
    clazz.createProperty("datetime", Type.DATETIME).setNotNull(true);
    clazz.createProperty("decimal", Type.DECIMAL).setNotNull(true);
    clazz.createProperty("double", Type.DOUBLE).setNotNull(true);
    clazz.createProperty("short", Type.SHORT).setNotNull(true);
    clazz.createProperty("string", Type.STRING).setNotNull(true);
    clazz.createProperty("embedded", Type.EMBEDDED).setNotNull(true);

    clazz.createProperty("embeddedList", Type.LIST).setNotNull(true);
    clazz.createProperty("embeddedMap", Type.MAP).setNotNull(true);

    final MutableDocument d = database.newDocument(clazz.getName());
    d.set("int", 12);
    d.set("long", 12);
    d.set("float", 12);
    d.set("boolean", true);
    d.set("binary", new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 });
    d.set("byte", 12);
    d.set("date", new Date());
    d.set("datetime", new Date());
    d.set("decimal", 12);
    d.set("double", 12);
    d.set("short", 12);
    d.set("string", "yeah");
    d.newEmbeddedDocument("EmbeddedValidation", "embedded").set(" test", " test");
    d.set("embeddedList", new ArrayList<>());
    d.set("embeddedMap", new HashMap<>());

    d.validate();

    checkFieldValue(d, "int", null);
    checkFieldValue(d, "long", null);
    checkFieldValue(d, "float", null);
    checkFieldValue(d, "boolean", null);
    checkFieldValue(d, "binary", null);
    checkFieldValue(d, "byte", null);
    checkFieldValue(d, "date", null);
    checkFieldValue(d, "datetime", null);
    checkFieldValue(d, "decimal", null);
    checkFieldValue(d, "double", null);
    checkFieldValue(d, "short", null);
    checkFieldValue(d, "string", null);
    checkFieldValue(d, "embedded", null);
    checkFieldValue(d, "embeddedList", null);
    checkFieldValue(d, "embeddedMap", null);
  }

  @Test
  void notNullSave() {
    database.getSchema().createDocumentType("EmbeddedValidation");

    final DocumentType clazz = database.getSchema().createDocumentType("Validation");
    clazz.createProperty("int", Type.INTEGER).setNotNull(true);
    clazz.createProperty("long", Type.LONG).setNotNull(true);
    clazz.createProperty("float", Type.FLOAT).setNotNull(true);
    clazz.createProperty("boolean", Type.BOOLEAN).setNotNull(true);
    clazz.createProperty("binary", Type.BINARY).setNotNull(true);
    clazz.createProperty("byte", Type.BYTE).setNotNull(true);
    clazz.createProperty("date", Type.DATE).setNotNull(true);
    clazz.createProperty("datetime", Type.DATETIME).setNotNull(true);
    clazz.createProperty("decimal", Type.DECIMAL).setNotNull(true);
    clazz.createProperty("double", Type.DOUBLE).setNotNull(true);
    clazz.createProperty("short", Type.SHORT).setNotNull(true);
    clazz.createProperty("string", Type.STRING).setNotNull(true);
    clazz.createProperty("embedded", Type.EMBEDDED).setNotNull(true);

    clazz.createProperty("embeddedList", Type.LIST).setNotNull(true);
    clazz.createProperty("embeddedMap", Type.MAP).setNotNull(true);

    final MutableDocument d = database.newDocument(clazz.getName());
    d.set("int", 12);
    d.set("long", 12);
    d.set("float", 12);
    d.set("boolean", true);
    d.set("binary", new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 });
    d.set("byte", 12);
    d.set("date", new Date());
    d.set("datetime", new Date());
    d.set("decimal", 12);
    d.set("double", 12);
    d.set("short", 12);
    d.set("string", "yeah");
    d.newEmbeddedDocument("EmbeddedValidation", "embedded").set(" test", " test");
    d.set("embeddedList", new ArrayList<>());
    d.set("embeddedMap", new HashMap<>());

    database.transaction(() ->
      d.save());

    checkFieldValue(d, "int", null);
    checkFieldValue(d, "long", null);
    checkFieldValue(d, "float", null);
    checkFieldValue(d, "boolean", null);
    checkFieldValue(d, "binary", null);
    checkFieldValue(d, "byte", null);
    checkFieldValue(d, "date", null);
    checkFieldValue(d, "datetime", null);
    checkFieldValue(d, "decimal", null);
    checkFieldValue(d, "double", null);
    checkFieldValue(d, "short", null);
    checkFieldValue(d, "string", null);
    checkFieldValue(d, "embedded", null);
    checkFieldValue(d, "embeddedList", null);
    checkFieldValue(d, "embeddedMap", null);
  }

  @Test
  void regExpValidation() {
    final DocumentType clazz = database.getSchema().getOrCreateDocumentType("Validation");
    clazz.getOrCreateProperty("string", Type.STRING).setRegexp("[^Z]*");

    final MutableDocument d = database.newDocument(clazz.getName());
    d.set("string", "yeah");
    d.validate();

    checkFieldValue(d, "string", "yaZah");
  }

  @Test
  void catastrophicRegExpValidationIsAbortedByRegexTimeout() {
    // Issue #5886, 6th review pass: a schema-level REGEXP property constraint runs
    // fieldValue.toString().matches(p.getRegexp()) on every insert/update of that property, with no bound at
    // all - and unlike MATCHES/=~/LIKE, this needs no query privileges whatsoever: any write path (REST, any
    // wire protocol) into a validated type is enough, arguably a more exposed surface than the query-based
    // entry points this issue otherwise covers.
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_REGEX_TIMEOUT, 200L);

    final DocumentType clazz = database.getSchema().getOrCreateDocumentType("CatastrophicValidation");
    clazz.getOrCreateProperty("string", Type.STRING).setRegexp("(.*a){20}$");

    final MutableDocument d = database.newDocument(clazz.getName());
    d.set("string", "a".repeat(40) + "!");

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    assertThatThrownBy(d::validate).isInstanceOf(TimeoutException.class);

    // Generous upper bound: proves validation was aborted near the configured deadline rather than merely
    // being slow (the unbounded match takes tens of seconds).
    stopwatch.assertGaveUpWithin(5000, "the configured 200ms deadline from an unbounded match");
  }

  @Test
  void regExpValidationSharesOneTimeoutBudgetAcrossAllPropertiesOnOneDocument() {
    // Issue #5886, 12th review pass: DocumentValidator.validate() loops over every property of a document,
    // calling validateField() once per property - each getting its own full regexTimeout budget would let a
    // document with N REGEXP-constrained properties, each crafted to backtrack catastrophically, cost up to
    // N * regexTimeout instead of one bounded validation. This is the same N-times-timeout shape closed
    // everywhere else in this issue, reopened here at the property level - and this entry point is the one
    // reachable with no query privileges at all, so it mattered more here than anywhere else.
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_REGEX_TIMEOUT, 200L);

    final DocumentType clazz = database.getSchema().getOrCreateDocumentType("MultiPropertyCatastrophicValidation");
    final String pathological = "a".repeat(40) + "!";
    for (int i = 0; i < 10; i++)
      clazz.getOrCreateProperty("field" + i, Type.STRING).setRegexp("(.*a){20}$");

    final MutableDocument d = database.newDocument(clazz.getName());
    for (int i = 0; i < 10; i++)
      d.set("field" + i, pathological);

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    assertThatThrownBy(d::validate).isInstanceOf(TimeoutException.class);

    // 10 independent 200ms-per-property budgets would take >= 2000ms; a shared deadline keeps the whole
    // document validation close to the single configured 200ms bound instead.
    stopwatch.assertStayedUnder(1000, "one 200ms budget shared by the whole document, not one per property");
  }

  @Test
  void regExpValidationFromSQL() {
    final DocumentType clazz = database.getSchema().getOrCreateDocumentType("Validation");

    database.command("sql", "create property Validation.anychars string (regexp '.*')");

    final MutableDocument d = database.newDocument(clazz.getName());
    d.set("anychars", "yeah");
    d.validate();

    // CHECK ALTER PROPERTY
    database.command("sql", "alter property Validation.anychars regexp '[^Z]*'");
    d.set("anychars", "yeah");
    d.validate();

    checkFieldValue(d, "anychars", "yaZah");
  }

  @Test
  void propertyMetadataAreSavedAndReloadded() {
    database.getSchema().createDocumentType("EmbeddedValidation");

    final DocumentType clazz = database.getSchema().createDocumentType("Validation");
    clazz.createProperty("string", Type.STRING).setNotNull(true).setReadonly(true).setMandatory(true);

    final MutableDocument d = database.newDocument(clazz.getName());
    d.set("string", "yeah");

    database.transaction(() ->
      d.save());

    checkFieldValue(d, "string", null);
    checkRequireField(d, "string");
    checkReadOnlyField(d, "string");

    database.close();
    database = factory.open();

    final DocumentType clazzLoaded = database.getSchema().getType("Validation");
    final Property property = clazzLoaded.getPropertyIfExists("string");

    assertThat(property.isMandatory()).isTrue();
    assertThat(property.isReadonly()).isTrue();
    assertThat(property.isNotNull()).isTrue();
  }

  @Test
  void minMaxNotApplicable() {
    final DocumentType clazz = database.getSchema().getOrCreateDocumentType("Validation");
    assertThatThrownBy(() -> clazz.createProperty("invString", Type.STRING).setMin("-1"))
        .isInstanceOf(IllegalArgumentException.class);

    assertThatThrownBy(() -> clazz.createProperty("invBinary", Type.LIST).setMax("-1"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void embeddedDocumentConversion() {
    final DocumentType clazz = database.getSchema().getOrCreateDocumentType("Validation");
    MutableDocument v = clazz.newRecord();
    v.set("embedded", Map.of("value", 300, Property.TYPE_PROPERTY, "Validation"));
    final EmbeddedDocument embedded = v.getEmbedded("embedded");
    assertThat(embedded).isNotNull();
    assertThat(embedded.getInteger("value")).isEqualTo(300);
  }

  /** A {@link Date} is stored as its UTC wall clock, and a bound is compared with it as written (issue #15352): the text has to be in UTC too. */
  private static String asBound(final Calendar calendar, final String pattern) {
    final SimpleDateFormat format = new SimpleDateFormat(pattern);
    format.setTimeZone(TimeZone.getTimeZone("UTC"));
    return format.format(calendar.getTime());
  }

  private void checkFieldValue(final Document toCheck, final String field, final Object newValue) {
    assertThatThrownBy(() -> {
      final MutableDocument newD = database.newDocument(toCheck.getTypeName()).fromMap(toCheck.toMap());
      newD.set(field, newValue);
      newD.validate();
    }).isInstanceOf(ValidationException.class);
  }

  private void checkRequireField(final MutableDocument toCheck, final String fieldName) {
    assertThatThrownBy(() -> {
      final MutableDocument newD = database.newDocument(toCheck.getTypeName()).fromMap(toCheck.toMap());
      newD.remove(fieldName);
      newD.validate();
    }).isInstanceOf(ValidationException.class);
  }

  private void checkReadOnlyField(final MutableDocument toCheck, final String fieldName) {
    assertThatThrownBy(() -> {
      toCheck.remove(fieldName);
      toCheck.validate();
    }).isInstanceOf(ValidationException.class);
  }

  /*
   * READONLY was enforced on a record, never on an embedded document: {@code UPDATE P SET a.code = ...} and
   * {@code UPDATE P REMOVE a.code} changed a READONLY property of an embedded document already stored, while MAX on the same type was
   * enforced. The same holds for an embedded document held in a LIST or a MAP property, and for one nested in another. An embedded
   * document written as a whole new value is a new document, whose READONLY values are its first ones.
   */

  private void createEmbeddedReadonlySchema() {
    database.command("sql", "CREATE DOCUMENT TYPE Addr");
    database.command("sql", "CREATE PROPERTY Addr.code STRING (READONLY true)");
    database.command("sql", "CREATE PROPERTY Addr.n INTEGER (MAX 5)");
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE PROPERTY P.a EMBEDDED OF Addr");
    database.transaction(() -> database.command("sql", "INSERT INTO P SET k = 1, a = {\"@type\": \"Addr\", \"code\": \"c1\", \"n\": 1}"));
  }

  // Regression: #14768
  @Test
  void changingAReadonlyPropertyOfAStoredEmbeddedDocumentIsRefused() {
    createEmbeddedReadonlySchema();
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE P SET a.code = 'c2' WHERE k = 1")))
        .isInstanceOf(ValidationException.class).hasMessageContaining("Addr.code").hasMessageContaining("immutable");
    assertThat(embedded().getString("code")).isEqualTo("c1");
  }

  // Regression: #14768
  @Test
  void removingAReadonlyPropertyOfAStoredEmbeddedDocumentIsRefused() {
    createEmbeddedReadonlySchema();
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE P REMOVE a.code WHERE k = 1")))
        .isInstanceOf(ValidationException.class).hasMessageContaining("immutable");
    assertThat(embedded().getString("code")).isEqualTo("c1");
  }

  // Regression: #14768
  @Test
  void otherPropertiesOfTheEmbeddedDocumentStayWritable() {
    createEmbeddedReadonlySchema();
    database.transaction(() -> database.command("sql", "UPDATE P SET a.n = 2 WHERE k = 1"));
    database.transaction(() -> database.command("sql", "UPDATE P SET a.code = 'c1' WHERE k = 1"));

    assertThat(embedded().getInteger("n")).isEqualTo(2);
    assertThat(embedded().getString("code")).isEqualTo("c1");
  }

  // Regression: #14768
  @Test
  void aNewEmbeddedDocumentTakesItsFirstValues() {
    createEmbeddedReadonlySchema();
    database.transaction(() -> database.command("sql", "UPDATE P SET a = {\"@type\": \"Addr\", \"code\": \"c9\"} WHERE k = 1"));
    assertThat(embedded().getString("code")).isEqualTo("c9");

    database.transaction(() -> database.command("sql", "INSERT INTO P SET k = 2, a = {\"@type\": \"Addr\", \"code\": \"x\"}"));
    assertThat(database.query("sql", "SELECT a.code AS c FROM P WHERE k = 2").next().<String>getProperty("c")).isEqualTo("x");
  }

  // Regression: #14768
  @Test
  void nestedEmbeddedDocumentIsCheckedToo() {
    createEmbeddedReadonlySchema();
    database.command("sql", "CREATE DOCUMENT TYPE Inner");
    database.command("sql", "CREATE PROPERTY Inner.z STRING (READONLY true)");
    database.command("sql", "CREATE PROPERTY Addr.inner EMBEDDED OF Inner");
    database.transaction(() -> database.command("sql",
        "INSERT INTO P SET k = 3, a = {\"@type\": \"Addr\", \"code\": \"c3\", \"inner\": {\"@type\": \"Inner\", \"z\": \"z1\"}}"));

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument p = database.query("sql", "SELECT FROM P WHERE k = 3").next().getRecord().get().asDocument().modify();
      final MutableDocument a = ((EmbeddedDocument) p.get("a")).modify();
      ((EmbeddedDocument) a.get("inner")).modify().set("z", "z2");
      p.save();
    })).isInstanceOf(ValidationException.class).hasMessageContaining("Inner.z");

    final EmbeddedDocument a = (EmbeddedDocument) database.query("sql", "SELECT FROM P WHERE k = 3").next().getRecord().get().asDocument()
        .get("a");
    assertThat(((EmbeddedDocument) a.get("inner")).getString("z")).isEqualTo("z1");
  }

  // Regression: #14768
  @Test
  void aReadonlyPropertyOfAStoredListElementIsRefused() {
    createEmbeddedReadonlySchema();
    database.command("sql", "CREATE PROPERTY P.l LIST OF Addr");
    database.transaction(() -> database.command("sql",
        "INSERT INTO P SET k = 4, l = [{\"@type\": \"Addr\", \"code\": \"l1\", \"n\": 1}]"));

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument p = record(4).modify();
      ((EmbeddedDocument) p.getList("l").getFirst()).modify().set("code", "l2");
      p.save();
    })).isInstanceOf(ValidationException.class).hasMessageContaining("Addr.code").hasMessageContaining("immutable");
    assertThat(listElement().getString("code")).isEqualTo("l1");

    database.transaction(() -> {
      final MutableDocument p = record(4).modify();
      ((EmbeddedDocument) p.getList("l").getFirst()).modify().set("n", 3);
      p.save();
    });
    assertThat(listElement().getInteger("n")).isEqualTo(3);
    assertThat(listElement().getString("code")).isEqualTo("l1");

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE P REMOVE l[0].code WHERE k = 4")))
        .isInstanceOf(ValidationException.class).hasMessageContaining("Addr.code").hasMessageContaining("immutable");
    assertThat(listElement().getString("code")).isEqualTo("l1");

    database.transaction(() -> database.command("sql", "UPDATE P REMOVE l[0].n WHERE k = 4"));
    assertThat(listElement().has("n")).isFalse();
    assertThat(listElement().getString("code")).isEqualTo("l1");
  }

  // Regression: #14768
  @Test
  void aReadonlyPropertyOfAStoredMapValueIsRefused() {
    createEmbeddedReadonlySchema();
    database.command("sql", "CREATE PROPERTY P.m MAP OF Addr");
    database.transaction(() -> database.command("sql",
        "INSERT INTO P SET k = 5, m = {\"x\": {\"@type\": \"Addr\", \"code\": \"m1\", \"n\": 1}}"));

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument p = record(5).modify();
      ((EmbeddedDocument) p.getMap("m").get("x")).modify().set("code", "m2");
      p.save();
    })).isInstanceOf(ValidationException.class).hasMessageContaining("Addr.code").hasMessageContaining("immutable");
    assertThat(mapValue().getString("code")).isEqualTo("m1");

    database.transaction(() -> {
      final MutableDocument p = record(5).modify();
      ((EmbeddedDocument) p.getMap("m").get("x")).modify().set("n", 3);
      p.save();
    });
    assertThat(mapValue().getInteger("n")).isEqualTo(3);
    assertThat(mapValue().getString("code")).isEqualTo("m1");

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE P REMOVE m['x'].code WHERE k = 5")))
        .isInstanceOf(ValidationException.class).hasMessageContaining("Addr.code").hasMessageContaining("immutable");
    assertThat(mapValue().getString("code")).isEqualTo("m1");

    database.transaction(() -> database.command("sql", "UPDATE P REMOVE m['x'].n WHERE k = 5"));
    assertThat(mapValue().has("n")).isFalse();
    assertThat(mapValue().getString("code")).isEqualTo("m1");
  }

  private Document record(final int k) {
    return database.query("sql", "SELECT FROM P WHERE k = ?", k).next().getRecord().get().asDocument();
  }

  private EmbeddedDocument listElement() {
    final List<?> list = record(4).getList("l");
    return (EmbeddedDocument) list.getFirst();
  }

  private EmbeddedDocument mapValue() {
    final Map<String, Object> map = record(5).getMap("m");
    return (EmbeddedDocument) map.get("x");
  }

  private EmbeddedDocument embedded() {
    return (EmbeddedDocument) database.query("sql", "SELECT FROM P WHERE k = 1").next().getRecord().get().asDocument().get("a");
  }
}
