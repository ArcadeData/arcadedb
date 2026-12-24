package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ConcurrentModificationException;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A transaction that has already written to the page of a record, while another one changes or deletes that
 * record: both must surface as a retryable conflict, never as a {@code SerializationException} (#15897).
 */
class ExternalHeldPageConflictTest extends TestHelper {
  @ParameterizedTest
  @Timeout(60)
  @CsvSource({ "plain,change", "plain,delete", "moved,change", "moved,delete", "chunked,change", "chunked,delete" })
  void aPageHeldByTheTransaction(final String shape, final String action) throws Exception {
    final DocumentType type = database.getSchema().createDocumentType("Doc", 1);
    type.createProperty("v", Type.STRING).setExternal(true);
    type.createProperty("s", Type.STRING);
    final RID[] rid = new RID[2];
    database.transaction(() -> {
      for (int i = 0; i < 2; i++)
        rid[i] = database.newDocument("Doc").set("v", "old" + i).set("s", "x").save().getIdentity();
      for (int i = 0; i < 40; i++)
        database.newDocument("Doc").set("v", "fill" + i).set("s", "z".repeat(1500)).save();
    });
    if (!shape.equals("plain"))
      database.transaction(() -> database.lookupByRID(rid[0], true).asDocument().modify()
          .set("s", "y".repeat(shape.equals("moved") ? 30_000 : 200_000)).save());

    database.begin();
    try {
      // the page of both records is this transaction's from here on
      database.lookupByRID(rid[1], true).asDocument().modify().set("s", "w").save();
      final Document doc = database.lookupByRID(rid[0], true).asDocument();
      doc.getString("s");
      final Thread other = new Thread(() -> database.transaction(() -> {
        final Document mine = database.lookupByRID(rid[0], true).asDocument();
        if (action.equals("delete"))
          mine.delete();
        else
          mine.modify().set("v", "new").save();
      }));
      other.start();
      other.join();
      assertThatThrownBy(() -> {
        doc.modify().set("v", "mine").save();
        database.commit();
      }).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
  }
}
