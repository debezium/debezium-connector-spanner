/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.spanner.db.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.AsyncResultSet;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.ForwardingAsyncResultSet;
import com.google.cloud.spanner.ReadOnlyTransaction;
import com.google.cloud.spanner.SpannerException;

import io.debezium.connector.spanner.db.dao.SchemaDao;
import io.debezium.connector.spanner.db.model.schema.ChangeStreamSchema;
import io.debezium.connector.spanner.db.model.schema.Column;
import io.debezium.connector.spanner.db.model.schema.SpannerSchema;
import io.debezium.connector.spanner.db.model.schema.TableSchema;

class SchemaRegistryTest {

    @Test
    void testInit() throws SpannerException {
        AsyncResultSet asyncResultSet = mock(AsyncResultSet.class);
        when(asyncResultSet.getBoolean(anyInt())).thenReturn(true);
        when(asyncResultSet.getString(anyInt())).thenReturn("String");
        when(asyncResultSet.next()).thenReturn(true).thenReturn(true).thenReturn(false);

        ReadOnlyTransaction readOnlyTransaction = mock(ReadOnlyTransaction.class);
        when(readOnlyTransaction.executeQuery(any()))
                .thenReturn(new ForwardingAsyncResultSet(new ForwardingAsyncResultSet(new ForwardingAsyncResultSet(
                        new ForwardingAsyncResultSet(new ForwardingAsyncResultSet(asyncResultSet))))));
        doNothing().when(readOnlyTransaction).close();

        DatabaseClient databaseClient = mock(DatabaseClient.class);
        when(databaseClient.readOnlyTransaction(any())).thenReturn(readOnlyTransaction);

        SchemaRegistry schemaRegistry = new SchemaRegistry("Stream Name", new SchemaDao(databaseClient), mock(Runnable.class));
        schemaRegistry.init("taskUid");

        verify(databaseClient, atLeast(1)).readOnlyTransaction(any());
        verify(readOnlyTransaction, atLeast(1)).executeQuery(any());
        verify(readOnlyTransaction, atLeast(1)).close();
        verify(asyncResultSet, atLeast(1)).next();
        verify(asyncResultSet, atLeast(1)).getBoolean(anyInt());
        assertTrue(schemaRegistry.getAllTables().isEmpty());
    }

    @Test
    void testGetWatchedTable() {
        SchemaRegistry schemaRegistry = new SchemaRegistry("Stream Name", new SchemaDao(mock(DatabaseClient.class)), mock(Runnable.class));
        assertThrows(IllegalStateException.class,
                () -> schemaRegistry.getWatchedTable(TableId.getTableId("Table Name")));
    }

    @Test
    void testGetAllTables() {
        assertThrows(IllegalStateException.class, () -> (new SchemaRegistry("Stream Name",
                new SchemaDao(mock(DatabaseClient.class)), mock(Runnable.class))).getAllTables());
    }

    @Test
    void testCheckSchema() {
        SchemaRegistry schemaRegistry = new SchemaRegistry("Stream Name", new SchemaDao(mock(DatabaseClient.class)), mock(Runnable.class));
        TableId tableId = TableId.getTableId("Table Name");
        Timestamp timestamp = Timestamp.ofTimeMicroseconds(1L);
        assertThrows(IllegalStateException.class,
                () -> schemaRegistry.checkSchema(tableId, timestamp, new ArrayList<>()));
    }

    @Test
    void testUpdateAndPublish() throws SpannerException {
        AsyncResultSet asyncResultSet = mock(AsyncResultSet.class);
        when(asyncResultSet.getBoolean(anyInt())).thenReturn(true);
        when(asyncResultSet.getString(anyInt())).thenReturn("String");
        when(asyncResultSet.next()).thenReturn(true).thenReturn(true).thenReturn(false);

        ReadOnlyTransaction readOnlyTransaction = mock(ReadOnlyTransaction.class);
        when(readOnlyTransaction.executeQuery(any()))
                .thenReturn(new ForwardingAsyncResultSet(new ForwardingAsyncResultSet(new ForwardingAsyncResultSet(
                        new ForwardingAsyncResultSet(new ForwardingAsyncResultSet(asyncResultSet))))));
        doNothing().when(readOnlyTransaction).close();

        DatabaseClient databaseClient = mock(DatabaseClient.class);
        when(databaseClient.readOnlyTransaction(any())).thenReturn(readOnlyTransaction);
        SchemaDao schemaDao = new SchemaDao(databaseClient);

        SchemaRegistry schemaRegistry = new SchemaRegistry("Stream Name", schemaDao, mock(Runnable.class));
        schemaRegistry.updateSchema(TableId.getTableId("Name"), Timestamp.ofTimeMicroseconds(1L), new ArrayList<>());

        verify(databaseClient, atLeast(1)).readOnlyTransaction(any());
        verify(readOnlyTransaction, atLeast(1)).executeQuery(any());
        verify(readOnlyTransaction, atLeast(1)).close();
        verify(asyncResultSet, atLeast(1)).next();
        verify(asyncResultSet, atLeast(1)).getBoolean(anyInt());

        assertTrue(schemaRegistry.getAllTables().isEmpty());
    }

    @Test
    void testUpdateSchema() throws SpannerException {
        AsyncResultSet asyncResultSet = mock(AsyncResultSet.class);
        when(asyncResultSet.getBoolean(anyInt())).thenReturn(true);
        when(asyncResultSet.getString(anyInt())).thenReturn("String");
        when(asyncResultSet.next()).thenReturn(true).thenReturn(true).thenReturn(false);

        ReadOnlyTransaction readOnlyTransaction = mock(ReadOnlyTransaction.class);
        when(readOnlyTransaction.executeQuery(any()))
                .thenReturn(new ForwardingAsyncResultSet(new ForwardingAsyncResultSet(new ForwardingAsyncResultSet(
                        new ForwardingAsyncResultSet(new ForwardingAsyncResultSet(asyncResultSet))))));
        doNothing().when(readOnlyTransaction).close();

        DatabaseClient databaseClient = mock(DatabaseClient.class);
        when(databaseClient.readOnlyTransaction(any())).thenReturn(readOnlyTransaction);

        SchemaRegistry schemaRegistry = new SchemaRegistry("Stream Name", new SchemaDao(databaseClient), mock(Runnable.class));
        assertTrue(schemaRegistry.updateSchema(TableId.getTableId("Name"), Timestamp.ofTimeMicroseconds(1L), new ArrayList<>()));

        verify(databaseClient, atLeast(1)).readOnlyTransaction(any());
        verify(readOnlyTransaction, atLeast(1)).executeQuery(any());
        verify(readOnlyTransaction, atLeast(1)).close();
        verify(asyncResultSet, atLeast(1)).next();
        verify(asyncResultSet, atLeast(1)).getBoolean(anyInt());
        assertTrue(schemaRegistry.getAllTables().isEmpty());
    }

    @Test
    void testUpdateSchemaFromStaleTimeStampFromCheckSchema() {
        SchemaDao schemaDao = mock(SchemaDao.class);
        SchemaRegistry schemaRegistry = spy(new SchemaRegistry("Stream Name", schemaDao, mock(Runnable.class)));
        TableId tableId = TableId.getTableId("Name");
        Timestamp timestamp = Timestamp.ofTimeMicroseconds(1L);
        List<Column> rowType = new ArrayList<>();
        rowType.add(Column.create("name1", "BOOL", true, 1L, false, Dialect.GOOGLE_STANDARD_SQL));
        rowType.add(Column.create("name2", "STRING", false, 1L, false, Dialect.GOOGLE_STANDARD_SQL));
        when(schemaDao.isPostgres()).thenReturn(false);
        schemaRegistry.updateSchemaFromStaleTimestamp(tableId, timestamp, rowType);
        assertEquals(1, schemaRegistry.getAllTables().size());
        assertEquals("Name", schemaRegistry.getAllTables().iterator().next().getTableName());
    }

    @Test
    void testCheckSchemaRefreshesInsteadOfThrowingNpeForUncachedNamedSchemaTable() {
        TableId namedTableId = TableId.getTableId("billing.orders");
        Column idCol = Column.create("id", "INT64", true, 1L, false, Dialect.GOOGLE_STANDARD_SQL);

        SpannerSchema.SpannerSchemaBuilder initialBuilder = SpannerSchema.builder();
        initialBuilder.addPrimaryColumn("orders", "id");
        initialBuilder.addColumn("orders", "id", "INT64", 1L, false, Dialect.GOOGLE_STANDARD_SQL);
        SpannerSchema initialSchema = initialBuilder.build();

        SpannerSchema.SpannerSchemaBuilder updatedBuilder = SpannerSchema.builder();
        updatedBuilder.addPrimaryColumn("orders", "id");
        updatedBuilder.addColumn("orders", "id", "INT64", 1L, false, Dialect.GOOGLE_STANDARD_SQL);
        updatedBuilder.addPrimaryColumn("billing.orders", "id");
        updatedBuilder.addColumn("billing.orders", "id", "INT64", 1L, false, Dialect.GOOGLE_STANDARD_SQL);
        SpannerSchema updatedSchema = updatedBuilder.build();

        ChangeStreamSchema allStream = ChangeStreamSchema.builder()
                .name("all_stream")
                .allTables(true)
                .build();

        SchemaDao schemaDao = mock(SchemaDao.class);
        when(schemaDao.getStream(any(), eq("all_stream"))).thenReturn(allStream);
        when(schemaDao.getSchema(any())).thenReturn(initialSchema, updatedSchema);

        Runnable resetTrigger = mock(Runnable.class);
        SchemaRegistry registry = new SchemaRegistry("all_stream", schemaDao, resetTrigger);
        registry.init("task-0");

        assertDoesNotThrow(() -> registry.checkSchema(namedTableId, Timestamp.ofTimeMicroseconds(100L), List.of(idCol)));
        verify(resetTrigger).run();
        assertThat(registry.getWatchedTable(namedTableId).getName()).isEqualTo("billing.orders");
    }

    @Test
    void testCheckSchemaRefreshesWhenTableMissingFromSelectiveChangeStream() {
        TableId namedTableId = TableId.getTableId("billing.orders");
        Column idCol = Column.create("id", "INT64", true, 1L, false, Dialect.GOOGLE_STANDARD_SQL);

        SpannerSchema.SpannerSchemaBuilder schemaBuilder = SpannerSchema.builder();
        schemaBuilder.addPrimaryColumn("orders", "id");
        schemaBuilder.addColumn("orders", "id", "INT64", 1L, false, Dialect.GOOGLE_STANDARD_SQL);
        schemaBuilder.addPrimaryColumn("billing.orders", "id");
        schemaBuilder.addColumn("billing.orders", "id", "INT64", 1L, false, Dialect.GOOGLE_STANDARD_SQL);
        SpannerSchema spannerSchema = schemaBuilder.build();

        ChangeStreamSchema initialStream = ChangeStreamSchema.builder()
                .name("selective_stream")
                .allTables(false)
                .table("orders", true)
                .build();

        ChangeStreamSchema updatedStream = ChangeStreamSchema.builder()
                .name("selective_stream")
                .allTables(false)
                .table("orders", true)
                .table("billing.orders", true)
                .build();

        SchemaDao schemaDao = mock(SchemaDao.class);
        when(schemaDao.getStream(any(), eq("selective_stream"))).thenReturn(initialStream, updatedStream);
        when(schemaDao.getSchema(any(), any())).thenReturn(spannerSchema);

        Runnable resetTrigger = mock(Runnable.class);
        SchemaRegistry registry = new SchemaRegistry("selective_stream", schemaDao, resetTrigger);
        registry.init("task-0");

        assertDoesNotThrow(() -> registry.checkSchema(namedTableId, Timestamp.ofTimeMicroseconds(100L), List.of(idCol)));
        verify(resetTrigger).run();
        assertThat(registry.getWatchedTable(namedTableId).getName()).isEqualTo("billing.orders");
    }

    @Test
    void testGetWatchedTableCoexistsDefaultAndNamedSchemaTables() {
        SpannerSchema.SpannerSchemaBuilder schemaBuilder = SpannerSchema.builder();
        schemaBuilder.addPrimaryColumn("orders", "id");
        schemaBuilder.addColumn("orders", "id", "INT64", 1L, false, Dialect.GOOGLE_STANDARD_SQL);
        schemaBuilder.addColumn("orders", "status", "STRING(64)", 2L, true, Dialect.GOOGLE_STANDARD_SQL);
        schemaBuilder.addPrimaryColumn("billing.orders", "id");
        schemaBuilder.addColumn("billing.orders", "id", "INT64", 1L, false, Dialect.GOOGLE_STANDARD_SQL);
        schemaBuilder.addColumn("billing.orders", "amount", "INT64", 2L, true, Dialect.GOOGLE_STANDARD_SQL);
        SpannerSchema spannerSchema = schemaBuilder.build();

        ChangeStreamSchema selectiveStream = ChangeStreamSchema.builder()
                .name("selective_stream")
                .allTables(false)
                .table("orders", false)
                .column("orders", "status")
                .table("billing.orders", false)
                .column("billing.orders", "amount")
                .build();

        SchemaDao schemaDao = mock(SchemaDao.class);
        when(schemaDao.getStream(any(), eq("selective_stream"))).thenReturn(selectiveStream);
        when(schemaDao.getSchema(any(), any())).thenReturn(spannerSchema);

        SchemaRegistry registry = new SchemaRegistry("selective_stream", schemaDao, mock(Runnable.class));
        registry.init("task-0");

        TableSchema defaultOrders = registry.getWatchedTable(TableId.getTableId("orders"));
        assertThat(defaultOrders.getName()).isEqualTo("orders");
        assertThat(defaultOrders.getColumn("id")).isNotNull();
        assertThat(defaultOrders.getColumn("status")).isNotNull();
        assertThat(defaultOrders.getColumn("amount")).isNull();

        TableSchema billingOrders = registry.getWatchedTable(TableId.getTableId("billing.orders"));
        assertThat(billingOrders.getName()).isEqualTo("billing.orders");
        assertThat(billingOrders.getColumn("id")).isNotNull();
        assertThat(billingOrders.getColumn("amount")).isNotNull();
        assertThat(billingOrders.getColumn("status")).isNull();
    }

    @Test
    void testGetWatchedTableThrowsWhenTableNotFoundInRegistry() {
        SpannerSchema.SpannerSchemaBuilder schemaBuilder = SpannerSchema.builder();
        schemaBuilder.addPrimaryColumn("orders", "id");
        schemaBuilder.addColumn("orders", "id", "INT64", 1L, false, Dialect.GOOGLE_STANDARD_SQL);

        ChangeStreamSchema allStream = ChangeStreamSchema.builder()
                .name("all_stream")
                .allTables(true)
                .build();

        SchemaDao schemaDao = mock(SchemaDao.class);
        when(schemaDao.getStream(any(), eq("all_stream"))).thenReturn(allStream);
        when(schemaDao.getSchema(any())).thenReturn(schemaBuilder.build());

        SchemaRegistry registry = new SchemaRegistry("all_stream", schemaDao, mock(Runnable.class));
        registry.init("task-0");

        IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> registry.getWatchedTable(TableId.getTableId("billing.orders")));
        assertThat(ex.getMessage()).contains("Table not found in schema registry: billing.orders");
    }

    @Test
    void testGetWatchedTableThrowsWhenTableNotWatchedByChangeStream() {
        SpannerSchema.SpannerSchemaBuilder schemaBuilder = SpannerSchema.builder();
        schemaBuilder.addPrimaryColumn("orders", "id");
        schemaBuilder.addColumn("orders", "id", "INT64", 1L, false, Dialect.GOOGLE_STANDARD_SQL);
        schemaBuilder.addPrimaryColumn("billing.orders", "id");
        schemaBuilder.addColumn("billing.orders", "id", "INT64", 1L, false, Dialect.GOOGLE_STANDARD_SQL);

        ChangeStreamSchema selectiveStream = ChangeStreamSchema.builder()
                .name("selective_stream")
                .allTables(false)
                .table("orders", true)
                .build();

        SchemaDao schemaDao = mock(SchemaDao.class);
        when(schemaDao.getStream(any(), eq("selective_stream"))).thenReturn(selectiveStream);
        when(schemaDao.getSchema(any(), any())).thenReturn(schemaBuilder.build());

        SchemaRegistry registry = new SchemaRegistry("selective_stream", schemaDao, mock(Runnable.class));
        registry.init("task-0");

        IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> registry.getWatchedTable(TableId.getTableId("billing.orders")));
        assertThat(ex.getMessage()).contains("Table not watched by change stream 'selective_stream': billing.orders");
    }
}
