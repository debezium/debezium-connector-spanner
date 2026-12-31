/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.spanner.db.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.AsyncResultSet;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.ForwardingAsyncResultSet;
import com.google.cloud.spanner.ReadOnlyTransaction;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.SpannerException;
import com.google.cloud.spanner.Statement;

import io.debezium.connector.spanner.db.metadata.TableId;
import io.debezium.connector.spanner.db.model.schema.ChangeStreamSchema;
import io.debezium.connector.spanner.db.model.schema.SpannerSchema;
import io.debezium.connector.spanner.db.model.schema.TableSchema;

class SchemaDaoTest {

    @Test
    void testGetSchema() throws SpannerException {
        AsyncResultSet asyncResultSet = mock(AsyncResultSet.class);
        when(asyncResultSet.getBoolean(anyInt())).thenReturn(true);
        when(asyncResultSet.getString(anyInt())).thenReturn("String");
        when(asyncResultSet.getLong(anyInt())).thenReturn(1L);
        when(asyncResultSet.next()).thenReturn(true).thenReturn(true).thenReturn(false);
        new ForwardingAsyncResultSet(new ForwardingAsyncResultSet(
                new ForwardingAsyncResultSet(new ForwardingAsyncResultSet(new ForwardingAsyncResultSet(asyncResultSet)))));

        DatabaseClient databaseClient = mock(DatabaseClient.class);
        ReadOnlyTransaction readOnlyTransaction = mock(ReadOnlyTransaction.class);
        when(databaseClient.readOnlyTransaction(any())).thenReturn(readOnlyTransaction);
        when(databaseClient.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);

        ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getString(0)).thenReturn("tableName");
        when(resultSet.getString(1)).thenReturn("columnName");
        when(resultSet.getString(2)).thenReturn("BOOL");
        when(resultSet.getLong(3)).thenReturn(10L);
        when(resultSet.getBoolean(4)).thenReturn(true);
        when(resultSet.getBoolean(5)).thenReturn(true);
        when(resultSet.next()).thenReturn(true).thenReturn(false).thenReturn(true).thenReturn(false);
        when(readOnlyTransaction.executeQuery(any())).thenReturn(resultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        SpannerSchema schema = schemaDao.getSchema(Timestamp.ofTimeMicroseconds(1L));
        assertFalse(schema.getAllTables().isEmpty());
        assertEquals(1, schema.getAllTables().size());
        assertEquals("tableName", schema.getAllTables().iterator().next().getTableName());
    }

    @Test
    void testGetStream() throws SpannerException {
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
        ChangeStreamSchema actualStream = schemaDao.getStream(Timestamp.ofTimeMicroseconds(1L), "Stream Name");

        assertEquals("Stream Name", actualStream.getName());
        assertTrue(actualStream.isWatchedAllTables());
        verify(databaseClient).readOnlyTransaction(any());
        verify(readOnlyTransaction).executeQuery(any());
        verify(readOnlyTransaction).close();
        verify(asyncResultSet, atLeast(1)).next();
        verify(asyncResultSet, atLeast(1)).getBoolean(anyInt());
    }

    @Test
    void testIsMutableKeyRangeChangeStream() throws SpannerException {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        ReadOnlyTransaction readOnlyTransaction = mock(ReadOnlyTransaction.class);
        when(databaseClient.readOnlyTransaction()).thenReturn(readOnlyTransaction);

        ResultSet resultSet = mock(ResultSet.class);
        when(readOnlyTransaction.executeQuery(any())).thenReturn(resultSet);
        when(resultSet.next()).thenReturn(true).thenReturn(false);
        when(resultSet.getString(0)).thenReturn("partition_mode");
        when(resultSet.getString(1)).thenReturn("MUTABLE_KEY_RANGE");

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        boolean actual = schemaDao.isMutableKeyRangeChangeStream("someStream");
        assertTrue(actual);

        verify(databaseClient).readOnlyTransaction();
        verify(readOnlyTransaction).executeQuery(any());
    }

    @Test
    void testIsNotMutableKeyRangeChangeStream() throws SpannerException {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        ReadOnlyTransaction readOnlyTransaction = mock(ReadOnlyTransaction.class);
        when(databaseClient.readOnlyTransaction()).thenReturn(readOnlyTransaction);

        ResultSet resultSet = mock(ResultSet.class);
        when(readOnlyTransaction.executeQuery(any())).thenReturn(resultSet);
        when(resultSet.next()).thenReturn(true).thenReturn(false);
        when(resultSet.getString(0)).thenReturn("some_other_option");
        when(resultSet.getString(1)).thenReturn("SOME_VALUE");

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        boolean actual = schemaDao.isMutableKeyRangeChangeStream("someStream");
        assertFalse(actual);

        verify(databaseClient).readOnlyTransaction();
        verify(readOnlyTransaction).executeQuery(any());
    }

    @Test
    void testValidatePlacementTvfNamesEmptyListIsNoOp() throws SpannerException {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        SchemaDao schemaDao = new SchemaDao(databaseClient);

        assertDoesNotThrow(() -> schemaDao.validatePlacementTvfNames("Foo", List.of()));

        verify(databaseClient, org.mockito.Mockito.never()).readOnlyTransaction();
    }

    @Test
    void testValidatePlacementTvfNamesGoogleSqlSuccess() throws SpannerException {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
        ReadOnlyTransaction readOnlyTransaction = mock(ReadOnlyTransaction.class);
        when(databaseClient.readOnlyTransaction()).thenReturn(readOnlyTransaction);

        ResultSet optionsResultSet = mock(ResultSet.class);
        when(optionsResultSet.next()).thenReturn(true, false);
        when(optionsResultSet.getString(0)).thenReturn("per_placement_tvf");
        when(optionsResultSet.getString(1)).thenReturn("true");

        ResultSet routinesResultSet = mock(ResultSet.class);
        when(routinesResultSet.next()).thenReturn(true, true, false);
        when(routinesResultSet.getString(0)).thenReturn("READ_Foo_US", "READ_Foo_EU");

        when(readOnlyTransaction.executeQuery(any())).thenReturn(optionsResultSet, routinesResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        assertDoesNotThrow(() -> schemaDao.validatePlacementTvfNames("Foo", List.of("READ_Foo_US", "READ_Foo_EU")));
    }

    @Test
    void testValidatePlacementTvfNamesPostgresFoldsUnquotedNameToLowercase() throws SpannerException {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.POSTGRESQL);
        ReadOnlyTransaction readOnlyTransaction = mock(ReadOnlyTransaction.class);
        when(databaseClient.readOnlyTransaction()).thenReturn(readOnlyTransaction);

        ResultSet optionsResultSet = mock(ResultSet.class);
        when(optionsResultSet.next()).thenReturn(true, true, false);
        when(optionsResultSet.getString(0)).thenReturn("per_placement_tvf", "partition_mode");
        when(optionsResultSet.getString(1)).thenReturn("true", "MUTABLE_KEY_RANGE");

        ResultSet routinesResultSet = mock(ResultSet.class);
        when(routinesResultSet.next()).thenReturn(true, false);
        when(routinesResultSet.getString(0)).thenReturn("read_proto_bytes_foo_us");

        when(readOnlyTransaction.executeQuery(any())).thenReturn(optionsResultSet, routinesResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        assertDoesNotThrow(() -> schemaDao.validatePlacementTvfNames("foo",
                List.of("READ_PROTO_BYTES_FOO_US")));
        verify(readOnlyTransaction, times(2)).executeQuery(any());
    }

    @Test
    void testValidatePlacementTvfNamesPostgresSuccessWithQuoting() throws SpannerException {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.POSTGRESQL);
        ReadOnlyTransaction readOnlyTransaction = mock(ReadOnlyTransaction.class);
        when(databaseClient.readOnlyTransaction()).thenReturn(readOnlyTransaction);

        ResultSet optionsResultSet = mock(ResultSet.class);
        when(optionsResultSet.next()).thenReturn(true, true, false);
        when(optionsResultSet.getString(0)).thenReturn("per_placement_tvf", "partition_mode");
        when(optionsResultSet.getString(1)).thenReturn("true", "MUTABLE_KEY_RANGE");

        ResultSet routinesResultSet = mock(ResultSet.class);
        when(routinesResultSet.next()).thenReturn(true, false);
        when(routinesResultSet.getString(0)).thenReturn("Read_Proto_Bytes_Foo_US");

        when(readOnlyTransaction.executeQuery(any())).thenReturn(optionsResultSet, routinesResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        assertDoesNotThrow(() -> schemaDao.validatePlacementTvfNames("foo",
                List.of("\"spanner\".\"Read_Proto_Bytes_Foo_US\"")));
    }

    @Test
    void testValidatePlacementTvfNamesNotAssociatedWithChangeStream() throws SpannerException {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
        ReadOnlyTransaction readOnlyTransaction = mock(ReadOnlyTransaction.class);
        when(databaseClient.readOnlyTransaction()).thenReturn(readOnlyTransaction);

        ResultSet optionsResultSet = mock(ResultSet.class);
        when(optionsResultSet.next()).thenReturn(true, false);
        when(optionsResultSet.getString(0)).thenReturn("per_placement_tvf");
        when(optionsResultSet.getString(1)).thenReturn("true");

        // The TVF exists as a routine, but it belongs to a different change stream ("Other"),
        // not the one ("Foo") it was configured for.
        ResultSet routinesResultSet = mock(ResultSet.class);
        when(routinesResultSet.next()).thenReturn(true, false);
        when(routinesResultSet.getString(0)).thenReturn("READ_Other_US");

        when(readOnlyTransaction.executeQuery(any())).thenReturn(optionsResultSet, routinesResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        assertThrows(IllegalArgumentException.class,
                () -> schemaDao.validatePlacementTvfNames("Foo", List.of("READ_Other_US")));
    }

    @Test
    void testValidatePlacementTvfNamesTvfDoesNotExist() throws SpannerException {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
        ReadOnlyTransaction readOnlyTransaction = mock(ReadOnlyTransaction.class);
        when(databaseClient.readOnlyTransaction()).thenReturn(readOnlyTransaction);

        ResultSet optionsResultSet = mock(ResultSet.class);
        when(optionsResultSet.next()).thenReturn(true, false);
        when(optionsResultSet.getString(0)).thenReturn("per_placement_tvf");
        when(optionsResultSet.getString(1)).thenReturn("true");

        ResultSet routinesResultSet = mock(ResultSet.class);
        when(routinesResultSet.next()).thenReturn(false);

        when(readOnlyTransaction.executeQuery(any())).thenReturn(optionsResultSet, routinesResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        assertThrows(IllegalArgumentException.class,
                () -> schemaDao.validatePlacementTvfNames("Foo", List.of("READ_Foo_US")));
    }

    @Test
    void testValidatePlacementTvfNamesOptionNotEnabled() throws SpannerException {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
        ReadOnlyTransaction readOnlyTransaction = mock(ReadOnlyTransaction.class);
        when(databaseClient.readOnlyTransaction()).thenReturn(readOnlyTransaction);

        ResultSet optionsResultSet = mock(ResultSet.class);
        when(optionsResultSet.next()).thenReturn(false);

        when(readOnlyTransaction.executeQuery(any())).thenReturn(optionsResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        assertThrows(IllegalArgumentException.class,
                () -> schemaDao.validatePlacementTvfNames("Foo", List.of("READ_Foo_US")));
    }

    @Test
    void testGetSchemaGoogleSqlUnfilteredQueriesNamedSchemasAndBaseTables() {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        ReadOnlyTransaction tx = mock(ReadOnlyTransaction.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
        when(databaseClient.readOnlyTransaction(any())).thenReturn(tx);

        ResultSet emptyResultSet = mock(ResultSet.class);
        when(emptyResultSet.next()).thenReturn(false);
        when(tx.executeQuery(any())).thenReturn(emptyResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        schemaDao.getSchema(Timestamp.ofTimeMicroseconds(1L));

        ArgumentCaptor<Statement> captor = ArgumentCaptor.forClass(Statement.class);
        verify(tx, times(2)).executeQuery(captor.capture());

        Statement columnsStmt = captor.getAllValues().get(0);
        assertThat(columnsStmt.getSql())
                .contains("IF(c.table_schema = '', c.table_name, CONCAT(c.table_schema, '.', c.table_name)) AS table_name")
                .contains("INNER JOIN")
                .contains("information_schema.TABLES t")
                .contains("t.table_type = 'BASE TABLE'")
                .contains("UPPER(c.table_schema) NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS')")
                .doesNotContain("UNNEST(@tables)");
        assertThat(columnsStmt.getParameters()).doesNotContainKey("tables");

        Statement pkStmt = captor.getAllValues().get(1);
        assertThat(pkStmt.getSql())
                .contains("IF(table_schema = '', table_name, CONCAT(table_schema, '.', table_name)) AS table_name")
                .contains("index_name = 'PRIMARY_KEY'")
                .contains("UPPER(table_schema) NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS')")
                .doesNotContain("UNNEST(@tables)");
        assertThat(pkStmt.getParameters()).doesNotContainKey("tables");
    }

    @Test
    void testGetSchemaGoogleSqlFilteredByQualifiedTables() {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        ReadOnlyTransaction tx = mock(ReadOnlyTransaction.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
        when(databaseClient.readOnlyTransaction(any())).thenReturn(tx);

        ResultSet emptyResultSet = mock(ResultSet.class);
        when(emptyResultSet.next()).thenReturn(false);
        when(tx.executeQuery(any())).thenReturn(emptyResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        schemaDao.getSchema(Timestamp.ofTimeMicroseconds(1L), List.of("orders", "billing.orders"));

        ArgumentCaptor<Statement> captor = ArgumentCaptor.forClass(Statement.class);
        verify(tx, times(2)).executeQuery(captor.capture());

        Statement columnsStmt = captor.getAllValues().get(0);
        assertThat(columnsStmt.getSql())
                .contains("AND (IF(c.table_schema = '', c.table_name, CONCAT(c.table_schema, '.', c.table_name))) IN UNNEST(@tables)");
        assertThat(columnsStmt.getParameters().get("tables").getStringArray())
                .containsExactly("orders", "billing.orders");

        Statement pkStmt = captor.getAllValues().get(1);
        assertThat(pkStmt.getSql())
                .contains("AND (IF(table_schema = '', table_name, CONCAT(table_schema, '.', table_name))) IN UNNEST(@tables)");
        assertThat(pkStmt.getParameters().get("tables").getStringArray())
                .containsExactly("orders", "billing.orders");
    }

    @Test
    void testGetSchemaPostgresUnfilteredQueriesNamedSchemasAndBaseTables() {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        ReadOnlyTransaction tx = mock(ReadOnlyTransaction.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.POSTGRESQL);
        when(databaseClient.readOnlyTransaction(any())).thenReturn(tx);

        ResultSet emptyResultSet = mock(ResultSet.class);
        when(emptyResultSet.next()).thenReturn(false);
        when(tx.executeQuery(any())).thenReturn(emptyResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        schemaDao.getSchema(Timestamp.ofTimeMicroseconds(1L));

        ArgumentCaptor<Statement> captor = ArgumentCaptor.forClass(Statement.class);
        verify(tx, times(2)).executeQuery(captor.capture());

        Statement columnsStmt = captor.getAllValues().get(0);
        assertThat(columnsStmt.getSql())
                .contains("CASE WHEN c.table_schema = 'public' THEN c.table_name ELSE c.table_schema || '.' || c.table_name END AS table_name")
                .contains("INNER JOIN")
                .contains("information_schema.tables t")
                .contains("t.table_type = 'BASE TABLE'")
                .contains("LOWER(c.table_schema) NOT IN ('pg_catalog', 'information_schema', 'spanner_sys', 'spanner')")
                .doesNotContain("= ANY(Array[");

        Statement pkStmt = captor.getAllValues().get(1);
        assertThat(pkStmt.getSql())
                .contains("CASE WHEN table_schema = 'public' THEN table_name ELSE table_schema || '.' || table_name END AS table_name")
                .contains("index_name = 'PRIMARY_KEY'")
                .contains("LOWER(table_schema) NOT IN ('pg_catalog', 'information_schema', 'spanner_sys', 'spanner')")
                .doesNotContain("= ANY(Array[");
    }

    @Test
    void testGetSchemaPostgresFilteredByQualifiedTables() {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        ReadOnlyTransaction tx = mock(ReadOnlyTransaction.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.POSTGRESQL);
        when(databaseClient.readOnlyTransaction(any())).thenReturn(tx);

        ResultSet emptyResultSet = mock(ResultSet.class);
        when(emptyResultSet.next()).thenReturn(false);
        when(tx.executeQuery(any())).thenReturn(emptyResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        schemaDao.getSchema(Timestamp.ofTimeMicroseconds(1L), List.of("orders", "billing.orders"));

        ArgumentCaptor<Statement> captor = ArgumentCaptor.forClass(Statement.class);
        verify(tx, times(2)).executeQuery(captor.capture());

        Statement columnsStmt = captor.getAllValues().get(0);
        assertThat(columnsStmt.getSql())
                .contains(
                        "AND (CASE WHEN c.table_schema = 'public' THEN c.table_name ELSE c.table_schema || '.' || c.table_name END) = ANY(Array['orders','billing.orders'])");

        Statement pkStmt = captor.getAllValues().get(1);
        assertThat(pkStmt.getSql())
                .contains("AND (CASE WHEN table_schema = 'public' THEN table_name ELSE table_schema || '.' || table_name END) = ANY(Array['orders','billing.orders'])");
    }

    @Test
    void testGetSchemaBuildsDistinctDefaultAndNamedSchemaTables() {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        ReadOnlyTransaction tx = mock(ReadOnlyTransaction.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
        when(databaseClient.readOnlyTransaction(any())).thenReturn(tx);

        ResultSet columnsResultSet = mock(ResultSet.class);
        when(columnsResultSet.next()).thenReturn(true, true, true, true, false);
        when(columnsResultSet.getString(0)).thenReturn("orders", "orders", "billing.orders", "billing.orders");
        when(columnsResultSet.getString(1)).thenReturn("id", "status", "order_id", "amount");
        when(columnsResultSet.getString(2)).thenReturn("INT64", "STRING(64)", "INT64", "NUMERIC");
        when(columnsResultSet.getLong(3)).thenReturn(1L, 2L, 1L, 2L);
        when(columnsResultSet.getBoolean(4)).thenReturn(false, true, false, true);

        ResultSet pkResultSet = mock(ResultSet.class);
        when(pkResultSet.next()).thenReturn(true, true, false);
        when(pkResultSet.getString(0)).thenReturn("orders", "billing.orders");
        when(pkResultSet.getString(1)).thenReturn("id", "order_id");

        when(tx.executeQuery(any())).thenReturn(columnsResultSet, pkResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        SpannerSchema schema = schemaDao.getSchema(Timestamp.ofTimeMicroseconds(1L));

        assertThat(schema.getAllTables())
                .containsExactlyInAnyOrder(TableId.getTableId("orders"), TableId.getTableId("billing.orders"));

        TableSchema defaultOrders = schema.getTable(TableId.getTableId("orders"));
        assertThat(defaultOrders.getColumn("id").isPrimaryKey()).isTrue();
        assertThat(defaultOrders.getColumn("status").isPrimaryKey()).isFalse();
        assertThat(defaultOrders.getColumn("amount")).isNull();

        TableSchema billingOrders = schema.getTable(TableId.getTableId("billing.orders"));
        assertThat(billingOrders.getColumn("order_id").isPrimaryKey()).isTrue();
        assertThat(billingOrders.getColumn("amount").isPrimaryKey()).isFalse();
        assertThat(billingOrders.getColumn("status")).isNull();
    }

    @Test
    void testGetStreamGoogleSqlJoinsOnTableSchemaAndQualifiesTableName() {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        ReadOnlyTransaction tx = mock(ReadOnlyTransaction.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
        when(databaseClient.readOnlyTransaction(any())).thenReturn(tx);

        ResultSet streamResultSet = mock(ResultSet.class);
        when(streamResultSet.next()).thenReturn(true, true, false);
        when(streamResultSet.getBoolean(0)).thenReturn(false, false);
        when(streamResultSet.getString(1)).thenReturn("orders", "billing.orders");
        when(streamResultSet.getBoolean(2)).thenReturn(false, false);
        when(streamResultSet.getString(3)).thenReturn("status", "amount");
        when(tx.executeQuery(any())).thenReturn(streamResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        ChangeStreamSchema stream = schemaDao.getStream(Timestamp.ofTimeMicroseconds(1L), "SelectiveStream");

        ArgumentCaptor<Statement> captor = ArgumentCaptor.forClass(Statement.class);
        verify(tx).executeQuery(captor.capture());

        assertThat(captor.getValue().getSql())
                .contains("IF(cst.table_schema = '', cst.table_name, CONCAT(cst.table_schema, '.', cst.table_name)) AS table_name")
                .contains("and csc.table_schema = cst.table_schema")
                .contains("and csc.table_name = cst.table_name");

        assertThat(stream.isWatchedAllTables()).isFalse();
        assertThat(stream.getTables()).containsExactlyInAnyOrder("orders", "billing.orders");
        assertThat(stream.getTable("orders").hasColumn("status")).isTrue();
        assertThat(stream.getTable("orders").hasColumn("amount")).isFalse();
        assertThat(stream.getTable("billing.orders").hasColumn("amount")).isTrue();
        assertThat(stream.getTable("billing.orders").hasColumn("status")).isFalse();
    }

    @Test
    void testGetStreamPostgresJoinsOnTableSchemaAndQualifiesTableName() {
        DatabaseClient databaseClient = mock(DatabaseClient.class);
        ReadOnlyTransaction tx = mock(ReadOnlyTransaction.class);
        when(databaseClient.getDialect()).thenReturn(Dialect.POSTGRESQL);
        when(databaseClient.readOnlyTransaction(any())).thenReturn(tx);

        ResultSet streamResultSet = mock(ResultSet.class);
        when(streamResultSet.next()).thenReturn(true, false);
        when(streamResultSet.getBoolean(0)).thenReturn(false);
        when(streamResultSet.getString(1)).thenReturn("billing.orders");
        when(streamResultSet.getBoolean(2)).thenReturn(true);
        when(tx.executeQuery(any())).thenReturn(streamResultSet);

        SchemaDao schemaDao = new SchemaDao(databaseClient);
        ChangeStreamSchema stream = schemaDao.getStream(Timestamp.ofTimeMicroseconds(1L), "SelectiveStream");

        ArgumentCaptor<Statement> captor = ArgumentCaptor.forClass(Statement.class);
        verify(tx).executeQuery(captor.capture());

        assertThat(captor.getValue().getSql())
                .contains("CASE WHEN cst.table_schema = 'public' THEN cst.table_name ELSE cst.table_schema || '.' || cst.table_name END AS table_name")
                .contains("and csc.table_schema = cst.table_schema")
                .contains("and csc.table_name = cst.table_name");

        assertThat(stream.getTables()).containsExactly("billing.orders");
        assertThat(stream.getTable("billing.orders").hasColumn("any_col")).isTrue();
    }
}