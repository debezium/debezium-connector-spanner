/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.spanner;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.cloud.spanner.Dialect;

import io.debezium.config.Configuration;
import io.debezium.connector.spanner.util.Connection;
import io.debezium.connector.spanner.util.PartitionMode;

/**
 * Verifies named schema support for both GoogleSQL and PostgreSQL dialects across all partition modes.
 *
 * <p>This test is {@link RealSpannerCompatible}: when {@code -Dspanner.test.real=true} is
 * passed it runs against a real Cloud Spanner instance; otherwise it runs against the local
 * emulator.
 */
@RealSpannerCompatible
public class NamedSchemaIT extends AbstractSpannerConnectorIT {

    private static final Logger LOGGER = LoggerFactory.getLogger(NamedSchemaIT.class);

    @BeforeEach
    void clearTopics() {
        clearKafkaTopics();
    }

    @ParameterizedTest
    @MethodSource("partitionModesAndDialects")
    public void shouldStreamSameNamedTablesInDefaultAndNamedSchemaWithoutCollision(PartitionMode partitionMode, Dialect dialect)
            throws Exception {
        Connection connection = connectionFor(dialect, LOGGER);
        Configuration base = baseConfigFor(dialect);
        String schema = tableFor("billing", partitionMode, dialect);
        String defaultTable = tableFor("orders", partitionMode, dialect);
        String namedTable = schema + "." + defaultTable;
        String namedView = schema + "." + defaultTable + "_view";
        String stream = streamFor("namedSchemaAllStream", partitionMode, dialect);

        connection.createSchema(schema);
        connection.createTable(defaultTable, "(id INT64, status STRING(100)) PRIMARY KEY (id)");
        connection.createTable(namedTable, "(id INT64, amount INT64) PRIMARY KEY (id)");
        connection.createView(namedView, "SELECT t.id, t.amount FROM " + namedTable + " AS t");
        connection.createChangeStream(stream, partitionMode);
        try {
            final Configuration config = buildTestConfig(base, stream, defaultTable, partitionMode);
            String defaultTopic = getTopicName(config, defaultTable);
            String namedTopic = getTopicName(config, namedTable);

            initializeConnectorTestFramework();
            start(SpannerConnector.class, config);
            assertConnectorIsRunning();

            connection.executeUpdate("INSERT INTO " + defaultTable + "(id, status) VALUES (1, 'open')");
            connection.executeUpdate("INSERT INTO " + namedTable + "(id, amount) VALUES (1, 500)");
            connection.executeUpdate("UPDATE " + namedTable + " SET amount = 750 WHERE id = 1");
            connection.executeUpdate("DELETE FROM " + namedTable + " WHERE id = 1");

            Map<String, List<SourceRecord>> recordsByTopic = awaitRecords(
                    new HashMap<>(),
                    m -> hasOp(m, defaultTopic, "c")
                            && hasOp(m, namedTopic, "c")
                            && hasOp(m, namedTopic, "u")
                            && hasDeleteWithTombstone(m, namedTopic),
                    recordTimeoutFor(partitionMode));

            List<SourceRecord> defaultRecords = recordsByTopic.getOrDefault(defaultTopic, List.of());
            assertThat(defaultRecords).isNotEmpty();
            Struct defaultValue = firstOp(defaultRecords, "c");
            assertThat(defaultValue.getStruct("source").getString("table")).isEqualTo(defaultTable);
            assertThat(defaultValue.getStruct("after").getString("status")).isEqualTo("open");
            assertThat(defaultValue.getStruct("after").schema().field("amount")).isNull();

            List<SourceRecord> namedRecords = recordsByTopic.getOrDefault(namedTopic, List.of());
            // insert + update + delete + tombstone (tolerate at-least-once boundary redeliveries)
            assertThat(namedRecords).hasSizeGreaterThanOrEqualTo(4);

            Struct namedInsert = firstOp(namedRecords, "c");
            assertThat(namedInsert.getStruct("source").getString("table")).isEqualTo(namedTable);
            assertThat(namedInsert.getStruct("after").getInt64("amount")).isEqualTo(500L);
            assertThat(namedInsert.getStruct("after").schema().field("status")).isNull();

            Struct namedUpdate = firstOp(namedRecords, "u");
            assertThat(namedUpdate.getStruct("after").getInt64("amount")).isEqualTo(750L);

            Struct namedDelete = firstOp(namedRecords, "d");
            assertThat(namedDelete.getStruct("before").getInt64("amount")).isEqualTo(750L);
            assertThat(hasTombstoneAfter(namedRecords, firstOpIndex(namedRecords, "d"))).isTrue();

            stopConnector();
            assertConnectorNotRunning();
        }
        finally {
            stopConnector();
            connection.dropChangeStream(stream);
            connection.dropView(namedView);
            connection.dropTable(namedTable);
            connection.dropTable(defaultTable);
            connection.dropSchema(schema);
        }
    }

    @ParameterizedTest
    @MethodSource("partitionModesAndDialects")
    public void shouldStreamSelectiveChangeStreamWatchingColumnsAcrossDefaultAndNamedSchemas(PartitionMode partitionMode, Dialect dialect)
            throws Exception {
        Connection connection = connectionFor(dialect, LOGGER);
        Configuration base = baseConfigFor(dialect);
        String schema = tableFor("sales", partitionMode, dialect);
        String defaultTable = tableFor("items", partitionMode, dialect);
        String namedTable = schema + "." + defaultTable;
        String stream = streamFor("namedSchemaSelectiveStream", partitionMode, dialect);

        String tableParams = "(id INT64, col_a STRING(100), col_b STRING(100)) PRIMARY KEY (id)";
        connection.createSchema(schema);
        connection.createTable(defaultTable, tableParams);
        connection.createTable(namedTable, tableParams);
        connection.createChangeStream(stream, partitionMode, defaultTable + "(col_a)", namedTable + "(col_b)");
        try {
            final Configuration config = buildTestConfig(base, stream, defaultTable, partitionMode);
            String defaultTopic = getTopicName(config, defaultTable);
            String namedTopic = getTopicName(config, namedTable);

            initializeConnectorTestFramework();
            start(SpannerConnector.class, config);
            assertConnectorIsRunning();

            connection.executeUpdate("INSERT INTO " + defaultTable + "(id, col_a, col_b) VALUES (1, 'a1', 'b1')");
            connection.executeUpdate("INSERT INTO " + namedTable + "(id, col_a, col_b) VALUES (1, 'a2', 'b2')");

            Map<String, List<SourceRecord>> recordsByTopic = awaitRecords(
                    new HashMap<>(),
                    m -> hasOp(m, defaultTopic, "c") && hasOp(m, namedTopic, "c"),
                    recordTimeoutFor(partitionMode));

            List<SourceRecord> defaultRecords = recordsByTopic.getOrDefault(defaultTopic, List.of());
            assertThat(defaultRecords).isNotEmpty();
            Struct defaultAfter = firstOp(defaultRecords, "c").getStruct("after");
            assertThat(defaultAfter.getString("col_a")).isEqualTo("a1");
            assertThat(defaultAfter.schema().field("col_b")).isNull();

            List<SourceRecord> namedRecords = recordsByTopic.getOrDefault(namedTopic, List.of());
            assertThat(namedRecords).isNotEmpty();
            Struct namedAfter = firstOp(namedRecords, "c").getStruct("after");
            assertThat(namedAfter.getString("col_b")).isEqualTo("b2");
            assertThat(namedAfter.schema().field("col_a")).isNull();

            stopConnector();
            assertConnectorNotRunning();
        }
        finally {
            stopConnector();
            connection.dropChangeStream(stream);
            connection.dropTable(namedTable);
            connection.dropTable(defaultTable);
            connection.dropSchema(schema);
        }
    }

    @ParameterizedTest
    @MethodSource("partitionModesAndDialects")
    public void shouldFilterNamedSchemaTablesWithTableIncludeList(PartitionMode partitionMode, Dialect dialect) throws Exception {
        Connection connection = connectionFor(dialect, LOGGER);
        Configuration base = baseConfigFor(dialect);
        String schema = tableFor("finance", partitionMode, dialect);
        String defaultTable = tableFor("ledger", partitionMode, dialect);
        String namedTable = schema + "." + defaultTable;
        String stream = streamFor("namedSchemaFilterStream", partitionMode, dialect);

        String tableParams = "(id INT64, label STRING(100)) PRIMARY KEY (id)";
        connection.createSchema(schema);
        connection.createTable(defaultTable, tableParams);
        connection.createTable(namedTable, tableParams);
        connection.createChangeStream(stream, partitionMode);
        try {
            final Configuration config = Configuration.copy(buildTestConfig(base, stream, defaultTable, partitionMode))
                    .with("table.include.list", namedTable.replace(".", "\\."))
                    .build();
            String defaultTopic = getTopicName(config, defaultTable);
            String namedTopic = getTopicName(config, namedTable);

            initializeConnectorTestFramework();
            start(SpannerConnector.class, config);
            assertConnectorIsRunning();

            connection.executeUpdate("INSERT INTO " + defaultTable + "(id, label) VALUES (1, 'default-row')");
            connection.executeUpdate("INSERT INTO " + namedTable + "(id, label) VALUES (1, 'named-row')");

            Map<String, List<SourceRecord>> recordsByTopic = awaitRecords(
                    new HashMap<>(),
                    m -> hasOp(m, namedTopic, "c"),
                    recordTimeoutFor(partitionMode));

            assertThat(recordsByTopic.getOrDefault(defaultTopic, List.of())).isEmpty();

            List<SourceRecord> namedRecords = recordsByTopic.getOrDefault(namedTopic, List.of());
            assertThat(namedRecords).isNotEmpty();
            Struct namedAfter = firstOp(namedRecords, "c").getStruct("after");
            assertThat(namedAfter.getString("label")).isEqualTo("named-row");

            stopConnector();
            assertConnectorNotRunning();
        }
        finally {
            stopConnector();
            connection.dropChangeStream(stream);
            connection.dropTable(namedTable);
            connection.dropTable(defaultTable);
            connection.dropSchema(schema);
        }
    }

    @ParameterizedTest
    @MethodSource("partitionModesAndDialects")
    public void shouldCaptureNamedSchemaTableCreatedMidStream(PartitionMode partitionMode, Dialect dialect) throws Exception {
        Connection connection = connectionFor(dialect, LOGGER);
        Configuration base = baseConfigFor(dialect);
        String schema = tableFor("dynamic", partitionMode, dialect);
        String initialTable = tableFor("seed_tbl", partitionMode, dialect);
        String lateNamedTable = schema + "." + tableFor("late_tbl", partitionMode, dialect);
        String stream = streamFor("namedSchemaMidStream", partitionMode, dialect);

        String tableParams = "(id INT64, note STRING(100)) PRIMARY KEY (id)";
        connection.createSchema(schema);
        connection.createTable(initialTable, tableParams);
        connection.createChangeStream(stream, partitionMode);
        try {
            final Configuration config = buildTestConfig(base, stream, initialTable, partitionMode);
            String initialTopic = getTopicName(config, initialTable);
            String lateNamedTopic = getTopicName(config, lateNamedTable);
            Duration timeout = recordTimeoutFor(partitionMode);
            Map<String, List<SourceRecord>> recordsByTopic = new HashMap<>();

            initializeConnectorTestFramework();
            start(SpannerConnector.class, config);
            assertConnectorIsRunning();

            // Seed initial record so SchemaRegistry is initialized before the named-schema table exists.
            connection.executeUpdate("INSERT INTO " + initialTable + "(id, note) VALUES (1, 'initial')");
            awaitRecords(recordsByTopic, m -> hasOp(m, initialTopic, "c"), timeout);
            assertThat(recordsByTopic.getOrDefault(initialTopic, List.of())).isNotEmpty();

            // Create a new table inside the named schema while streaming is active.
            connection.createTable(lateNamedTable, tableParams);
            connection.executeUpdate("INSERT INTO " + lateNamedTable + "(id, note) VALUES (2, 'created-mid-stream')");

            awaitRecords(recordsByTopic, m -> hasOp(m, lateNamedTopic, "c"), timeout);
            List<SourceRecord> namedRecords = recordsByTopic.getOrDefault(lateNamedTopic, List.of());
            assertThat(namedRecords).isNotEmpty();
            Struct lateValue = firstOp(namedRecords, "c");
            assertThat(lateValue.getStruct("source").getString("table")).isEqualTo(lateNamedTable);
            assertThat(lateValue.getStruct("after").getString("note")).isEqualTo("created-mid-stream");

            stopConnector();
            assertConnectorNotRunning();
        }
        finally {
            stopConnector();
            connection.dropChangeStream(stream);
            connection.dropTable(lateNamedTable);
            connection.dropTable(initialTable);
            connection.dropSchema(schema);
        }
    }

    private Duration recordTimeoutFor(PartitionMode partitionMode) {
        long seconds = partitionMode == PartitionMode.MUTABLE_KEY_RANGE ? 120L : waitTimeForRecords();
        return Duration.ofSeconds(Math.max(waitTimeForRecords(), seconds));
    }

    private Map<String, List<SourceRecord>> awaitRecords(Map<String, List<SourceRecord>> collected,
                                                         Predicate<Map<String, List<SourceRecord>>> condition,
                                                         Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.test(collected)) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMs <= 0) {
                break;
            }
            if (waitForAvailableRecords(Math.min(remainingMs, 5_000L), TimeUnit.MILLISECONDS)) {
                consumeAvailableRecords(record -> collected
                        .computeIfAbsent(record.topic(), k -> new ArrayList<>())
                        .add(record));
            }
        }
        return collected;
    }

    private static boolean hasOp(Map<String, List<SourceRecord>> recordsByTopic, String topic, String op) {
        List<SourceRecord> records = recordsByTopic.get(topic);
        if (records == null) {
            return false;
        }
        return records.stream()
                .filter(r -> r.value() != null)
                .map(r -> (Struct) r.value())
                .anyMatch(s -> op.equals(s.getString("op")));
    }

    private static boolean hasDeleteWithTombstone(Map<String, List<SourceRecord>> recordsByTopic, String topic) {
        List<SourceRecord> records = recordsByTopic.get(topic);
        if (records == null) {
            return false;
        }
        for (int i = 0; i < records.size(); i++) {
            SourceRecord r = records.get(i);
            if (r.value() != null && "d".equals(((Struct) r.value()).getString("op"))) {
                return hasTombstoneAfter(records, i);
            }
        }
        return false;
    }

    private static Struct firstOp(List<SourceRecord> records, String op) {
        return records.stream()
                .filter(r -> r.value() != null)
                .map(r -> (Struct) r.value())
                .filter(s -> op.equals(s.getString("op")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No " + op + " record found"));
    }

    private static int firstOpIndex(List<SourceRecord> records, String op) {
        for (int i = 0; i < records.size(); i++) {
            SourceRecord r = records.get(i);
            if (r.value() != null && op.equals(((Struct) r.value()).getString("op"))) {
                return i;
            }
        }
        throw new AssertionError("No " + op + " record found");
    }

    private static boolean hasTombstoneAfter(List<SourceRecord> records, int afterIndex) {
        for (int i = afterIndex + 1; i < records.size(); i++) {
            if (records.get(i).value() == null) {
                return true;
            }
        }
        return false;
    }
}
