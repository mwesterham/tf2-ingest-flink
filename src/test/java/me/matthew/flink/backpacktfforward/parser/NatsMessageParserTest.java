package me.matthew.flink.backpacktfforward.parser;

import me.matthew.flink.backpacktfforward.model.ListingUpdate;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.metrics.groups.OperatorMetricGroup;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static me.matthew.flink.backpacktfforward.metrics.Metrics.NATS_MESSAGES_PARSED_FAILED;
import static me.matthew.flink.backpacktfforward.metrics.Metrics.NATS_MESSAGES_PARSED_SUCCESS;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for NatsMessageParser's error handling: bad messages are skipped and
 * counted, but a failure downstream of collect() (the sinks are chained into
 * the same task) must propagate so Flink restarts the task.
 */
public class NatsMessageParserTest {

    private final Map<String, Counter> counters = new HashMap<>();
    private final List<ListingUpdate> collected = new ArrayList<>();
    private NatsMessageParser parser;

    private final Collector<ListingUpdate> out = collector(collected);

    @BeforeEach
    void setUp() throws Exception {
        RuntimeContext ctx = mock(RuntimeContext.class);
        OperatorMetricGroup metrics = mock(OperatorMetricGroup.class);
        when(ctx.getMetricGroup()).thenReturn(metrics);
        when(metrics.counter(anyString())).thenAnswer(i ->
                counters.computeIfAbsent(i.getArgument(0), k -> new SimpleCounter()));
        parser = new NatsMessageParser();
        parser.setRuntimeContext(ctx);
        parser.open(new Configuration());
    }

    private static Collector<ListingUpdate> collector(List<ListingUpdate> into) {
        return new Collector<>() {
            @Override
            public void collect(ListingUpdate record) {
                into.add(record);
            }

            @Override
            public void close() {
            }
        };
    }

    private static String message(String data) {
        return "{\"data\":" + data + ",\"timestamp\":\"2026-12-07T00:00:00Z\"}";
    }

    private static String update(String id) {
        return "{\"event\":\"listing-update\",\"payload\":{\"id\":\"" + id + "\"}}";
    }

    private long failed() {
        return counters.get(NATS_MESSAGES_PARSED_FAILED).getCount();
    }

    private long succeeded() {
        return counters.get(NATS_MESSAGES_PARSED_SUCCESS).getCount();
    }

    @Test
    public void sinkErrorPropagates() {
        RuntimeException sinkError = new RuntimeException(new SQLException("conn reset", "08006"));
        Collector<ListingUpdate> failing = new Collector<>() {
            @Override
            public void collect(ListingUpdate record) {
                throw sinkError;
            }

            @Override
            public void close() {
            }
        };

        RuntimeException thrown = assertThrows(RuntimeException.class,
                () -> parser.flatMap(message("[" + update("a") + "]"), failing));

        assertSame(sinkError, thrown);
        assertEquals(0, failed());
    }

    @Test
    public void invalidJsonIsSkipped() {
        assertDoesNotThrow(() -> parser.flatMap("not json", out));

        assertTrue(collected.isEmpty());
        assertEquals(1, failed());
    }

    @Test
    public void wrongDataShapeIsSkipped() {
        assertDoesNotThrow(() -> parser.flatMap(message(update("a")), out));

        assertTrue(collected.isEmpty());
        assertEquals(1, failed());
    }

    @Test
    public void missingDataIsSkipped() {
        assertDoesNotThrow(() -> parser.flatMap("{}", out));
        assertDoesNotThrow(() -> parser.flatMap("null", out));

        assertTrue(collected.isEmpty());
        assertEquals(2, failed());
    }

    @Test
    public void validMessageEmitsAll() throws Exception {
        parser.flatMap(message("[" + update("a") + ",null," + update("b") + "]"), out);

        assertEquals(List.of("a", "b"), collected.stream().map(u -> u.getPayload().getId()).toList());
        assertEquals(1, succeeded());
        assertEquals(0, failed());
    }
}
