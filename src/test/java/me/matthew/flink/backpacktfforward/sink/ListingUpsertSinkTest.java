package me.matthew.flink.backpacktfforward.sink;

import me.matthew.flink.backpacktfforward.model.ListingUpdate;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.junit.jupiter.api.Test;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests for ListingUpsertSink: invalidReason, which drops rows the listings
 * table would reject, and the flush path, which bisects a batch that fails
 * with a row data error so one bad listing can't stall the whole batch.
 */
public class ListingUpsertSinkTest {

    /**
     * Minimal in-memory JDBC: records bound ids per batch, commits or rolls them back,
     * and lets each test decide whether executeBatch() fails for the ids it is given.
     */
    private static final class FakeJdbc {
        final Connection conn = mock(Connection.class);
        final PreparedStatement stmt = mock(PreparedStatement.class);
        final List<String> committed = new ArrayList<>();
        final List<List<String>> executed = new ArrayList<>();
        private final List<String> pending = new ArrayList<>();
        private final List<String> uncommitted = new ArrayList<>();
        private String currentId;
        /** Returns the exception to throw for this executeBatch() call, or null to succeed. */
        Function<List<String>, SQLException> failer = ids -> null;

        FakeJdbc() throws SQLException {
            when(conn.prepareStatement(anyString())).thenReturn(stmt);
            doAnswer(inv -> { currentId = inv.getArgument(1); return null; })
                    .when(stmt).setString(eq(1), anyString());
            doAnswer(inv -> { pending.add(currentId); return null; }).when(stmt).addBatch();
            doAnswer(inv -> { pending.clear(); return null; }).when(stmt).clearBatch();
            when(stmt.executeBatch()).thenAnswer(inv -> {
                List<String> ids = new ArrayList<>(pending);
                pending.clear();
                executed.add(ids);
                SQLException ex = failer.apply(ids);
                if (ex != null)
                    throw ex;
                uncommitted.addAll(ids);
                return new int[ids.size()];
            });
            doAnswer(inv -> { committed.addAll(uncommitted); uncommitted.clear(); return null; })
                    .when(conn).commit();
            doAnswer(inv -> { uncommitted.clear(); return null; }).when(conn).rollback();
        }

        /** Fails any batch containing one of the bad ids with the given SQLSTATE. */
        void failRowsWith(String sqlState, String... badIds) {
            List<String> bad = List.of(badIds);
            failer = ids -> ids.stream().anyMatch(bad::contains) ? checkViolation(sqlState) : null;
        }
    }

    private static BatchUpdateException checkViolation(String sqlState) {
        return new BatchUpdateException(
                "ERROR: new row for relation \"listings\" violates check constraint \"listings_metal_check\"\n"
                        + "  Detail: Failing row contains (secret-payload)",
                sqlState, new int[0]);
    }

    private static ListingUpsertSink sink(FakeJdbc jdbc, int batchSize) throws SQLException {
        var sink = new ListingUpsertSink("jdbc:unused", "u", "p", batchSize, Long.MAX_VALUE);
        sink.init(jdbc.conn, new UnregisteredMetricsGroup());
        return sink;
    }

    private static List<String> ids(int from, int to) {
        List<String> ids = new ArrayList<>();
        for (int i = from; i < to; i++)
            ids.add("id-" + i);
        return ids;
    }

    private static void feed(ListingUpsertSink sink, List<String> ids) throws Exception {
        for (String id : ids)
            sink.invoke(listing(id), null);
    }

    private static ListingUpdate listing(String id) {
        var lu = listing(1.0, 1L, 973);
        lu.getPayload().setId(id);
        return lu;
    }

    private static ListingUpdate listing(Double metal, Long keys, int defindex) {
        var item = new ListingUpdate.Item();
        item.setDefindex(defindex);
        var currencies = new ListingUpdate.Currencies();
        currencies.setMetal(metal);
        currencies.setKeys(keys);
        var payload = new ListingUpdate.Payload();
        payload.setId("440_76561198421717954_50f6aed4cbb65ce695263f21f87283b7");
        payload.setItem(item);
        payload.setCurrencies(currencies);
        var lu = new ListingUpdate();
        lu.setEvent("listing-update");
        lu.setPayload(payload);
        return lu;
    }

    @Test
    public void testValidListingAccepted() {
        assertNull(ListingUpsertSink.invalidReason(listing(1.11, 11L, 973)));
        assertNull(ListingUpsertSink.invalidReason(listing(0.0, 0L, 0)));
        assertNull(ListingUpsertSink.invalidReason(listing(null, null, 973)));
    }

    @Test
    public void testNullCurrenciesAccepted() {
        var lu = listing(1.0, 1L, 973);
        lu.getPayload().setCurrencies(null);
        assertNull(ListingUpsertSink.invalidReason(lu));
    }

    @Test
    public void testNegativeMetalRejected() {
        // Troll listing from 2026-10-20: "Buying for -0.11 ref"
        assertNotNull(ListingUpsertSink.invalidReason(listing(-0.12, null, 973)));
    }

    @Test
    public void testNegativeKeysRejected() {
        assertNotNull(ListingUpsertSink.invalidReason(listing(1.0, -1L, 973)));
    }

    @Test
    public void testMetalOverflowingHalfScrapRejected() {
        assertNotNull(ListingUpsertSink.invalidReason(listing(1.0E65, null, 973)));
        assertNotNull(ListingUpsertSink.invalidReason(listing(Double.NaN, null, 973)));
        assertNull(ListingUpsertSink.invalidReason(listing(ListingUpsertSink.MAX_METAL, null, 973)));
    }

    @Test
    public void testNegativeDefindexRejected() {
        assertNotNull(ListingUpsertSink.invalidReason(listing(1.0, null, -1)));
    }

    @Test
    public void testMissingFieldsRejected() {
        assertNotNull(ListingUpsertSink.invalidReason(null));
        assertNotNull(ListingUpsertSink.invalidReason(new ListingUpdate()));
        var noItem = listing(1.0, null, 973);
        noItem.getPayload().setItem(null);
        assertNotNull(ListingUpsertSink.invalidReason(noItem));
    }

    @Test
    public void testOneBadRowDroppedRestCommitted() throws Exception {
        var jdbc = new FakeJdbc();
        jdbc.failRowsWith("23514", "id-2");
        var sink = sink(jdbc, 5);

        assertDoesNotThrow(() -> feed(sink, ids(0, 5)));

        assertEquals(List.of("id-0", "id-1", "id-3", "id-4"), jdbc.committed);
        assertEquals(4, sink.upsertCount());
        assertEquals(1, sink.droppedCount());
        assertEquals(0, sink.pendingCount());

        // The next batch is not poisoned by the dropped row
        feed(sink, ids(5, 10));
        assertEquals(9, jdbc.committed.size());
        assertTrue(jdbc.committed.containsAll(ids(5, 10)));
        assertEquals(9, sink.upsertCount());
        assertEquals(1, sink.droppedCount());
        assertEquals(0, sink.pendingCount());
    }

    @Test
    public void testTwoBadRowsInBatch() throws Exception {
        var jdbc = new FakeJdbc();
        jdbc.failRowsWith("23514", "id-1", "id-6");
        var sink = sink(jdbc, 8);

        feed(sink, ids(0, 8));

        assertEquals(List.of("id-0", "id-2", "id-3", "id-4", "id-5", "id-7"), jdbc.committed);
        assertEquals(6, sink.upsertCount());
        assertEquals(2, sink.droppedCount());
        assertEquals(0, sink.pendingCount());
    }

    @Test
    public void testHappyPathSingleExecute() throws Exception {
        var jdbc = new FakeJdbc();
        var sink = sink(jdbc, 5);

        feed(sink, ids(0, 5));

        verify(jdbc.stmt, times(1)).executeBatch();
        verify(jdbc.conn, times(1)).commit();
        assertEquals(ids(0, 5), jdbc.committed);
        assertEquals(5, sink.upsertCount());
        assertEquals(0, sink.droppedCount());
        assertEquals(0, sink.pendingCount());
    }

    @Test
    public void testInfraErrorKeepsBatch() throws Exception {
        var jdbc = new FakeJdbc();
        jdbc.failer = ids -> new SQLException("conn reset", "08006");
        var sink = sink(jdbc, 5);

        feed(sink, ids(0, 4));
        Exception thrown = assertThrows(Exception.class, () -> sink.invoke(listing("id-4"), null));

        SQLException root = ListingUpsertSink.asSqlException(thrown);
        assertNotNull(root, "expected an SQLException inside " + thrown);
        assertEquals("08006", root.getSQLState());
        assertTrue(jdbc.committed.isEmpty());
        assertEquals(0, sink.droppedCount());
        assertEquals(0, sink.upsertCount());
        assertEquals(5, sink.pendingCount());

        // Postgres is back: the kept rows plus the new one are all written
        jdbc.failer = ids -> null;
        sink.invoke(listing("id-5"), null);
        assertEquals(ids(0, 6), jdbc.committed);
        assertEquals(6, sink.upsertCount());
        assertEquals(0, sink.pendingCount());
    }

    @Test
    public void testNumericOutOfRangeDropped() throws Exception {
        var jdbc = new FakeJdbc();
        jdbc.failRowsWith("22003", "id-3");
        var sink = sink(jdbc, 5);

        feed(sink, ids(0, 5));

        assertEquals(List.of("id-0", "id-1", "id-2", "id-4"), jdbc.committed);
        assertEquals(1, sink.droppedCount());
        assertEquals(0, sink.pendingCount());
    }

    @Test
    public void testDeadlockDuringBisectRethrows() throws Exception {
        var jdbc = new FakeJdbc();
        // The full batch fails with a check violation; the first bisect chunk deadlocks
        jdbc.failer = ids -> ids.size() == 5
                ? checkViolation("23514")
                : new SQLException("deadlock detected", "40P01");
        var sink = sink(jdbc, 5);

        feed(sink, ids(0, 4));
        Exception thrown = assertThrows(Exception.class, () -> sink.invoke(listing("id-4"), null));

        assertEquals("40P01", ListingUpsertSink.asSqlException(thrown).getSQLState());
        assertTrue(jdbc.committed.isEmpty());
        assertEquals(0, sink.droppedCount());
        assertEquals(5, sink.pendingCount());
    }

    @Test
    public void testSqlStateFromNextException() {
        var batchEx = new BatchUpdateException("Batch entry 0 was aborted", null, new int[0]);
        batchEx.setNextException(new SQLException("duplicate key", "23505"));

        assertEquals("23505", ListingUpsertSink.sqlState(batchEx));
        assertTrue(ListingUpsertSink.isRowDataError(batchEx));

        // Also found through a wrapper (Failsafe wraps checked exceptions)
        var wrapped = new RuntimeException(batchEx);
        assertSame(batchEx, ListingUpsertSink.asSqlException(wrapped));

        assertFalse(ListingUpsertSink.isRowDataError(new SQLException("x", "42804")));
        assertFalse(ListingUpsertSink.isRowDataError(new SQLException("x", "40P01")));
        assertFalse(ListingUpsertSink.isRowDataError(new SQLException("x")));
    }

    @Test
    public void testFirstLineStripsDetail() {
        String first = ListingUpsertSink.firstLine("ERROR: x\n  Detail: Failing row contains (secret)");
        assertEquals("ERROR: x", first);
        assertFalse(first.contains("secret"));
        assertEquals("ERROR: y", ListingUpsertSink.firstLine("ERROR: y\r\n  Detail: Failing row contains (secret)"));
        assertNull(ListingUpsertSink.firstLine(null));
    }

    @Test
    public void testErrorLineReadsServerErrorFromBatchException() {
        // pgjdbc's batch message starts with the multi-line SQL; the real error is in the cause
        var server = new SQLException("ERROR: boom\n  Detail: Failing row contains (secret)", "23502");
        var causedBy = new BatchUpdateException("Batch entry 0 INSERT INTO listings (\n ...", "23502", new int[0]);
        causedBy.initCause(server);
        assertEquals("ERROR: boom", ListingUpsertSink.errorLine(causedBy));

        var chained = new BatchUpdateException("Batch entry 0 INSERT INTO listings (\n ...", "23502", new int[0]);
        chained.setNextException(server);
        assertEquals("ERROR: boom", ListingUpsertSink.errorLine(chained));

        assertEquals("ERROR: boom", ListingUpsertSink.errorLine(server));
    }

    @Test
    public void closeReleasesConnectionWhenFlushFails() throws Exception {
        var jdbc = new FakeJdbc();
        jdbc.failer = ids -> new SQLException("conn reset", "08006");
        var sink = sink(jdbc, 10);
        feed(sink, ids(0, 3));

        Exception thrown = assertThrows(Exception.class, sink::close);

        assertEquals("08006", ListingUpsertSink.asSqlException(thrown).getSQLState());
        verify(jdbc.stmt).close();
        verify(jdbc.conn).close();
    }
}
