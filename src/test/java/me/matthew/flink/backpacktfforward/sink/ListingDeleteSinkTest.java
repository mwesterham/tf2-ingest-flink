package me.matthew.flink.backpacktfforward.sink;

import me.matthew.flink.backpacktfforward.model.ListingUpdate;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests for ListingDeleteSink.close(): the final flush, and releasing the
 * statement and connection even when that flush fails.
 */
public class ListingDeleteSinkTest {

    private final Connection conn = mock(Connection.class);
    private final PreparedStatement stmt = mock(PreparedStatement.class);
    private ListingDeleteSink sink;

    @BeforeEach
    void setUp() throws Exception {
        when(conn.prepareStatement(anyString())).thenReturn(stmt);
        sink = new ListingDeleteSink("jdbc:unused", "u", "p", 10, Long.MAX_VALUE);
        sink.init(conn, new UnregisteredMetricsGroup());

        var payload = new ListingUpdate.Payload();
        payload.setId("id-0");
        var lu = new ListingUpdate();
        lu.setEvent("listing-delete");
        lu.setPayload(payload);
        sink.invoke(lu, null);
        verify(conn, never()).commit(); // still pending: batch size 10
    }

    @Test
    public void closeCommitsPendingDeleteAndReleasesConnection() throws Exception {
        sink.close();

        InOrder order = inOrder(stmt, conn);
        order.verify(stmt).setString(1, "id-0");
        order.verify(stmt).executeBatch();
        order.verify(conn).commit();
        order.verify(stmt).close();
        order.verify(conn).close();
    }

    @Test
    public void closeReleasesConnectionWhenFlushFails() throws Exception {
        when(stmt.executeBatch()).thenThrow(new SQLException("conn reset", "08006"));

        Exception thrown = assertThrows(Exception.class, sink::close);

        assertEquals("08006", ListingUpsertSink.asSqlException(thrown).getSQLState());
        verify(stmt).close();
        verify(conn).close();
    }
}
