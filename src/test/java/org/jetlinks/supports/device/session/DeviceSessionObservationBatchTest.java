package org.jetlinks.supports.device.session;

import org.jetlinks.core.annotation.metric.Counter;
import org.jetlinks.core.device.session.DeviceSessionObservationBatchRequest;
import org.jetlinks.core.device.session.DeviceSessionObservations;
import org.jetlinks.core.monitor.metrics.ObjectMetrics;
import org.jetlinks.core.server.ClientConnection;
import org.jetlinks.core.server.ConnectionMetrics;
import org.jetlinks.core.server.session.ClientConnectionSession;
import org.jetlinks.core.server.session.DeviceSession;
import org.junit.Test;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class DeviceSessionObservationBatchTest {
    public interface TransportMetrics { @Counter long getBytes(); }

    @Test
    public void nodeReadStillValidatesPayloadsWhoseDecoderBypassedTheConstructor() {
        var manager = new LoadedSessions();
        var request = mock(DeviceSessionObservationBatchRequest.class, CALLS_REAL_METHODS);
        try {
            reactor.test.StepVerifier.create(manager.getLocalDeviceSessionObservations(request))
                .expectError(IllegalArgumentException.class).verify();
        } finally { manager.shutdown(); }
    }

    @Test
    public void localBatchUsesLoadedSessionsAndSamplesASharedConnectionOnceWithoutDetails() {
        var getters = new AtomicInteger();
        var view = new ObjectMetrics<>(TransportMetrics.class, () -> { getters.incrementAndGet(); return Long.MAX_VALUE; });
        var connection = mock(ClientConnection.class);
        when(connection.id()).thenReturn("connection");
        doReturn(view).when(connection).observation();
        var connections = mock(ClientConnectionSession.class);
        doReturn(List.of(connection)).when(connections).getConnections();
        var session = mock(DeviceSession.class);
        when(session.isAlive()).thenReturn(true);
        when(session.isWrapFrom(ClientConnectionSession.class)).thenReturn(true);
        when(session.unwrap(ClientConnectionSession.class)).thenReturn(connections);
        var manager = new LoadedSessions();
        manager.loaded("one", session); manager.loaded("two", session);
        try {
            var request = new DeviceSessionObservationBatchRequest(List.of("one", "two", "offline"), List.of("connections.bytes"), false);
            var result = manager.getDeviceSessionObservations(request).block();
            assertTrue(result.isComplete());
            assertEquals(1, getters.get());
            var first = result.getSessions().get("one").get(0).connections().get(0).observation();
            assertSame(first, result.getSessions().get("two").get(0).connections().get(0).observation());
            assertEquals(Long.MAX_VALUE, first.values().get("bytes").value());
            assertNull(first.metadata());
            assertTrue(result.getSessions().get("offline").isEmpty());
            verify(connection, never()).address(); verify(connection, never()).metrics();
            verify(session, never()).getClientAddress();
            var identity = manager.getDeviceSessionObservations(new DeviceSessionObservationBatchRequest(List.of("one"), List.of(), true)).block();
            assertEquals(1, getters.get());
            assertTrue(identity.getSessions().get("one").get(0).connections().isEmpty());
        } finally { view.dispose(); manager.shutdown(); }
    }

    @Test
    public void aPendingSessionLoaderIsNotSubscribedByAnObservation() {
        var loads = new AtomicInteger();
        var manager = new LoadedSessions();
        manager.pending("pending", Mono.defer(() -> { loads.incrementAndGet(); return Mono.empty(); }));
        try {
            var result = manager.getDeviceSessionObservations(new DeviceSessionObservationBatchRequest(
                List.of("pending", "absent"), null, false)).block();
            assertTrue(result.isComplete());
            assertTrue(result.getSessions().get("pending").isEmpty());
            assertEquals(0, loads.get());
        } finally { manager.shutdown(); }
    }


    @Test
    public void sessionOnlySkipsConnectionsAndMixedReadReusesBothKindsOfConnectionFacts() {
        var manager = new LoadedSessions();
        var connection = mock(ClientConnection.class);
        when(connection.id()).thenReturn("connection");
        var fixed = mock(org.jetlinks.core.server.ConnectionMetrics.class);
        when(connection.metrics()).thenReturn(fixed);
        when(fixed.getReadBytes()).thenReturn(Long.MAX_VALUE);
        var reads = new AtomicInteger();
        var view = new ObjectMetrics<>(TransportMetrics.class, () -> { reads.incrementAndGet(); return 7L; });
        doReturn(view).when(connection).observation();
        var physical = mock(ClientConnectionSession.class);
        doReturn(List.of(connection)).when(physical).getConnections();
        var session = mock(DeviceSession.class);
        when(session.getId()).thenReturn("session");
        when(session.isAlive()).thenReturn(true);
        when(session.connectTime()).thenReturn(123L);
        when(session.isWrapFrom(ClientConnectionSession.class)).thenReturn(true);
        when(session.unwrap(ClientConnectionSession.class)).thenReturn(physical);
        manager.loaded("one", session); manager.loaded("two", session);
        try {
            var time = manager.getDeviceSessionObservations(new DeviceSessionObservationBatchRequest(List.of("one"),
                List.of("statistics.sessionConnectTime"), false)).block();
            assertEquals(123L, time.statistics("one").getSessionConnectTime());
            verify(physical, never()).getConnections();
            verify(session, never()).lastPingTime();
            verify(connection, never()).observation();
            verify(connection, never()).metrics();
            var mixed = manager.getDeviceSessionObservations(new DeviceSessionObservationBatchRequest(List.of("one", "two"),
                List.of("statistics.metrics.readBytes", "connections.bytes"), false)).block();
            assertEquals(Long.MAX_VALUE, mixed.statistics("one").getMetrics().getReadBytes());
            assertEquals(Long.MAX_VALUE, mixed.statistics("two").getMetrics().getReadBytes());
            assertEquals(1, reads.get());
            verify(fixed, times(1)).getReadBytes();
            verify(fixed, never()).getWrittenBytes();
            verify(fixed, never()).toInfo();
        } finally { view.dispose(); manager.shutdown(); }
    }

    @Test
    public void connectionMembershipStaysConsistentWhenASamplingGetterDisconnects() {
        var manager = new LoadedSessions();
        var members = new java.util.concurrent.CopyOnWriteArrayList<ClientConnection>();
        var connection = mock(ClientConnection.class);
        members.add(connection);
        var fixed = mock(org.jetlinks.core.server.ConnectionMetrics.class);
        when(connection.metrics()).thenReturn(fixed);
        when(fixed.getReadBytes()).thenAnswer(call -> { members.clear(); return 17L; });
        var physical = mock(ClientConnectionSession.class);
        doReturn(members).when(physical).getConnections();
        var session = mock(DeviceSession.class);
        when(session.isWrapFrom(ClientConnectionSession.class)).thenReturn(true);
        when(session.unwrap(ClientConnectionSession.class)).thenReturn(physical);
        manager.loaded("one", session);
        try {
            var read = manager.getDeviceSessionObservations(new DeviceSessionObservationBatchRequest(List.of("one"),
                List.of("statistics.connectionCount", "statistics.metrics.readBytes"), false)).block();
            assertTrue(members.isEmpty());
            assertEquals(Long.valueOf(1), read.statistics("one").getConnectionCount());
            assertEquals(17L, read.statistics("one").getMetrics().getReadBytes());
            verify(physical, times(1)).getConnections();
            verify(fixed, times(1)).getReadBytes();
        } finally { manager.shutdown(); }
    }

    @Test
    public void fixedOnlyReadDoesNotNeedParserAndSharesTheExactEvidenceAcrossDevices() {
        var manager = new LoadedSessions();
        var source = mock(ConnectionMetrics.class);
        when(source.instanceId()).thenReturn("fixed-owner");
        when(source.getReadBytes()).thenReturn(Long.MAX_VALUE);
        when(source.getWrittenBytes()).thenReturn(Long.MAX_VALUE - 1);
        when(source.getTotalMessages()).thenReturn(Long.MAX_VALUE - 2);
        var connection = mock(ClientConnection.class);
        when(connection.id()).thenReturn("connection");
        when(connection.metrics()).thenReturn(source);
        var session = connected(connection);
        manager.loaded("one", session); manager.loaded("two", session);
        long before = System.currentTimeMillis();
        try {
            var result = manager.getDeviceSessionObservations(new DeviceSessionObservationBatchRequest(List.of("one", "two"),
                List.of("statistics.metrics.readBytes", "connections.metrics.readBytes", "connections.metrics.writeBytes",
                    "connections.metrics.totalMessages"), false)).block();
            var first = result.getSessions().get("one").get(0).connections().get(0);
            assertSame(first, result.getSessions().get("two").get(0).connections().get(0));
            assertEquals("fixed-owner", first.instanceId());
            assertTrue(first.sampledAt() >= before && first.sampledAt() <= System.currentTimeMillis());
            assertNull(first.observation());
            assertTrue(first.metrics().isAvailable());
            assertEquals(Long.MAX_VALUE, first.metrics().getReadBytes());
            assertEquals(Long.MAX_VALUE - 1, first.metrics().getWriteBytes());
            assertEquals(Long.MAX_VALUE - 2, first.metrics().getTotalMessages());
            assertEquals(first.metrics().getReadBytes(), result.statistics("one").getMetrics().getReadBytes());
            verify(connection, times(1)).metrics();
            verify(connection, never()).observation();
            verify(connection, never()).address();
            verify(source, times(1)).getReadBytes();
            verify(source, times(1)).getWrittenBytes();
            verify(source, times(1)).getTotalMessages();
            verify(source, never()).toInfo();
        } finally { manager.shutdown(); }
    }

    @Test
    public void unsupportedCountersIdentityAndFailedReadsStayUnknown() {
        var manager = new LoadedSessions();
        var connection = mock(ClientConnection.class);
        when(connection.id()).thenReturn("connection");
        manager.loaded("one", connected(connection));
        var request = new DeviceSessionObservationBatchRequest(List.of("one"), List.of("connections.metrics.readBytes"), false);
        try {
            var missing = manager.getDeviceSessionObservations(request).block().getSessions().get("one").get(0).connections().get(0);
            assertNull(missing.metrics()); assertNull(missing.instanceId()); assertNull(missing.sampledAt());
            var source = mock(ConnectionMetrics.class);
            when(source.getReadBytes()).thenReturn(17L);
            when(connection.metrics()).thenReturn(source);
            var legacy = manager.getDeviceSessionObservations(request).block().getSessions().get("one").get(0).connections().get(0);
            assertTrue(legacy.metrics().isAvailable());
            assertEquals(17L, legacy.metrics().getReadBytes());
            assertNull(legacy.instanceId());
            when(source.getReadBytes()).thenThrow(new IllegalStateException("read failed"));
            var failed = manager.getDeviceSessionObservations(request).block().getSessions().get("one").get(0).connections().get(0);
            assertFalse(failed.metrics().isAvailable());
        } finally { manager.shutdown(); }
    }

    @Test
    public void replacingAConnectionWithTheSameRouteDoesNotReuseTheFixedCounterIdentity() {
        var manager = new LoadedSessions();
        var request = new DeviceSessionObservationBatchRequest(List.of("one"), List.of("connections.metrics.readBytes"), false);
        try {
            for (var identity : List.of("first", "replacement")) {
                var source = mock(ConnectionMetrics.class);
                when(source.instanceId()).thenReturn(identity);
                var connection = mock(ClientConnection.class);
                when(connection.id()).thenReturn("same-route");
                when(connection.metrics()).thenReturn(source);
                manager.loaded("one", connected(connection));
                var result = manager.getDeviceSessionObservations(request).block().getSessions().get("one").get(0).connections().get(0);
                assertEquals("same-route", result.connectionId());
                assertEquals(identity, result.instanceId());
            }
        } finally { manager.shutdown(); }
    }

    private static DeviceSession connected(ClientConnection connection) {
        var physical = mock(ClientConnectionSession.class);
        doReturn(List.of(connection)).when(physical).getConnections();
        var session = mock(DeviceSession.class);
        when(session.isWrapFrom(ClientConnectionSession.class)).thenReturn(true);
        when(session.unwrap(ClientConnectionSession.class)).thenReturn(physical);
        return session;
    }

    private static final class LoadedSessions extends LocalDeviceSessionManager {
        void loaded(String id, DeviceSession session) { localSessions.put(id, newDeviceSessionRef(id, this, session)); }
        void pending(String id, Mono<DeviceSession> loader) { localSessions.put(id, newDeviceSessionRef(id, this, loader)); }
        @Override public Mono<DeviceSession> getSession(String id, boolean unregisterWhenNotAlive) {
            return Mono.error(new AssertionError("observations must read only the loaded index"));
        }
    }
}
