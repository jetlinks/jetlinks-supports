package org.jetlinks.supports.device.session;

import org.jetlinks.core.annotation.metric.Counter;
import org.jetlinks.core.device.session.DeviceConnectionObservationRequest;
import org.jetlinks.core.device.session.DeviceConnectionObservations;
import org.jetlinks.core.monitor.metrics.ObjectMetrics;
import org.jetlinks.core.server.ClientConnection;
import org.jetlinks.core.server.session.ClientConnectionSession;
import org.jetlinks.core.server.session.DeviceSession;
import org.junit.Test;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class DeviceConnectionObservationTest {
    public interface TransportMetrics { @Counter long getBytes(); }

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
            var request = new DeviceConnectionObservationRequest(List.of("one", "two", "offline"), List.of("bytes"), false);
            var result = manager.getDeviceConnectionObservations(request).block();
            assertTrue(result.isComplete());
            assertEquals(1, getters.get());
            var first = result.getConnections().get("one").get(0).observation();
            assertSame(first, result.getConnections().get("two").get(0).observation());
            assertEquals(Long.MAX_VALUE, first.values().get("bytes").value());
            assertNull(first.metadata());
            assertTrue(result.getConnections().get("offline").isEmpty());
            verify(connection, never()).address(); verify(connection, never()).metrics();
            verify(session, never()).getClientAddress();
            var identity = manager.getDeviceConnectionObservations(new DeviceConnectionObservationRequest(List.of("one"), List.of(), true)).block();
            assertEquals(1, getters.get());
            assertTrue(identity.getConnections().get("one").get(0).observation().values().isEmpty());
            assertNotNull(identity.getConnections().get("one").get(0).observation().metadata());
        } finally { view.dispose(); manager.shutdown(); }
    }

    @Test
    public void aPendingSessionLoaderIsNotSubscribedByAnObservation() {
        var loads = new AtomicInteger();
        var manager = new LoadedSessions();
        manager.pending("pending", Mono.defer(() -> { loads.incrementAndGet(); return Mono.empty(); }));
        try {
            var result = manager.getDeviceConnectionObservations(new DeviceConnectionObservationRequest(
                List.of("pending", "absent"), null, false)).block();
            assertTrue(result.isComplete());
            assertTrue(result.getConnections().get("pending").isEmpty());
            assertEquals(0, loads.get());
        } finally { manager.shutdown(); }
    }

    private static final class LoadedSessions extends LocalDeviceSessionManager {
        void loaded(String id, DeviceSession session) { localSessions.put(id, newDeviceSessionRef(id, this, session)); }
        void pending(String id, Mono<DeviceSession> loader) { localSessions.put(id, newDeviceSessionRef(id, this, loader)); }
        @Override public Mono<DeviceSession> getSession(String id, boolean unregisterWhenNotAlive) {
            return Mono.error(new AssertionError("observations must read only the loaded index"));
        }
    }
}
