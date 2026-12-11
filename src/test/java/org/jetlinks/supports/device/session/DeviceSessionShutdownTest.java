package org.jetlinks.supports.device.session;

import org.jetlinks.core.device.DeviceInfo;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceState;
import org.jetlinks.core.device.ProductInfo;
import org.jetlinks.core.device.session.DeviceSessionEvent;
import org.jetlinks.core.message.codec.DefaultTransport;
import org.jetlinks.core.rpc.RpcManager;
import org.jetlinks.core.rpc.RpcService;
import org.jetlinks.core.server.session.DeviceSession;
import org.jetlinks.core.server.session.LostDeviceSession;
import org.jetlinks.supports.test.InMemoryDeviceRegistry;
import org.junit.Test;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class DeviceSessionShutdownTest {
    @Test
    public void shutdownDoesNotRegisterNewOrPendingConnections() {
        try (Fixture fixture = new Fixture()) {
            fixture.one.shutdown();
            for (boolean creator : List.of(true, false)) {
                DeviceSession session = mock(DeviceSession.class);
                when(session.getDeviceId()).thenReturn("device");
                assertNull((creator
                    ? fixture.one.compute("device", Mono.just(session), Mono::just)
                    : fixture.one.compute("device", ignored -> Mono.just(session))).block());
                verify(session).close();
                assertEquals(Long.valueOf(0), fixture.one.totalSessions(true).block());
            }
            assertNull(fixture.device.getOnlineTime().block());
        }
    }

    @Test
    public void shutdownOfTheLastConnectionRecordsOfflineAndReconnectStartsANewPeriod() {
        try (Fixture fixture = new Fixture()) {
            DeviceSession first = fixture.one.connect(fixture.device, 1000);
            assertEquals(Long.valueOf(1000), fixture.device.getOnlineTime().block());
            fixture.one.shutdownConnection(first);
            assertEquals(Byte.valueOf(DeviceState.offline), fixture.device.getState().block());
            assertNotNull(fixture.device.getOfflineTime().block());
            DeviceSessionEvent closed = fixture.one.events.get(fixture.one.events.size() - 1);
            assertEquals(DeviceSessionEvent.Type.unregister, closed.getType());
            assertFalse(closed.isClusterExists());
            long offlineAt = fixture.device.getOfflineTime().block();
            assertTrue(offlineAt >= closed.getTimestamp());
            long reconnectedAt = System.currentTimeMillis();
            fixture.two.connect(fixture.device, reconnectedAt);
            assertEquals(Byte.valueOf(DeviceState.online), fixture.device.getState().block());
            assertEquals(Long.valueOf(reconnectedAt), fixture.device.getOnlineTime().block());
        }
    }

    @Test
    public void anotherConnectedNodePreservesTheOriginalOnlinePeriod() {
        try (Fixture fixture = new Fixture()) {
            DeviceSession first = fixture.one.connect(fixture.device, 1000);
            DeviceSession second = fixture.two.connect(fixture.device, 2000);
            fixture.one.shutdownConnection(first);
            assertEquals(Byte.valueOf(DeviceState.online), fixture.device.getState().block());
            assertEquals(Long.valueOf(1000), fixture.device.getOnlineTime().block());
            assertNull(fixture.device.getOfflineTime().block());
            assertTrue(fixture.one.events.get(fixture.one.events.size() - 1).isClusterExists());
            fixture.two.shutdownConnection(second);
            assertEquals(Byte.valueOf(DeviceState.offline), fixture.device.getState().block());
            assertFalse(fixture.two.events.get(fixture.two.events.size() - 1).isClusterExists());
        }
    }

    @Test public void closingNewestNodeFirstHandsRoutingBackToStillLivePeer() {
        try(Fixture f=new Fixture()) {
            DeviceSession first=f.one.connect(f.device,1000);DeviceSession second=f.two.connect(f.device,2000);
            Long since=f.device.getStateSnapshot().block().getValueSince();
            f.two.shutdownConnection(second);
            assertTrue(first.isAlive());assertEquals(Byte.valueOf(DeviceState.online),f.device.getState().block());
            assertEquals("one",f.device.getConnectionServerId().block());
            assertEquals(since,f.device.getStateSnapshot().block().getValueSince());
            assertTrue(f.two.events.get(f.two.events.size()-1).isClusterExists());
            f.one.shutdownConnection(first);assertEquals(Byte.valueOf(DeviceState.offline),f.device.getState().block());
        }
    }
    @Test public void simultaneousNodesBothAcceptConnections() {
        try(Fixture f=new Fixture()) {
            var sessions=Flux.merge(f.one.connectAsync(f.device,1000).subscribeOn(reactor.core.scheduler.Schedulers.parallel()),
                f.two.connectAsync(f.device,2000).subscribeOn(reactor.core.scheduler.Schedulers.parallel())).collectList().block();
            assertEquals(2,sessions.size());assertTrue(sessions.stream().allMatch(DeviceSession::isAlive));
            assertEquals(Long.valueOf(1),f.one.totalSessions(true).block());assertEquals(Long.valueOf(1),f.two.totalSessions(true).block());
        }
    }

    @Test public void closeWaitsForAnUnpublishedPeerAndHandsOverAfterAcceptance() {
        try(Fixture f=new Fixture()) {
            DeviceSession b=f.two.connect(f.device,1000);
            reactor.core.publisher.Sinks.One<DeviceSession> gate=reactor.core.publisher.Sinks.one();
            java.util.concurrent.atomic.AtomicReference<DeviceSession> pending=new java.util.concurrent.atomic.AtomicReference<>();
            f.one.hook=next->{pending.set(next);return gate.asMono();};
            java.util.concurrent.atomic.AtomicReference<DeviceSession> accepted=new java.util.concurrent.atomic.AtomicReference<>();
            f.one.connectAsync(f.device,2000).subscribe(accepted::set);
            java.util.concurrent.atomic.AtomicBoolean closed=new java.util.concurrent.atomic.AtomicBoolean();
            f.two.shutdownConnectionAsync(b).subscribe(ignored->{},error->{throw new AssertionError(error);},()->closed.set(true));
            assertFalse(closed.get());gate.tryEmitValue(pending.get());
            assertTrue(closed.get());assertNotNull(accepted.get());assertTrue(accepted.get().isAlive());
            assertEquals(Byte.valueOf(DeviceState.online),f.device.getState().block());
            assertTrue(f.two.events.get(f.two.events.size()-1).isClusterExists());
        }
    }
    @Test public void failedUnpublishedPeerCannotLeaveGhostOnlineWhenLastPublishedPeerCloses() {
        try(Fixture f=new Fixture()) {
            DeviceSession b=f.two.connect(f.device,1000);
            reactor.core.publisher.Sinks.One<DeviceSession> gate=reactor.core.publisher.Sinks.one();
            f.one.hook=next->gate.asMono();
            java.util.concurrent.atomic.AtomicReference<Throwable> failure=new java.util.concurrent.atomic.AtomicReference<>();
            f.one.connectAsync(f.device,2000).subscribe(ignored->{},failure::set);
            java.util.concurrent.atomic.AtomicBoolean closed=new java.util.concurrent.atomic.AtomicBoolean();
            f.two.shutdownConnectionAsync(b).subscribe(ignored->{},error->{throw new AssertionError(error);},()->closed.set(true));
            assertFalse(closed.get());gate.tryEmitError(new IllegalStateException("initialization failed"));
            assertTrue(closed.get());assertNotNull(failure.get());
            assertEquals(Byte.valueOf(DeviceState.offline),f.device.getState().block());
            assertTrue(f.one.events.isEmpty());
        }
    }

    @Test public void frequentTwoNodeConnectionsKeepOnePeriodUntilTheLastClose() {
        try (Fixture fixture = new Fixture()) {
            long connectedAt = System.currentTimeMillis() - 100_000;
            long revision = fixture.device.getStateSnapshot().block().getRevision();
            for (int cycle = 0; cycle < 200; cycle++) {
                DeviceSession first = fixture.one.connect(fixture.device, connectedAt + cycle);
                DeviceSession second = fixture.two.connect(fixture.device, connectedAt + cycle + 1);
                var online = fixture.device.getStateSnapshot().block();
                assertEquals(DeviceState.online, online.getState());
                assertEquals(Long.valueOf(connectedAt + cycle), online.getValueSince());
                assertTrue(online.getRevision() > revision);
                fixture.one.remove("device", true).block();
                assertEquals(Byte.valueOf(DeviceState.online), fixture.device.getState().block());
                assertEquals(online.getValueSince(), fixture.device.getStateSnapshot().block().getValueSince());
                fixture.two.remove("device", true).block();
                var offline = fixture.device.getStateSnapshot().block();
                assertEquals(DeviceState.offline, offline.getState());
                assertTrue(offline.getValueSince() >= connectedAt + cycle);
                assertTrue(offline.getRevision() > online.getRevision());
                assertFalse(first.isAlive());
                assertFalse(second.isAlive());
                revision = offline.getRevision();
            }
            assertEquals(Long.valueOf(0), fixture.one.totalSessions(true).block());
            assertEquals(Long.valueOf(0), fixture.two.totalSessions(true).block());
        }
    }

    @Test public void rollingNodeRestartsPreserveThePeriodWhileAPeerRemainsConnected() {
        try (Fixture fixture = new Fixture()) {
            DeviceSession first = fixture.one.connect(fixture.device, 1000);
            DeviceSession second = fixture.two.connect(fixture.device, 2000);
            Long since = fixture.device.getStateSnapshot().block().getValueSince();
            fixture.one.shutdownConnection(first);
            fixture.one = new ClosingManager(rpc("one", "two", () -> fixture.two));
            fixture.one.init();
            DeviceSession replacement = fixture.one.connect(fixture.device, 3000);
            assertEquals(since, fixture.device.getStateSnapshot().block().getValueSince());
            fixture.two.shutdownConnection(second);
            assertEquals(Byte.valueOf(DeviceState.online), fixture.device.getState().block());
            assertEquals("one", fixture.device.getConnectionServerId().block());
            fixture.two = new ClosingManager(rpc("two", "one", () -> fixture.one));
            fixture.two.init();
            fixture.two.connect(fixture.device, 4000);
            assertEquals(since, fixture.device.getStateSnapshot().block().getValueSince());
            fixture.one.remove("device", true).block();
            assertFalse(replacement.isAlive());
            assertEquals(Byte.valueOf(DeviceState.online), fixture.device.getState().block());
            fixture.two.remove("device", true).block();
            assertEquals(Byte.valueOf(DeviceState.offline), fixture.device.getState().block());
        }
    }

    private static final class Fixture implements AutoCloseable {
        final DeviceOperator device;
        ClosingManager one;
        ClosingManager two;

        Fixture() {
            var registry = InMemoryDeviceRegistry.create();
            registry.register(ProductInfo.builder().id("product").protocol("test").metadata("{}").build()).block();
            device = registry.register(DeviceInfo.builder().id("device").productId("product").build()).block();
            one = new ClosingManager(rpc("one", "two", () -> two));
            two = new ClosingManager(rpc("two", "one", () -> one));
            one.init();
            two.init();
        }

        public void close() {
            one.shutdown();
            two.shutdown();
        }
    }

    private static RpcManager rpc(String local, String remote, Supplier<ClosingManager> other) {
        RpcManager rpc = mock(RpcManager.class);
        when(rpc.currentServerId()).thenReturn(local);
        when(rpc.registerService(any())).thenReturn(Disposables.single());
        var service = new ClusterDeviceSessionManager.ServiceImpl(other::get);
        when(rpc.getServices(ClusterDeviceSessionManager.Service.class)).thenReturn(Flux.just(new RpcService<ClusterDeviceSessionManager.Service>() {
            public String serverNodeId() { return remote; }
            public String id() { return "sessions"; }
            public String name() { return "sessions"; }
            public ClusterDeviceSessionManager.Service service() { return service; }
        }));
        when(rpc.listen(ClusterDeviceSessionManager.Service.class)).thenReturn(Flux.never());
        return rpc;
    }

    private static final class ClosingManager extends ClusterDeviceSessionManager {
        final List<DeviceSessionEvent> events = new ArrayList<>();
        java.util.function.Function<DeviceSession,Mono<DeviceSession>> hook=Mono::just;
        @Override protected Mono<DeviceSession> handleSessionCompute(DeviceSession old,DeviceSession next){return hook.apply(next);}

        ClosingManager(RpcManager rpc) {
            super(rpc);
            listenEvent(event -> Mono.fromRunnable(() -> events.add(event)));
        }

        DeviceSession connect(DeviceOperator device, long connectedAt) {
            return connectAsync(device, connectedAt).block();
        }
        Mono<DeviceSession> connectAsync(DeviceOperator device, long connectedAt) {
            var session = new LostDeviceSession("session", device, DefaultTransport.TCP, connectedAt) {
                private boolean alive = true;
                @Override public boolean isAlive() { return alive; }
                @Override public Mono<Boolean> isAliveAsync() { return Mono.fromSupplier(this::isAlive); }
                @Override public void close() { alive = false; }
            };
            return compute(device.getDeviceId(), Mono.just(session), Mono::just);
        }

        void shutdownConnection(DeviceSession session) { shutdownConnectionAsync(session).block(); }
        Mono<Void> shutdownConnectionAsync(DeviceSession session) {
            shutdown();
            localSessions.clear();
            // PersistenceDeviceSessionManager drains connections after marking the manager as stopped.
            return closeSessionSafe(session);
        }
    }
}
