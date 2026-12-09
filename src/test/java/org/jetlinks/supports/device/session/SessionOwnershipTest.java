package org.jetlinks.supports.device.session;

import org.jetlinks.core.defaults.DefaultDeviceOperator;
import org.jetlinks.core.device.*;
import org.jetlinks.core.device.session.DeviceSessionEvent;
import org.jetlinks.core.message.codec.DefaultTransport;
import org.jetlinks.core.message.interceptor.DeviceMessageSenderInterceptor;
import org.jetlinks.core.server.session.DeviceSession;
import org.jetlinks.supports.config.InMemoryConfigStorage;
import org.jetlinks.supports.test.InMemoryDeviceRegistry;
import org.jetlinks.supports.test.MockProtocolSupport;
import org.junit.Test;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class SessionOwnershipTest {
    private DeviceOperator operator() {
        return operator(new InMemoryConfigStorage());
    }

    private DeviceOperator operator(InMemoryConfigStorage storage) {
        MockProtocolSupport protocols = new MockProtocolSupport();
        StandaloneDeviceMessageBroker broker = new StandaloneDeviceMessageBroker();
        return new DefaultDeviceOperator("device", protocols, ignored -> Mono.just(storage), broker,
            new InMemoryDeviceRegistry(protocols, broker), DeviceMessageSenderInterceptor.DO_NOTING,
            ignored -> Mono.just(DeviceState.online));
    }

    private DeviceSession session(DeviceOperator operator) {
        DeviceSession session = mock(DeviceSession.class);
        AtomicBoolean alive = new AtomicBoolean(true);
        when(session.getDeviceId()).thenReturn("device");
        when(session.getId()).thenReturn("same-session-id");
        when(session.connectTime()).thenReturn(1000L);
        when(session.getOperator()).thenReturn(operator);
        when(session.getClientAddress()).thenReturn(Optional.empty());
        when(session.getTransport()).thenReturn(DefaultTransport.TCP);
        when(session.isAlive()).thenAnswer(ignored -> alive.get());
        when(session.isAliveAsync()).thenAnswer(ignored -> Mono.just(alive.get()));
        when(session.isChanged(any())).thenAnswer(call -> call.getArgument(0) != session);
        doAnswer(ignored -> { alive.set(false); return null; }).when(session).close();
        return session;
    }

    @Test
    public void sameMillisecondReplacementsPublishOnlyAfterClaimAndFenceTheOldOwner() {
        Manager manager = new Manager();
        DeviceOperator device = operator();
        DeviceSession first = session(device);
        assertSame(first, manager.install(first));
        DeviceStateSnapshot firstOwner = manager.owner(first);
        DeviceSession second = session(device);
        assertSame(second, manager.install(second));
        DeviceStateSnapshot secondOwner = manager.owner(second);
        assertNotNull(secondOwner);
        assertTrue(secondOwner.getSessionRevision() > firstOwner.getSessionRevision());
        assertNull(manager.owner(first));
        verify(first).close();
        assertFalse(device.confirmSession(firstOwner).block());
        assertFalse(device.offline(firstOwner).block());
        assertTrue(manager.confirm(second));
        assertSame(second, manager.getSession("device").block());
    }

    @Test
    public void falseOrEmptyLegacyAcceptanceDoesNotInstallOrCloseTheExistingConnection() {
        for (Mono<Boolean> rejection : List.of(Mono.just(false), Mono.<Boolean>empty())) {
            Manager manager = new Manager();
            DeviceOperator device = mock(DeviceOperator.class, CALLS_REAL_METHODS);
            when(device.getState()).thenReturn(Mono.just(DeviceState.online));
            when(device.online(any(), any(), anyLong())).thenReturn(Mono.just(true));
            DeviceSession first = session(device);
            assertSame(first, manager.install(first));
            int registered = manager.events.size();
            when(device.online(any(), any(), anyLong())).thenReturn(rejection);
            DeviceSession rejected = session(device);
            assertSame(first, manager.install(rejected));
            assertSame(first, manager.getSession("device").block());
            verify(first, never()).close();
            verify(rejected).close();
            assertEquals(registered, manager.events.size());
            assertFalse(manager.confirm(first));

            Manager empty = new Manager();
            DeviceSession initial = session(device);
            assertNull(empty.install(initial));
            assertEquals(Long.valueOf(0), empty.totalSessions(true).block());
            assertTrue(empty.events.isEmpty());
            verify(initial).close();
        }
    }

    @Test
    public void failedCreatorKeepsThePreviousRefAndQueuedCloseKeepsItsCapturedOwner() {
        Manager manager = new Manager();
        DeviceOperator device = operator();
        DeviceSession first = session(device);
        manager.install(first);
        try {
            manager.compute("device", previous -> Mono.error(new IllegalStateException("creator failed"))).block();
            fail("creator failure must remain visible");
        } catch (IllegalStateException expected) {
            assertSame(first, manager.getSession("device").block());
            verify(first, never()).close();
        }
        DeviceStateSnapshot owner = manager.owner(first);
        manager.setSessionCloseConcurrency(0);
        manager.remove("device", true).block();
        DeviceSession second = session(device);
        manager.install(second);
        manager.drainClose(owner);
        assertEquals(DeviceState.online, device.getStateSnapshot().block().getState());
        assertTrue(device.getStateSnapshot().block().getSessionRevision() > owner.getSessionRevision());
        assertSame(second, manager.getSession("device").block());
    }

    @Test
    public void aClaimDelayedBehindAnotherOwnerCannotPublishOrCloseTheCurrentLocalSession() {
        Manager manager = new Manager();
        InMemoryConfigStorage storage = new InMemoryConfigStorage();
        DeviceOperator device = spy(operator(storage));
        DeviceSession first = session(device);
        manager.install(first);
        Sinks.One<Boolean> acceptance = Sinks.one();
        doAnswer(call -> {
            @SuppressWarnings("unchecked")
            Mono<DeviceStateSnapshot> actual = (Mono<DeviceStateSnapshot>) call.callRealMethod();
            return acceptance.asMono().then(actual);
        }).when(device).claimSession(any(), any(), any(), anyLong(), anyLong(), any(DeviceStateSnapshot.class));
        DeviceSession candidate = session(device);
        AtomicReference<DeviceSession> result = new AtomicReference<>();
        manager.compute("device", previous -> Mono.just(candidate)).subscribe(result::set);
        DeviceStateSnapshot accepted = operator(storage).claimSession("other-node", "other-session", null, -1, 1000,
            device.getStateSnapshot().block()).block();
        acceptance.tryEmitValue(true);
        assertSame(first, result.get());
        assertSame(first, manager.getSession("device").block());
        verify(first, never()).close();
        verify(candidate).close();
        assertEquals(accepted.getSessionRevision(), device.getStateSnapshot().block().getSessionRevision());
        assertEquals(1, manager.events.size());
    }

    @Test
    public void aLiveLocalPredecessorSkipsPeerInvocationAndSubscriptionButStillClaimsTheOwner() {
        Manager manager = new Manager();
        DeviceOperator device = operator();
        DeviceSession first = session(device);
        manager.install(first);
        assertEquals(1, manager.peerCalls);
        assertEquals(1, manager.peerSubscriptions);
        DeviceStateSnapshot previous = manager.owner(first);
        manager.remoteAvailability = Mono.error(new AssertionError("live local replacement must not query peers"));
        DeviceSession next = session(device);
        assertSame(next, manager.install(next));
        assertEquals(1, manager.peerCalls);
        assertEquals(1, manager.peerSubscriptions);
        assertTrue(manager.owner(next).getSessionRevision() > previous.getSessionRevision());

        Manager dead = new Manager();
        DeviceOperator other = operator();
        DeviceSession expired = session(other);
        dead.install(expired);
        when(expired.isAlive()).thenReturn(false);
        assertNotNull(dead.install(session(other)));
        assertEquals(2, dead.peerCalls);
        assertEquals(2, dead.peerSubscriptions);
    }

    @Test
    public void rejectedFinalOfflineNeverPublishesASuccessfulUnregister() {
        for (Mono<Boolean> rejection : List.of(Mono.just(false), Mono.<Boolean>empty())) {
            Manager manager = new Manager();
            DeviceOperator device = spy(operator());
            DeviceSession session = session(device);
            manager.install(session);
            doReturn(rejection).when(device).offline(any(DeviceStateSnapshot.class));
            int events = manager.events.size();
            assertEquals(Long.valueOf(1), manager.removeCluster().block());
            assertEquals(events, manager.events.size());
        }
    }

    @Test
    public void restoredOwnerUsesTheSubclassSessionRefFactory() {
        Manager manager = new Manager() {
            @Override protected DeviceSessionRef newDeviceSessionRef(String id, AbstractDeviceSessionManager owner, DeviceSession session) {
                return new MarkerRef(id, owner, session);
            }
        };
        DeviceOperator device = operator();
        DeviceSession session = session(device);
        DeviceStateSnapshot owner = device.claimSession("local", session.getId(), null, -1, session.connectTime(),
            device.getStateSnapshot().block()).block();
        assertTrue(manager.restore(session, owner) instanceof MarkerRef);
        assertSame(owner, manager.owner(session));
    }

    @Test
    public void failingHooksReleaseInitialClaimsAndRestoreThePreviousOwnersContinuousStart() {
        for (String mode : List.of("error", "empty")) {
            Manager manager = new Manager();
            DeviceOperator device = operator();
            DeviceSession first = session(device);
            manager.install(first);
            DeviceStateSnapshot original = manager.owner(first);
            manager.hookMode = mode;
            DeviceSession candidate = session(device);
            assertThrows(IllegalStateException.class, () -> manager.install(candidate));
            assertSame(first, manager.getSession("device").block());
            verify(first, never()).close();
            verify(candidate).close();
            assertEquals(original.getValueSince(), device.getStateSnapshot().block().getValueSince());
            assertTrue(manager.owner(first).getSessionRevision() > original.getSessionRevision());
            assertTrue(manager.confirm(first));
            assertEquals(1, manager.events.size());

            Manager initial = new Manager();
            initial.hookMode = mode;
            DeviceOperator emptyDevice = operator();
            DeviceSession rejected = session(emptyDevice);
            assertThrows(IllegalStateException.class, () -> initial.install(rejected));
            assertEquals(DeviceState.offline, emptyDevice.getStateSnapshot().block().getState());
            assertNull(initial.getSession("device").block());
            assertTrue(initial.events.isEmpty());
            verify(rejected).close();
        }
    }

    @Test
    public void registerEventFailureCannotLeaveAnOrphanedOnlineOwner() {
        Manager manager = new Manager();
        manager.failRegisterEvent = true;
        DeviceOperator device = operator();
        DeviceSession session = session(device);
        assertThrows(IllegalStateException.class, () -> manager.install(session));
        assertEquals(DeviceState.offline, device.getStateSnapshot().block().getState());
        assertNull(manager.getSession("device").block());
        verify(session).close();
    }

    @Test
    public void aDeadPreviousSessionIsNeverRestoredOnlineWhenTheCandidateHookFails() {
        Manager manager = new Manager();
        DeviceOperator device = operator();
        DeviceSession first = session(device);
        manager.install(first);
        when(first.isAlive()).thenReturn(false);
        when(first.isAliveAsync()).thenReturn(Mono.just(false));
        manager.hookMode = "error";
        DeviceSession candidate = session(device);
        assertThrows(IllegalStateException.class, () -> manager.install(candidate));
        assertEquals(DeviceState.offline, device.getStateSnapshot().block().getState());
        assertNull(manager.getSession("device").block());
        verify(candidate).close();
    }

    @Test
    public void compensationPreservesAnUnknownContinuousStart() {
        InMemoryConfigStorage storage = new InMemoryConfigStorage();
        storage.setConfig("state", DeviceState.online).block();
        DeviceOperator device = operator(storage);
        DeviceSession first = session(device);
        DeviceStateSnapshot original = device.claimSession("local", first.getId(), null, -1, first.connectTime(),
            device.getStateSnapshot().block()).block();
        assertNull(original.getValueSince());
        Manager manager = new Manager();
        manager.restore(first, original);
        manager.hookMode = "error";
        assertThrows(IllegalStateException.class, () -> manager.install(session(device)));
        assertNull(device.getStateSnapshot().block().getValueSince());
        assertTrue(manager.confirm(first));
        assertNull(device.getStateSnapshot().block().getValueSince());
    }

    @Test
    public void compensationCannotReplaceAnOwnerThatWasAcceptedElsewhere() {
        Manager manager = new Manager();
        DeviceOperator device = operator();
        DeviceSession first = session(device);
        manager.install(first);
        AtomicReference<DeviceStateSnapshot> foreign = new AtomicReference<>();
        manager.hookMode = "error";
        manager.beforeHookFailure = () -> foreign.set(device.claimSession("other-node", "other-session", null,
            -1, 1000, device.getStateSnapshot().block()).block());
        DeviceSession candidate = session(device);
        assertThrows(IllegalStateException.class, () -> manager.install(candidate));
        assertEquals(foreign.get().getSessionRevision(), device.getStateSnapshot().block().getSessionRevision());
        assertEquals("other-node", device.getConnectionServerId().block());
        assertSame(first, manager.getSession("device").block());
        assertFalse(manager.confirm(first));
        verify(first, never()).close();
        verify(candidate).close();
        assertEquals(1, manager.events.size());
    }

    private static class MarkerRef extends AbstractDeviceSessionManager.DeviceSessionRef {
        MarkerRef(String id, AbstractDeviceSessionManager manager, DeviceSession session) { super(id, manager, session); }
    }

    private static class Manager extends LocalDeviceSessionManager {
        final List<DeviceSessionEvent> events = new ArrayList<>();
        Mono<Boolean> remoteAvailability = Mono.just(false);
        int peerCalls;
        int peerSubscriptions;
        String hookMode;
        Runnable beforeHookFailure;
        boolean failRegisterEvent;
        Manager() { listenEvent(event -> Mono.fromRunnable(() -> events.add(event))); }
        @Override protected Mono<Boolean> remoteSessionIsAlive(String deviceId) {
            peerCalls++;
            return Mono.defer(() -> { peerSubscriptions++; return remoteAvailability; });
        }
        @Override protected Mono<DeviceSession> handleSessionCompute(DeviceSession old, DeviceSession next, DeviceStateSnapshot owner) {
            if ("error".equals(hookMode)) {
                if (beforeHookFailure != null) beforeHookFailure.run();
                return Mono.error(new IllegalStateException("hook failed"));
            }
            return "empty".equals(hookMode) ? Mono.empty() : Mono.just(next);
        }
        @Override protected Mono<Void> fireEvent(DeviceSessionEvent event) {
            return failRegisterEvent && event.getType() == DeviceSessionEvent.Type.register
                ? Mono.error(new IllegalStateException("register event failed")) : super.fireEvent(event);
        }
        DeviceSession install(DeviceSession session) { return compute("device", previous -> Mono.just(session)).block(); }
        DeviceStateSnapshot owner(DeviceSession session) {
            DeviceSessionRef ref = localSessions.get("device");
            return ref == null ? null : ref.owner(session);
        }
        boolean confirm(DeviceSession session) { return Boolean.TRUE.equals(syncConnectionInfo(session.getOperator(), session).block()); }
        Mono<Long> removeCluster() { return removeFromCluster("device"); }
        DeviceSessionRef restore(DeviceSession session, DeviceStateSnapshot owner) {
            DeviceSessionRef ref = newDeviceSessionRef("device", this, session, owner);
            localSessions.put("device", ref);
            return ref;
        }
        void drainClose(DeviceStateSnapshot expected) {
            closeSink.asFlux().take(1).concatMap(pending -> {
                assertSame(expected, pending.owner());
                return closeSessionSafe(pending.session(), pending.owner());
            }).then().block();
        }
    }
}
