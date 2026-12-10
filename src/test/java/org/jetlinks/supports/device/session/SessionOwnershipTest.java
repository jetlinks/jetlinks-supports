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

    @Test public void unchangedPhysicalSessionKeepsTheExistingNoWriteFastPath() {
        Manager m=new Manager();DeviceOperator d=operator();DeviceSession same=session(d);m.install(same);
        long revision=d.getStateSnapshot().block().getRevision();m.install(same);
        assertEquals(revision,d.getStateSnapshot().block().getRevision());assertEquals(2,m.hooks);
        verify(same,never()).close();
    }
    @Test public void replacedLoadingRefStillReturnsThePublishedWinnerToItsOldSubscriber() {
        Manager manager = new Manager();
        DeviceOperator device = operator();
        Sinks.One<DeviceSession> source = Sinks.one();
        AtomicReference<DeviceSession> originalResult = new AtomicReference<>();
        manager.compute("device", ignored -> source.asMono()).subscribe(originalResult::set);
        assertEquals(Long.valueOf(0), manager.remove("device", true).block());
        DeviceSession winner = session(device);
        manager.install(winner);
        DeviceSession lateCandidate = session(device);
        source.tryEmitValue(lateCandidate);
        assertSame(winner, originalResult.get());
        assertSame(winner, manager.getSession("device").block());
        verify(lateCandidate).close();
        verify(winner, never()).close();
    }

    @Test public void sameNodeReplacementAcceptsBeforePublishingAndClosesOnlyTheOldSession() {
        Manager m=new Manager();DeviceOperator d=operator();DeviceSession first=session(d);DeviceSession second=session(d);
        assertSame(first,m.install(first));assertSame(second,m.install(second));
        verify(first).close();verify(second,never()).close();assertSame(second,m.getSession("device").block());
    }
    @Test public void failedHookKeepsOldConnectionAndDoesNotWriteGhostOnline() {
        Manager m=new Manager();DeviceOperator d=operator();m.failHook=true;DeviceSession candidate=session(d);
        try {m.install(candidate);fail();}catch(IllegalStateException expected){}
        assertEquals(DeviceState.offline,d.getState().block().byteValue());assertEquals(Long.valueOf(0),m.totalSessions(true).block());verify(candidate).close();
        m.failHook=false;DeviceSession first=session(d);m.install(first);long rev=d.getStateSnapshot().block().getRevision();
        m.failHook=true;candidate=session(d);try{m.install(candidate);fail();}catch(IllegalStateException expected){}
        assertSame(first,m.getSession("device").block());verify(first,never()).close();assertTrue(d.getStateSnapshot().block().getRevision()>rev);assertEquals(DeviceState.online,d.getState().block().byteValue());
    }
    @Test public void falseAndEmptyLegacyOnlineDoNotPublishCandidatesOrCloseOld() {
        for(Mono<Boolean> rejection:List.of(Mono.just(false),Mono.<Boolean>empty())) {
            Manager m=new Manager();DeviceOperator d=mock(DeviceOperator.class,CALLS_REAL_METHODS);
            when(d.getState()).thenReturn(Mono.just(DeviceState.online));when(d.online(any(),any(),anyLong())).thenReturn(Mono.just(true));
            DeviceSession first=session(d);m.install(first);int initialized=m.hooks;when(d.online(any(),any(),anyLong())).thenReturn(rejection);
            DeviceSession next=session(d);assertSame(first,m.install(next));verify(first,never()).close();verify(next).close();
            assertSame(first,m.getSession("device").block());assertEquals(initialized,m.hooks);
        }
    }
    @Test public void localReplacementMakesQueuedOldCloseNonFinal() {
        Manager m=new Manager();DeviceOperator d=operator();DeviceSession first=session(d);m.install(first);
        m.setSessionCloseConcurrency(0);m.remove("device",true).block();DeviceSession next=session(d);m.install(next);m.drain();
        assertEquals(DeviceState.online,d.getState().block().byteValue());assertSame(next,m.getSession("device").block());
        assertTrue(m.events.get(m.events.size()-1).isClusterExists());
    }
    @Test public void queuedCloseWaitsForFailedLocalCandidateAndEmitsFinalUnregister() {
        Manager manager = new Manager();
        DeviceOperator device = operator();
        DeviceSession old = session(device);
        manager.install(old);
        manager.setSessionCloseConcurrency(0);
        manager.remove("device", true).block();
        Sinks.One<DeviceSession> initialization = Sinks.one();
        manager.pendingHook = initialization.asMono();
        DeviceSession candidate = session(device);
        AtomicReference<Throwable> rejected = new AtomicReference<>();
        manager.compute("device", ignored -> Mono.just(candidate)).subscribe(ignored -> {}, rejected::set);
        AtomicBoolean closed = new AtomicBoolean();
        manager.drainAsync().subscribe(ignored -> {}, error -> { throw new AssertionError(error); }, () -> closed.set(true));
        assertFalse(closed.get());
        assertEquals(1, manager.events.size());
        initialization.tryEmitError(new IllegalStateException("candidate initialization failed"));
        assertTrue(closed.get());
        assertNotNull(rejected.get());
        assertEquals(Byte.valueOf(DeviceState.offline), device.getState().block());
        assertEquals(2, manager.events.size());
        DeviceSessionEvent event = manager.events.get(1);
        assertEquals(DeviceSessionEvent.Type.unregister, event.getType());
        assertFalse(event.isClusterExists());
        verify(candidate).close();
    }

    @Test public void queuedCloseWaitsForPublishedLocalCandidateAndKeepsItOnline() {
        Manager manager = new Manager();
        DeviceOperator device = operator();
        DeviceSession old = session(device);
        manager.install(old);
        manager.setSessionCloseConcurrency(0);
        manager.remove("device", true).block();
        Sinks.One<DeviceSession> initialization = Sinks.one();
        manager.pendingHook = initialization.asMono();
        DeviceSession candidate = session(device);
        AtomicReference<DeviceSession> accepted = new AtomicReference<>();
        manager.compute("device", ignored -> Mono.just(candidate)).subscribe(accepted::set);
        Long since = device.getStateSnapshot().block().getValueSince();
        AtomicBoolean closed = new AtomicBoolean();
        manager.drainAsync().subscribe(ignored -> {}, error -> { throw new AssertionError(error); }, () -> closed.set(true));
        assertFalse(closed.get());
        assertNull(accepted.get());
        assertEquals(1, manager.events.size());
        initialization.tryEmitValue(candidate);
        assertTrue(closed.get());
        assertSame(candidate, accepted.get());
        assertSame(candidate, manager.getSession("device").block());
        assertEquals(Byte.valueOf(DeviceState.online), device.getState().block());
        assertEquals(since, device.getStateSnapshot().block().getValueSince());
        assertEquals(3, manager.events.size());
        DeviceSessionEvent event = manager.events.get(2);
        assertEquals(DeviceSessionEvent.Type.unregister, event.getType());
        assertTrue(event.isClusterExists());
        verify(candidate, never()).close();
    }

    @Test public void conflictRepeatsCompleteProbeOnceAndPreservesConcurrentReconnect() {
        Manager m=new Manager();DeviceOperator d=operator();m.install(session(d));
        m.probe=()->{d.online("new-node","new-session").block();return Mono.just(false);};
        m.remove("device",true).block();assertEquals(2,m.probes);
        assertEquals(DeviceState.online,d.getState().block().byteValue());
        assertEquals(1,m.events.size());
    }
    @Test public void conflictWithReconnectionIsSeenByTheSecondProbe() {
        Manager m=new Manager();DeviceOperator d=operator();m.install(session(d));
        m.probe=()->{if(m.probes==1){d.online("peer","new").block();return Mono.just(false);}return Mono.just(true);};
        m.remove("device",true).block();assertEquals(2,m.probes);assertEquals(DeviceState.online,d.getState().block().byteValue());
        assertTrue(m.events.get(m.events.size()-1).isClusterExists());
    }
    @Test public void unsupportedConditionalProviderUsesOldOfflineAction() {
        InMemoryConfigStorage s=new InMemoryConfigStorage(){@Override public boolean supportsAtomicUpdates(){return false;}};
        Manager m=new Manager();DeviceOperator d=operator(s);m.install(session(d));m.remove("device",true).block();
        assertEquals(DeviceState.offline,d.getState().block().byteValue());assertNull(d.getStateSnapshot().block().getValueSince());
        assertFalse(m.events.get(m.events.size()-1).isClusterExists());
    }
    @Test public void loadingPeerInitAwaitsAcceptanceAndFailedCandidateDoesNotKeepItAlive() {
        Manager m=new Manager();DeviceOperator d=operator();Sinks.One<DeviceSession> gate=Sinks.one();
        m.compute("device",ignored->gate.asMono()).subscribe(ignored->{},ignored->{});
        AtomicReference<Boolean> init=new AtomicReference<>();m.doInit("device").subscribe(init::set);
        assertNull(init.get());m.failHook=true;gate.tryEmitValue(session(d));
        assertEquals(Boolean.FALSE,init.get());assertEquals(DeviceState.offline,d.getState().block().byteValue());
    }
    @Test public void simultaneousLastClosesKeepOneContinuousOfflinePeriod() {
        DeviceOperator d=operator();Manager a=new Manager();Manager b=new Manager();a.install(session(d));b.install(session(d));
        Sinks.One<Boolean> probeA=Sinks.one();Sinks.One<Boolean> probeB=Sinks.one();
        a.probe=()->a.probes==1?probeA.asMono():Mono.just(false);
        b.probe=()->b.probes==1?probeB.asMono():Mono.just(false);
        AtomicBoolean closedA=new AtomicBoolean();AtomicBoolean closedB=new AtomicBoolean();
        a.remove("device",true).subscribe(ignored->closedA.set(true));b.remove("device",true).subscribe(ignored->closedB.set(true));
        assertFalse(closedA.get());assertFalse(closedB.get());probeA.tryEmitValue(false);
        Long since=d.getStateSnapshot().block().getValueSince();probeB.tryEmitValue(false);
        assertTrue(closedA.get());assertTrue(closedB.get());assertEquals(DeviceState.offline,d.getState().block().byteValue());
        assertEquals(since,d.getStateSnapshot().block().getValueSince());assertEquals(2,b.probes);
    }
    @Test public void queuedClosePreservesAnAlreadyDisabledDevice() {
        Manager manager = new Manager();
        InMemoryConfigStorage storage = new InMemoryConfigStorage();
        DeviceOperator device = operator(storage);
        manager.install(session(device));
        manager.setSessionCloseConcurrency(0);
        manager.remove("device", true).block();
        device.putState(DeviceState.noActive).block();
        DeviceStateSnapshot disabled = device.getStateSnapshot().block();
        manager.drain();
        DeviceStateSnapshot after = device.getStateSnapshot().block();
        assertEquals(DeviceState.noActive, after.getState());
        assertEquals(disabled.getRevision(), after.getRevision());
        assertEquals(disabled.getValueSince(), after.getValueSince());
        assertNull(storage.getConfig("offlineTime").block());
        assertEquals(2, manager.events.size());
        DeviceSessionEvent event = manager.events.get(1);
        assertEquals(DeviceSessionEvent.Type.unregister, event.getType());
        assertFalse(event.isClusterExists());
        assertEquals(0, manager.getCloseWip());
    }

    @Test public void disableDuringLastCloseProbeSurvivesTheConflictRecheck() {
        Manager manager = new Manager();
        DeviceOperator device = operator();
        manager.install(session(device));
        Sinks.One<Boolean> probe = Sinks.one();
        manager.probe = () -> manager.probes == 1 ? probe.asMono() : Mono.just(false);
        AtomicReference<Long> removed = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        manager.remove("device", true).subscribe(removed::set, failure::set);
        assertNull(removed.get());
        device.putState(DeviceState.noActive).block();
        DeviceStateSnapshot disabled = device.getStateSnapshot().block();
        probe.tryEmitValue(false);
        assertNull(failure.get());
        assertEquals(Long.valueOf(1), removed.get());
        assertEquals(2, manager.probes);
        DeviceStateSnapshot after = device.getStateSnapshot().block();
        assertEquals(DeviceState.noActive, after.getState());
        assertEquals(disabled.getRevision(), after.getRevision());
        assertEquals(disabled.getValueSince(), after.getValueSince());
        assertEquals(2, manager.events.size());
        assertEquals(DeviceSessionEvent.Type.unregister, manager.events.get(1).getType());
        assertFalse(manager.events.get(1).isClusterExists());
        assertEquals(0, manager.getCloseWip());
    }

    private static class Manager extends LocalDeviceSessionManager {
        final List<DeviceSessionEvent> events=new ArrayList<>();boolean failHook;int probes;int hooks;
        Mono<DeviceSession> pendingHook;
        java.util.function.Supplier<Mono<Boolean>> probe=()->Mono.just(false);
        Manager(){listenEvent(e->Mono.fromRunnable(()->events.add(e)));}
        @Override protected Mono<Boolean> initSessionConnection(DeviceSession s){probes++;return probe.get();}
        @Override protected Mono<DeviceSession> handleSessionCompute(DeviceSession old,DeviceSession next){hooks++;return failHook?Mono.error(new IllegalStateException("hook failed")):pendingHook == null ? Mono.just(next) : pendingHook;}
        DeviceSession install(DeviceSession s){return compute("device",previous->Mono.just(s)).block();}
        Mono<Void> drainAsync(){return closeSink.asFlux().take(1).concatMap(this::closeSessionSafe).then();}
        void drain(){drainAsync().block();}
    }
}
