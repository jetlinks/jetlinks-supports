package org.jetlinks.supports.device.session;

import org.jetlinks.core.device.*;
import org.jetlinks.core.device.session.DeviceSessionEvent;
import org.jetlinks.core.message.codec.DefaultTransport;
import org.jetlinks.core.server.session.*;
import org.jetlinks.supports.test.InMemoryDeviceRegistry;
import org.junit.Test;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.Assert.*;

/** 真实会话管理器与公开设备注册表，条件失败不能回到普通 online 写入。 */
public class ConditionalDeviceSessionTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(8);

    @Test
    public void loadedViewDoesNotWaitForAnInitializingSession() {
        try (Fixture f = new Fixture()) {
            Sinks.One<DeviceSession> created = Sinks.one();
            var pending = f.first.compute("device", created.asMono(), null).subscribe();
            try {
                assertNull(f.first.getLoadedSession("device").block(TIMEOUT));
                Session session = f.session(); created.tryEmitValue(session);
                assertSame(session, f.first.getLoadedSession("device").block(TIMEOUT));
            } finally { pending.dispose(); }
        }
    }

    @Test
    public void closingTheOldNodeCannotClearTheNewNodesGeneration() {
        try (Fixture f = new Fixture()) {
            Session old = f.session(); f.first.compute("device", Mono.just(old), null).block(TIMEOUT);
            Session current = f.session(); f.second.compute("device", Mono.just(current), null).block(TIMEOUT);
            f.first.remove("device", true).block(TIMEOUT);
            assertEquals("node-b", f.device.getConnectionServerId().block(TIMEOUT));
            assertEquals(current.id, f.device.getSessionId().block(TIMEOUT));
        }
    }

    @Test
    public void acceptedConnectionIsPublishedAndItsSynchronizationUsesTheSameConditionalPath() {
        try (Fixture f = new Fixture()) {
            Session session = f.session();
            assertSame(session, f.first.compute("device", Mono.just(session), null).block(TIMEOUT));
            assertEquals("node-a", f.device.getConnectionServerId().block(TIMEOUT));
            assertEquals(session.getId(), f.device.getSessionId().block(TIMEOUT));
            assertEquals(1, f.registrations.get());
            assertTrue(f.first.checkAlive("device", true).block(TIMEOUT));
            assertEquals(2, session.publications.get());
            assertEquals(1, f.registrations.get());
        }
    }

    @Test
    public void staleConnectionPausedBeforePublicationCannotOverrideANewNodeOrEmitAnOnlineEvent() {
        try (Fixture f = new Fixture()) {
            Session first = f.session(), second = f.session();
            Sinks.Empty<Void> captured = Sinks.empty(), release = Sinks.empty();
            first.beforeWrite = () -> { captured.tryEmitEmpty(); return release.asMono(); };
            StepVerifier.create(f.first.compute("device", Mono.just(first), null))
                .then(() -> {
                    captured.asMono().block(TIMEOUT);
                    assertSame(second, f.second.compute("device", Mono.just(second), null).block(TIMEOUT));
                    release.tryEmitEmpty();
                }).verifyComplete();
            assertFalse(first.isAlive());
            assertNull(f.first.getSession("device", false).block(TIMEOUT));
            assertEquals("node-b", f.device.getConnectionServerId().block(TIMEOUT));
            assertEquals(second.getId(), f.device.getSessionId().block(TIMEOUT));
            assertEquals(0, f.registrations.get());
        }
    }

    @Test
    public void aPreviouslyPublishedOldSessionCannotReclaimTheRouteDuringAliveChecksOrInitialization() {
        try (Fixture f = new Fixture()) {
            Session first = f.session();
            f.first.compute("device", Mono.just(first), null).block(TIMEOUT);
            Session second = f.session();
            f.second.compute("device", Mono.just(second), null).block(TIMEOUT);
            long revision = f.device.getStateSnapshot().block(TIMEOUT).getRevision();
            assertFalse(f.first.checkAlive("device", true).block(TIMEOUT));
            assertFalse(f.first.doInit("device").block(TIMEOUT));
            assertEquals("node-b", f.device.getConnectionServerId().block(TIMEOUT));
            assertEquals(second.getId(), f.device.getSessionId().block(TIMEOUT));
            assertEquals(revision, f.device.getStateSnapshot().block(TIMEOUT).getRevision());
        }
    }

    @Test
    public void falseOrEmptyConditionalResultsDoNotPublishOrFallBackToOrdinaryOnline() {
        for (Mono<Boolean> rejected : java.util.List.of(Mono.just(false), Mono.<Boolean>empty())) {
            try (Fixture f = new Fixture()) {
                Session session = f.session(); session.result = rejected;
                assertNull(f.first.compute("device", Mono.just(session), null).block(TIMEOUT));
                assertFalse(session.isAlive()); assertEquals(0, f.registrations.get());
                assertNull(f.device.getConnectionServerId().block(TIMEOUT));
                assertNull(f.first.getSession("device", false).block(TIMEOUT));
            }
        }
    }

    @Test
    public void conditionalErrorsPropagateAndNeverPublishTheCandidate() {
        try (Fixture f = new Fixture()) {
            Session session = f.session(); session.result = Mono.error(new IllegalStateException("admission unavailable"));
            StepVerifier.create(f.first.compute("device", Mono.just(session), null))
                .expectErrorMessage("admission unavailable").verify(TIMEOUT);
            assertFalse(session.isAlive()); assertEquals(0, f.registrations.get());
            assertNull(f.device.getConnectionServerId().block(TIMEOUT));
        }
    }

    @Test
    public void rejectedReplacementKeepsTheOldPublishedSessionAndDoesNotReplaceItsId() {
        try (Fixture f = new Fixture()) {
            Session old = f.session(); f.first.compute("device", Mono.just(old), null).block(TIMEOUT);
            Session rejected = f.session(); rejected.result = Mono.just(false);
            assertSame(old, f.first.compute("device", Mono.just(rejected), ignored -> Mono.just(rejected)).block(TIMEOUT));
            assertSame(old, f.first.getSession("device", false).block(TIMEOUT));
            assertTrue(old.isAlive()); assertFalse(rejected.isAlive());
            assertEquals(old.getId(), f.device.getSessionId().block(TIMEOUT)); assertEquals(1, f.registrations.get());
        }
    }

    @Test
    public void standardKeepOnlineWrapperStillUsesTheConditionalPublisher() {
        try (Fixture f = new Fixture()) {
            Session session = f.session(); session.result = Mono.just(false);
            DeviceSession wrapped = new KeepOnlineSession(session, Duration.ofMinutes(1));
            assertNull(f.first.compute("device", Mono.just(wrapped), null).block(TIMEOUT));
            assertEquals(1, session.publications.get());
            assertEquals(0, f.registrations.get()); assertNull(f.device.getConnectionServerId().block(TIMEOUT));
        }
    }

    @Test
    public void standardKeepOnlineWrapperCannotOverwriteOrRemoveANewerGeneration() {
        try (Fixture f = new Fixture()) {
            Session old = f.session();
            DeviceSession wrapped = new KeepOnlineSession(old, Duration.ofMinutes(1));
            assertSame(wrapped, f.first.compute("device", Mono.just(wrapped), null).block(TIMEOUT));
            assertTrue(f.first.checkAlive("device", true).block(TIMEOUT));
            assertEquals(2, old.publications.get());
            Session current = f.session();
            f.second.compute("device", Mono.just(current), null).block(TIMEOUT);
            long revision = f.device.getStateSnapshot().block(TIMEOUT).getRevision();

            assertFalse(f.first.checkAlive("device", true).block(TIMEOUT));
            f.first.remove("device", true).block(TIMEOUT);
            assertEquals("node-b", f.device.getConnectionServerId().block(TIMEOUT));
            assertEquals(current.getId(), f.device.getSessionId().block(TIMEOUT));
            assertEquals(revision, f.device.getStateSnapshot().block(TIMEOUT).getRevision());
        }
    }

    @Test
    public void standardWrapperCannotChangeGenerationDuringAnInflightRegistration() {
        try (Fixture f = new Fixture()) {
            Session candidate = f.session(), replacement = f.session();
            KeepOnlineSession wrapper = new KeepOnlineSession(candidate, Duration.ofMinutes(1));
            Sinks.Empty<Void> captured = Sinks.empty(), release = Sinks.empty();
            candidate.beforeWrite = () -> { captured.tryEmitEmpty(); return release.asMono(); };
            StepVerifier.create(f.first.compute("device", Mono.just(wrapper), null))
                .then(() -> {
                    captured.asMono().block(TIMEOUT);
                    assertThrows(IllegalArgumentException.class, () -> wrapper.replaceWith(replacement));
                    release.tryEmitEmpty();
                }).expectNext(wrapper).verifyComplete();
            assertEquals(candidate.getId(), f.device.getSessionId().block(TIMEOUT));
            assertEquals(0, replacement.publications.get());
            assertSame(candidate, wrapper.getParent());
        }
    }

    @Test
    public void closeUsesThePublisherCapturedBeforeTheWrapperCloses() {
        try (Fixture f = new Fixture()) {
            Session old = f.session();
            java.util.concurrent.atomic.AtomicReference<Session> delegate = new java.util.concurrent.atomic.AtomicReference<>(old);
            Session[] replacement = new Session[1];
            DeviceSession wrapper = new LostDeviceSession(old.getId(), f.device, DefaultTransport.TCP) {
                @Override public boolean isAlive() { return delegate.get().isAlive(); }
                @Override public boolean isWrapFrom(Class<?> type) { return type.isInstance(this) || delegate.get().isWrapFrom(type); }
                @Override public <T> T unwrap(Class<T> type) { return type.isInstance(this) ? type.cast(this) : delegate.get().unwrap(type); }
                @Override public void close() { if (replacement[0] != null) delegate.set(replacement[0]); }
            };
            f.first.compute("device", Mono.just(wrapper), null).block(TIMEOUT);
            replacement[0] = f.session();
            f.second.compute("device", Mono.just(replacement[0]), null).block(TIMEOUT);
            f.first.remove("device", true).block(TIMEOUT);
            assertEquals("node-b", f.device.getConnectionServerId().block(TIMEOUT));
            assertEquals(replacement[0].getId(), f.device.getSessionId().block(TIMEOUT));
        }
    }

    @Test
    public void sameDeviceWrongGenerationWrapperCannotFallBackToOrdinaryOnline() {
        try (Fixture f = new Fixture()) {
            Session candidate = f.session();
            KeepOnlineSession invalid = new KeepOnlineSession(candidate, Duration.ofMinutes(1)) {
                @Override public String getId() { return "different-generation"; }
            };
            StepVerifier.create(f.first.compute("device", Mono.just(invalid), null))
                .expectError(IllegalStateException.class).verify(TIMEOUT);
            assertEquals(0, candidate.publications.get());
            assertNull(f.device.getConnectionServerId().block(TIMEOUT));
        }
    }

    @Test
    public void childRegistrationSynchronizationAndCloseCannotPublishOrRemoveItsParent() {
        for (boolean keepOnline : new boolean[]{false, true}) {
            try (Fixture f = new Fixture()) {
                Session parent = f.session();
                f.first.compute("device", Mono.just(parent), null).block(TIMEOUT);
                DeviceOperator childDevice = InMemoryDeviceRegistry.create()
                    .register(DeviceInfo.builder().id("child").build()).block(TIMEOUT);
                DeviceSession child = new ChildrenDeviceSession("child", parent, childDevice);
                if (keepOnline) child = new KeepOnlineSession(child, Duration.ofMinutes(1));
                int publications = parent.publications.get();
                long parentRevision = f.device.getStateSnapshot().block(TIMEOUT).getRevision();

                assertSame(child, f.first.compute("child", Mono.just(child), null).block(TIMEOUT));
                assertEquals("node-a", childDevice.getConnectionServerId().block(TIMEOUT));
                assertTrue(f.first.checkAlive("child", true).block(TIMEOUT));
                assertEquals(publications, parent.publications.get());

                f.first.remove("child", true).block(TIMEOUT);
                assertEquals(Byte.valueOf(DeviceState.offline), childDevice.getState().block(TIMEOUT));
                assertEquals("node-a", f.device.getConnectionServerId().block(TIMEOUT));
                assertEquals(parent.getId(), f.device.getSessionId().block(TIMEOUT));
                assertEquals(parentRevision, f.device.getStateSnapshot().block(TIMEOUT).getRevision());
                assertTrue(parent.isAlive());
                assertSame(parent, f.first.getLoadedSession("device").block(TIMEOUT));
            }
        }
    }

    @Test
    public void ordinarySessionsRetainTheirExistingPublicationBehavior() {
        try (Fixture f = new Fixture()) {
            DeviceSession ordinary = new LostDeviceSession("device", f.device, DefaultTransport.MQTT) {
                @Override public boolean isAlive() { return true; }
                @Override public Mono<Boolean> isAliveAsync() { return Mono.just(true); }
            };
            assertSame(ordinary, f.first.compute("device", Mono.just(ordinary), null).block(TIMEOUT));
            assertEquals("node-a", f.device.getConnectionServerId().block(TIMEOUT));
            assertTrue(f.first.checkAlive("device", true).block(TIMEOUT)); assertEquals(1, f.registrations.get());
            f.first.remove("device", true).block(TIMEOUT);
            assertEquals(Byte.valueOf(DeviceState.offline), f.device.getState().block(TIMEOUT));
        }
    }

    @Test
    public void ordinaryKeepOnlineWrapperRetainsItsExistingLifecycle() {
        try (Fixture f = new Fixture()) {
            DeviceSession ordinary = new LostDeviceSession("device", f.device, DefaultTransport.TCP);
            DeviceSession wrapped = new KeepOnlineSession(ordinary, Duration.ofMinutes(1));
            assertFalse(wrapped instanceof ConditionalDeviceSession);
            assertSame(wrapped, f.first.compute("device", Mono.just(wrapped), null).block(TIMEOUT));
            assertTrue(f.first.checkAlive("device", true).block(TIMEOUT));
            assertEquals("node-a", f.device.getConnectionServerId().block(TIMEOUT));
            f.first.remove("device", true).block(TIMEOUT);
            assertEquals(Byte.valueOf(DeviceState.offline), f.device.getState().block(TIMEOUT));
        }
    }

    @Test
    public void failedReplacementCleanupCannotResynchronizeAnOldSessionOverANewerNode() {
        try (Fixture f = new Fixture()) {
            Session old = f.session(); f.first.compute("device", Mono.just(old), null).block(TIMEOUT);
            Session candidate = f.session();
            Sinks.Empty<Void> captured = Sinks.empty(), release = Sinks.empty();
            f.first.hook = current -> {
                captured.tryEmitEmpty();
                return release.asMono().then(Mono.error(new IllegalStateException("initialization rejected")));
            };
            java.util.concurrent.atomic.AtomicReference<Session> latest = new java.util.concurrent.atomic.AtomicReference<>();
            java.util.concurrent.atomic.AtomicLong revision = new java.util.concurrent.atomic.AtomicLong();
            StepVerifier.create(f.first.compute("device", Mono.just(candidate), ignored -> Mono.just(candidate)))
                .then(() -> {
                    captured.asMono().block(TIMEOUT);
                    Session second = f.session(); latest.set(second);
                    f.second.compute("device", Mono.just(second), null).block(TIMEOUT);
                    revision.set(f.device.getStateSnapshot().block(TIMEOUT).getRevision());
                    release.tryEmitEmpty();
                }).expectErrorMessage("initialization rejected").verify(TIMEOUT);
            assertFalse(candidate.isAlive()); assertTrue(old.isAlive());
            assertSame(old, f.first.getSession("device", false).block(TIMEOUT));
            assertEquals("node-b", f.device.getConnectionServerId().block(TIMEOUT));
            assertEquals(latest.get().getId(), f.device.getSessionId().block(TIMEOUT));
            assertEquals(revision.get(), f.device.getStateSnapshot().block(TIMEOUT).getRevision());
        }
    }

    @Test
    public void rejectedIdentityMustCloseCandidate() {
        try (Fixture f = new Fixture()) {
            Session candidate = f.session();
            KeepOnlineSession invalid = new KeepOnlineSession(candidate, Duration.ofMinutes(1)) {
                @Override public String getId() { return "different-generation"; }
            };
            StepVerifier.create(f.first.compute("device", Mono.just(invalid), null))
                .expectError(IllegalStateException.class).verify(TIMEOUT);
            assertFalse("invalid candidate connection should be closed", candidate.isAlive());
        }
    }
    @Test
    public void synchronousUnpublishFailureMustReleaseCloseCounter() {
        try (Fixture f = new Fixture()) {
            Session candidate = new Session(f.device, f.device.getStateSnapshot().block(TIMEOUT).getRevision()) {
                @Override public Mono<Boolean> unpublishConnection(String serverId,long now) {
                    throw new IllegalStateException("synchronous-unpublish-failure");
                }
            };
            f.first.compute("device",Mono.just(candidate),null).block(TIMEOUT);
            StepVerifier.create(Mono.defer(() -> f.first.remove("device",true)))
                .expectErrorMessage("synchronous-unpublish-failure").verify(TIMEOUT);
            assertEquals("close counter must be released",0,f.first.getCloseWip());
        }
    }
    @Test
    public void cleanupFailureMustNotReplaceInitializationFailure() {
        try (Fixture f = new Fixture()) {
            Session candidate = new Session(f.device, f.device.getStateSnapshot().block(TIMEOUT).getRevision()) {
                @Override public Mono<Boolean> unpublishConnection(String serverId,long now) {
                    return Mono.error(new IllegalStateException("cleanup-failure"));
                }
            };
            f.first.hook = ignored -> Mono.error(new IllegalStateException("initialization-failure"));
            StepVerifier.create(f.first.compute("device",Mono.just(candidate),null))
                .expectErrorMatches(error -> "initialization-failure".equals(error.getMessage())
                    && error.getSuppressed().length == 1
                    && "cleanup-failure".equals(error.getSuppressed()[0].getMessage())).verify(TIMEOUT);
        }
    }

    private static class Fixture implements AutoCloseable {
        final DeviceOperator device = InMemoryDeviceRegistry.create().register(DeviceInfo.builder().id("device").build()).block(TIMEOUT);
        final TestManager first = new TestManager("node-a"), second = new TestManager("node-b");
        final AtomicInteger registrations = new AtomicInteger();
        Fixture() {
            first.listenEvent(event -> {
                if (event.getType() == DeviceSessionEvent.Type.register) registrations.incrementAndGet();
                return Mono.empty();
            });
        }
        Session session() { return new Session(device, device.getStateSnapshot().block(TIMEOUT).getRevision()); }
        public void close() { first.shutdown(); second.shutdown(); }
    }

    private static class TestManager extends LocalDeviceSessionManager {
        final String id;
        java.util.function.Function<DeviceSession, Mono<DeviceSession>> hook = Mono::just;
        TestManager(String id) { this.id = id; }
        @Override public String getCurrentServerId() { return id; }
        @Override protected Mono<DeviceSession> handleSessionCompute(DeviceSession old, DeviceSession current) {
            return hook.apply(current);
        }
    }

    private static class Session extends LostDeviceSession implements ConditionalDeviceSession {
        final String id = UUID.randomUUID().toString();
        final long revision;
        final AtomicBoolean active = new AtomicBoolean(true), published = new AtomicBoolean();
        final AtomicInteger publications = new AtomicInteger();
        Supplier<Mono<Void>> beforeWrite = Mono::empty;
        Mono<Boolean> result;
        Session(DeviceOperator device, long revision) { super("device", device, DefaultTransport.MQTT); this.revision = revision; }
        @Override public String getId() { return id; }
        @Override public boolean isAlive() { return active.get(); }
        @Override public Mono<Boolean> isAliveAsync() { return Mono.just(isAlive()); }
        @Override public void close() { active.set(false); }
        @Override public Mono<Boolean> unpublishConnection(String serverId, long time) {
            return getOperator().unpublishConnection(serverId, id).hasElement();
        }
        @Override public Mono<Boolean> publishConnection(String serverId, long onlineTime) {
            publications.incrementAndGet();
            if (result != null) return result;
            Mono<DeviceStateSnapshot> write = published.get()
                ? getOperator().getStateSnapshot().flatMap(snapshot -> getOperator().getSessionId().filter(id::equals)
                    .flatMap(ignored -> getOperator().compareAndSetOnline(snapshot.getRevision(), serverId, id, null, onlineTime)))
                : getOperator().compareAndSetOnline(revision, serverId, id, null, onlineTime);
            return beforeWrite.get().then(write).doOnNext(accepted -> published.set(true)).hasElement();
        }
    }
}
