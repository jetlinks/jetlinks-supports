package org.jetlinks.supports.device.session;

import lombok.Getter;
import lombok.Setter;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.jctools.maps.NonBlockingHashMap;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceState;
import org.jetlinks.core.device.DeviceStateSnapshot;
import org.jetlinks.core.device.session.DeviceSessionObservationBatchRequest;
import org.jetlinks.core.device.session.DeviceSessionObservations;
import org.jetlinks.core.device.session.DeviceSessionEvent;
import org.jetlinks.core.device.session.DeviceSessionInfo;
import org.jetlinks.core.device.session.DeviceSessionObservationRequest;
import org.jetlinks.core.device.session.DeviceSessionReadResult;
import org.jetlinks.core.device.session.DeviceSessionStatistics;
import org.jetlinks.core.device.session.DeviceSessionManager;
import org.jetlinks.core.server.session.ChildrenDeviceSession;
import org.jetlinks.core.server.session.DeviceSession;
import org.jetlinks.core.server.session.ConditionalDeviceSession;
import org.jetlinks.core.server.ClientConnection;
import org.jetlinks.core.server.ConnectionMetrics;
import org.jetlinks.core.server.ConnectionMetricsInfo;
import org.jetlinks.core.server.session.ClientConnectionSession;
import org.jetlinks.core.trace.DeviceTracer;
import org.jetlinks.core.trace.MonoTracer;
import org.jetlinks.core.utils.Reactors;
import org.jetlinks.core.utils.json.ObjectMappers;
import org.reactivestreams.Publisher;
import org.springframework.util.ObjectUtils;
import org.springframework.util.StringUtils;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.util.context.Context;
import reactor.util.context.ContextView;

import javax.annotation.Nonnull;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.HashSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

@Slf4j
public abstract class AbstractDeviceSessionManager implements DeviceSessionManager {

    private static final AtomicLongFieldUpdater<AbstractDeviceSessionManager>
        CLOSE_WIP = AtomicLongFieldUpdater.newUpdater(AbstractDeviceSessionManager.class, "closeWip");

    protected final Map<String, DeviceSessionRef> localSessions = new NonBlockingHashMap<>(2048);

    private final List<Function<DeviceSessionEvent, Mono<Void>>> sessionEventHandlers = new CopyOnWriteArrayList<>();

    protected final Disposable.Composite disposable = Disposables.composite();

    @Setter
    @Getter
    private Duration sessionLoadTimeout = Duration.ofSeconds(5);

    @Getter
    @Setter
    private Duration sessionCheckInterval = Duration.ofSeconds(30);

    @Getter
    @Setter
    private Duration sessionCheckDelay = Duration.ofMinutes(2);

    // 检查会话是否存活的并行度
    @Setter
    private int sessionCheckConcurrency = Integer.getInteger("jetlinks.session.check.concurrency",
                                                             Runtime.getRuntime().availableProcessors() * 64);

    @Setter
    private int sessionCloseConcurrency = Integer.getInteger("jetlinks.session.close.concurrency",
                                                             3000);

    public abstract String getCurrentServerId();

    protected abstract Mono<Boolean> initSessionConnection(DeviceSession session);

    protected abstract Mono<Long> removeRemoteSession(String deviceId);

    protected abstract Mono<Long> getRemoteTotalSessions();

    protected abstract Mono<Boolean> remoteSessionIsAlive(String deviceId);

    protected abstract Mono<Boolean> checkRemoteSessionIsAlive(String deviceId);

    protected abstract Flux<DeviceSessionInfo> remoteSessions(String serverId);

    protected abstract Flux<DeviceSessionInfo> remoteDeviceSessions(String deviceId);

    protected Sinks.Many<DeviceSession> closeSink = Reactors.createMany();
    private volatile long closeWip = 0;

    public void init() {
        Scheduler scheduler = Schedulers.newSingle("device-session-checker");
        disposable.add(scheduler);
        disposable.add(
            Flux.interval(sessionCheckDelay, sessionCheckInterval, scheduler)
                .onBackpressureDrop()
                .concatMap(time -> executeInterval())
                .subscribe()
        );

        disposable.add(
            closeSink
                .asFlux()
                .bufferTimeout(1000, Duration.ofSeconds(1))
                .onBackpressureBuffer()
                .concatMap(flux -> Flux
                    .fromIterable(flux)
                    .flatMap(this::closeSessionSafe)
                    .then(), 0)
                .subscribe()
        );

    }

    protected Mono<Void> executeInterval() {
        return this
            .checkSession()
            .onErrorResume(err -> Mono.empty());
    }

    public void shutdown() {
        disposable.dispose();
    }

    public boolean isShutdown() {
        return disposable.isDisposed();
    }

    @Override
    public Mono<DeviceSession> getLoadedSession(String deviceId) {
        return Mono.defer(() -> {
            DeviceSessionRef ref = localSessions.get(deviceId);
            return ref == null || ref.isDisposed() ? Mono.empty() : Mono.justOrEmpty(ref.loaded);
        });
    }

    @Override
    public Mono<DeviceSession> getSession(String deviceId) {
        return getSession(deviceId, true);
    }

    @Override
    public Mono<DeviceSession> getSession(String deviceId,
                                          boolean unregisterWhenNotAlive) {
        if (ObjectUtils.isEmpty(deviceId)) {
            return Mono.empty();
        }
        return Mono.defer(() -> {
            DeviceSessionRef ref = localSessions.get(deviceId);
            if (ref == null || ref.isDisposed()) {
                return Mono.empty();
            }
            if (unregisterWhenNotAlive) {
                return ref.checkSessionAlive();
            }
            return ref.ref();
        });
    }

    @Override
    public Flux<DeviceSession> getSessions() {
        return Flux
            .fromIterable(localSessions.values())
            .flatMap(DeviceSessionRef::ref);
    }

    private Mono<DeviceSession> checkSessionAlive(String id) {
        DeviceSessionRef ref = localSessions.get(id);
        if (ref == null) {
            return Mono.empty();
        }
        return ref.checkSessionAlive();
    }

    @Override
    public final Mono<Long> remove(String deviceId, boolean onlyLocal) {
        if (onlyLocal) {
            return this.removeLocalSession(deviceId);
        } else {
            return Flux
                .concat(this.removeLocalSession(deviceId),
                        this.removeRemoteSession(deviceId))
                .reduce(Math::addExact);
        }
    }

    @Override
    public Mono<Long> remove(String deviceId, Predicate<DeviceSession> predicate) {
        DeviceSessionRef _ref = localSessions.get(deviceId);

        return _ref == null ? Reactors.ALWAYS_ZERO_LONG : _ref.close(predicate);
    }

    @Override
    public final Mono<Boolean> isAlive(String deviceId, boolean onlyLocal) {
        Mono<Boolean> localAlive = this
            .getSession(deviceId)
            .hasElement();
        if (onlyLocal) {
            return localAlive;
        }
        return localAlive
            .flatMap(alive -> {
                if (alive) {
                    return Reactors.ALWAYS_TRUE;
                }
                return remoteSessionIsAlive(deviceId);
            });
    }

    @Override
    public Mono<Boolean> checkAlive(String deviceId,
                                    boolean onlyLocal) {
        Mono<Boolean> localAlive = this.checkLocalAlive(deviceId);
        if (onlyLocal) {
            return localAlive;
        }
        return localAlive
            .flatMap(alive -> {
                if (alive) {
                    return Reactors.ALWAYS_TRUE;
                }
                return checkRemoteSessionIsAlive(deviceId);
            });
    }

    protected final Mono<Boolean> checkLocalAlive(String deviceId) {
        return this
            .getSession(deviceId)
            .flatMap(session -> session
                .getOperator() == null
                ? Reactors.ALWAYS_FALSE
                : syncConnectionInfo(session.getOperator(), session))
            .defaultIfEmpty(false);
    }

    protected final Mono<Boolean> syncConnectionInfo(DeviceOperator device, DeviceSession session) {
        return publishConnection(device, session, -1, "");
    }

    private Mono<Boolean> publishConnection(DeviceOperator device, DeviceSession session, long onlineTime, String missingAddress) {
        return publishConnection(device, session, onlineTime, missingAddress,
            ConditionalDeviceSession.unwrap(session));
    }

    private Mono<Boolean> publishConnection(DeviceOperator device, DeviceSession session, long onlineTime,
                                            String missingAddress, ConditionalDeviceSession conditional) {
        if (conditional != null) {
            return Mono.defer(() -> conditional
                .publishConnection(getCurrentServerId(), onlineTime)).defaultIfEmpty(false);
        }
        return device.online(getCurrentServerId(),
            session.getClientAddress().map(String::valueOf).orElse(missingAddress), onlineTime);
    }

    @Override
    public final Mono<Long> totalSessions(boolean onlyLocal) {
        Mono<Long> total = Mono.just((long) localSessions.size());
        if (onlyLocal) {
            return total;
        }
        return Mono
            .zip(total,
                 getRemoteTotalSessions(),
                 Math::addExact);
    }

    @Override
    public final Flux<DeviceSessionInfo> getSessionInfo() {
        return Flux.concat(
            getLocalSessionInfo(),
            remoteSessions(null));
    }

    @Override
    public Flux<DeviceSessionInfo> getDeviceSessionInfo(String deviceId) {
        if (StringUtils.hasText(deviceId)) {
            return Flux.concat(
                getLocalDeviceSessionInfo(deviceId),
                remoteDeviceSessions(deviceId));
        }
        return Flux.empty();
    }

    protected Flux<DeviceSessionInfo> getLocalDeviceSessionInfo(String deviceId) {
        DeviceSessionRef ref = localSessions.get(deviceId);
        if (ref == null) {
            return Flux.empty();
        }
        DeviceSession session = ref.loaded;
        if (session == null) {
            return Flux.empty();
        }
        return Flux.just(DeviceSessionInfo.of(getCurrentServerId(), session));
    }

    protected Flux<DeviceSessionInfo> getLocalDeviceSessionObservations(DeviceSessionObservationRequest request) {
        return Flux.defer(() -> {
            DeviceSessionRef ref = localSessions.get(request.deviceId());
            DeviceSession session = ref == null ? null : ref.loaded;
            if (session == null) return Flux.empty();
            return Flux.just(DeviceSessionInfo.of(getCurrentServerId(), session, request.properties(), request.metadata()));
        });
    }

    @Override
    public Mono<DeviceSessionReadResult> getDeviceSessionObservations(DeviceSessionObservationRequest request) {
        if (!StringUtils.hasText(request.deviceId())) return Mono.empty();
        return readSessionNode(getCurrentServerId(), () -> getLocalDeviceSessionObservations(request))
            .map(AbstractDeviceSessionManager::sessionResult);
    }

    @Override
    public Mono<DeviceSessionObservations> getDeviceSessionObservations(DeviceSessionObservationBatchRequest request) {
        return readSessionNode(getCurrentServerId(), () -> getLocalDeviceSessionObservations(request))
            .map(read -> mergeSessionObservationReads(request, Set.of(read.serverId()), List.of(read)));
    }

    /** 同次读取会话与连接；投影决定是否枚举连接、读取固定统计或采样子观测。 */
    protected Mono<DeviceSessionObservations> getLocalDeviceSessionObservations(DeviceSessionObservationBatchRequest request) {
        return Mono.fromSupplier(() -> {
            request.validate();
            String server = getCurrentServerId();
            Map<String, List<DeviceSessionObservations.Session>> result = new LinkedHashMap<>();
            var statistics = request.statistics();
            var projection = request.connections();
            boolean readStatistics = request.includes("statistics");
            boolean readConnections = request.includes("connections");
            boolean readSessionFixed = readStatistics && (statistics == null || statistics.stream()
                .anyMatch(id -> id.equals("metrics") || id.startsWith("metrics.")));
            boolean readConnectionFixed = readConnections && request.includes("connections.metrics");
            boolean readFixed = readSessionFixed || readConnectionFixed;
            boolean readObservation = readConnections && (projection == null || projection.stream()
                .anyMatch(id -> !id.equals("metrics") && !id.startsWith("metrics.")));
            List<String> fixedProperties = null;
            if (readFixed && !(readSessionFixed && (statistics == null || statistics.contains("metrics")))
                && !(readConnectionFixed && request.connectionMetrics() == null)) {
                var selected = new LinkedHashSet<String>();
                if (readSessionFixed) statistics.stream().filter(id -> id.startsWith("metrics."))
                    .map(id -> id.substring("metrics.".length())).forEach(selected::add);
                if (readConnectionFixed) selected.addAll(request.connectionMetrics());
                fixedProperties = List.copyOf(selected);
            }
            boolean enumerate = readConnections || readFixed || readStatistics
                && (statistics == null || statistics.contains("connectionCount"));
            Map<ClientConnection, DeviceSessionObservations.Connection> sampled = readConnections ? new IdentityHashMap<>() : Map.of();
            Map<ClientConnection, ConnectionMetricsInfo> fixed = readFixed ? new IdentityHashMap<>() : Map.of();
            for (String id : request.deviceIds()) {
                DeviceSessionRef ref = localSessions.get(id);
                DeviceSession session = ref == null ? null : ref.loaded;
                if (session == null) { result.put(id, List.of()); continue; }
                var connections = readConnections ? new ArrayList<DeviceSessionObservations.Connection>()
                    : List.<DeviceSessionObservations.Connection>of();
                var physical = enumerate && session.isWrapFrom(ClientConnectionSession.class)
                    ? List.copyOf(session.unwrap(ClientConnectionSession.class).getConnections()) : List.<ClientConnection>of();
                for (ClientConnection connection : physical) {
                    ConnectionMetrics source = null;
                    Long sampledAt = null;
                    if (readFixed && !fixed.containsKey(connection)) {
                        source = connection.metrics();
                        if (readConnectionFixed && source != null) sampledAt = System.currentTimeMillis();
                        fixed.put(connection, ConnectionMetricsInfo.capture(source, fixedProperties));
                    }
                    if (readConnections) {
                        if (!sampled.containsKey(connection)) {
                            var view = readObservation ? connection.observation() : null;
                            var observation = view == null ? null : view.sample(connection.id(), projection, request.metadata());
                            sampled.put(connection, observation == null && !readConnectionFixed ? null
                                : new DeviceSessionObservations.Connection(server, connection.id(), observation,
                                    readConnectionFixed ? fixed.get(connection) : null,
                                    readConnectionFixed && source != null ? source.instanceId() : null, sampledAt));
                        }
                        var snapshot = sampled.get(connection);
                        if (snapshot != null) connections.add(snapshot);
                    }
                }
                var facts = readStatistics ? DeviceSessionStatistics.of(session, statistics, physical, fixed::get) : null;
                result.put(id, List.of(new DeviceSessionObservations.Session(session.getId(), server, session.isAlive(), facts, connections)));
            }
            return new DeviceSessionObservations(result, Set.of(server), Set.of());
        });
    }

    protected static DeviceSessionObservations mergeSessionObservationReads(DeviceSessionObservationBatchRequest request,
        Set<String> requested, List<SessionRead<DeviceSessionObservations>> reads) {
        Map<String, List<DeviceSessionObservations.Session>> sessions = new LinkedHashMap<>();
        request.deviceIds().forEach(id -> sessions.putIfAbsent(id, new ArrayList<>()));
        Set<String> failed = new HashSet<>();
        Set<String> incomplete = new HashSet<>();
        for (var read : reads) {
            var value = read.value();
            if (read.failed() || value == null || value.getRequestedServerIds().isEmpty() || !value.getFailedServerIds().isEmpty()) {
                failed.add(read.serverId());
                continue;
            }
            sessions.forEach((id, values) -> {
                if (value.isComplete(id)) values.addAll(value.getSessions().get(id));
                else incomplete.add(id);
            });
        }
        return new DeviceSessionObservations(sessions, requested, failed, incomplete);
    }

    /** Read only the requested local session; no registry scan or connection identity DTOs. */
    protected Mono<DeviceSessionStatistics> getLocalDeviceSessionStatistics(String deviceId) {
        return getLocalDeviceSessionObservations(new DeviceSessionObservationBatchRequest(List.of(deviceId), List.of("statistics"), false))
            .map(result -> result.statistics(deviceId));
    }

    /**
     * Wait for the terminal signal: an error after an item must not contribute data. Internal RPC
     * already selects the device/node. Existing RPC tracing/timeouts and cancellation are retained.
     */
    protected final <T> Mono<SessionRead<T>> readSessionNode(String serverId,
                                                           Supplier<? extends Publisher<T>> read) {
        return Flux.defer(() -> Flux.from(read.get()))
            .singleOrEmpty()
            .map(value -> new SessionRead<>(serverId, value, false))
            .defaultIfEmpty(new SessionRead<>(serverId, null, false))
            .onErrorResume(error -> {
                // Coverage exposes every failure. Keep per-read stacks at debug to avoid log amplification.
                log.debug("session snapshot read failed on server [{}]", serverId, error);
                return Mono.just(new SessionRead<>(serverId, null, true));
            });
    }

    /** Internal node outcome; create the public defensive-copy envelope only at the query boundary. */
    protected record SessionRead<T>(String serverId, T value, boolean failed) {
    }

    protected static DeviceSessionReadResult sessionResult(SessionRead<DeviceSessionInfo> read) {
        return new DeviceSessionReadResult(read.value() == null ? List.of() : List.of(read.value()),
            Set.of(read.serverId()), read.failed() ? Set.of(read.serverId()) : Set.of(), true);
    }

    protected static DeviceSessionStatistics statisticsResult(SessionRead<DeviceSessionStatistics> read) {
        // Statistics RPC always returns a value, including zero sessions; an empty publisher is unknown.
        return (read.value() == null ? new DeviceSessionStatistics() : read.value()).withCoverage(Set.of(read.serverId()),
            read.failed() || read.value() == null ? Set.of(read.serverId()) : Set.of(), true);
    }

    @Override
    public final Flux<DeviceSessionInfo> getSessionInfo(String serverId) {
        if (getCurrentServerId().equals(serverId)) {
            return getLocalSessionInfo();
        }
        return remoteSessions(serverId);
    }

    public final Flux<DeviceSessionInfo> getLocalSessionInfo() {
        return Flux
            .fromIterable(localSessions.values())
            .mapNotNull(ref -> ref.loaded)
            .map(session -> DeviceSessionInfo.of(getCurrentServerId(), session));
    }

    @Override
    public Mono<DeviceSession> compute(@Nonnull String deviceId,
                                       Mono<DeviceSession> creator,
                                       Function<DeviceSession, Mono<DeviceSession>> updater) {
        DeviceSessionRef ref = localSessions
            .compute(deviceId, (_id, old) -> {
                if (old == null) {
                    if (creator == null) {
                        return null;
                    }
                    //创建新会话
                    return newDeviceSessionRef(_id, this, creator);
                } else {
                    if (updater == null) {
                        return old;
                    }
                    //替换会话
                    old.update(s -> s.flatMap(updater));
                    return old;
                }
            });
        return ref == null ? Mono.empty() : ref.ref();
    }

    @Override
    public final Mono<DeviceSession> compute(@Nonnull String deviceId,
                                             @Nonnull Function<Mono<DeviceSession>, Mono<DeviceSession>> computer) {

        return localSessions
            .compute(deviceId,
                     (_id, old) -> {
                         if (old != null) {
                             old.update(computer);
                             return old;
                         } else {
                             return newDeviceSessionRef(_id, this, computer.apply(Mono.empty()));
                         }
                     })
            .ref();
    }

    protected Mono<DeviceSession> handleSessionCompute(DeviceSession old, DeviceSession newSession) {
        return Mono.just(newSession);
    }

    protected final Mono<Void> closeSessionSafe(DeviceSession session) {
        return closeSession0(session).onErrorResume(err -> {
            log.warn("close session [{}] error", session.getDeviceId(), err);
            return Mono.empty();
        });
    }

    private Mono<Void> closeSession0(DeviceSession session) {
        long now = System.currentTimeMillis();
        final ConditionalDeviceSession conditional;
        try {
            conditional = ConditionalDeviceSession.unwrap(session);
        } catch (Throwable error) {
            closeRejectedSession(session, error);
            CLOSE_WIP.decrementAndGet(this);
            return Mono.error(error);
        }
        try { session.close(); } catch (Throwable ignore) { }
        return Mono.defer(() -> session.getOperator() == null ? Mono.empty()
                : finishClose(session, now, 0, true, conditional))
            .doFinally(ignored -> CLOSE_WIP.decrementAndGet(this));
    }

    private static void closeRejectedSession(DeviceSession session, Throwable failure) {
        try {
            session.close();
        } catch (Throwable closeError) {
            reactor.core.Exceptions.throwIfFatal(closeError);
            if (closeError != failure) failure.addSuppressed(closeError);
        }
    }

    private Mono<Void> finishClose(DeviceSession session, long now, int attempt, boolean publishEvent,
                                   ConditionalDeviceSession conditional) {
        DeviceOperator device = session.getOperator();
        if (conditional != null) {
            return Mono.defer(() -> conditional.unpublishConnection(getCurrentServerId(), now))
                .defaultIfEmpty(false)
                .flatMap(removed -> publishEvent ? fireEvent(DeviceSessionEvent.of(now,
                    DeviceSessionEvent.Type.unregister, session, !removed)) : Mono.empty());
        }
        return device.getStateSnapshot()
            .defaultIfEmpty(new DeviceStateSnapshot(DeviceState.unknown, null, 0, 0))
            .flatMap(before -> initSessionConnection(session)
                .flatMap(alive -> alive ? Reactors.ALWAYS_TRUE : doInit(session.getDeviceId()))
                .flatMap(alive -> {
            if (alive)
                return publishEvent ? fireEvent(DeviceSessionEvent.of(now, DeviceSessionEvent.Type.unregister, session, true)) : Mono.empty();
            // 迟到的连接关闭不能覆盖注销留下的禁用事实。
            if (before.getState() == DeviceState.noActive)
                return publishEvent ? fireEvent(DeviceSessionEvent.of(now, DeviceSessionEvent.Type.unregister, session, false)) : Mono.empty();
            return device.compareAndSetState(before.getRevision(), DeviceState.offline, now)
                .map(ignored -> true)
                .onErrorResume(UnsupportedOperationException.class, ignored -> device.offline())
                .flatMap(accepted -> accepted ? (publishEvent ? fireEvent(DeviceSessionEvent.of(now,
                    DeviceSessionEvent.Type.unregister, session, false)) : Mono.<Void>empty()).thenReturn(true) : Mono.just(false))
                .switchIfEmpty(Mono.defer(() -> attempt == 0
                    ? finishClose(session, now, 1, publishEvent, conditional).thenReturn(false) : Mono.just(false)))
                .then();
        }));
    }

    protected long getCloseWip() { return CLOSE_WIP.get(this); }

    protected final Mono<Void> closeSession(DeviceSession session) {
        if (CLOSE_WIP.incrementAndGet(this) > sessionCloseConcurrency
            && closeSink.tryEmitNext(session).isSuccess()) return Mono.empty();
        return closeSession0(session);
    }

    protected final Mono<Long> removeLocalSession(String deviceId) {
        return Mono.deferContextual((ctx) -> {
            DeviceSessionRef inRef = ctx
                .<DeviceSessionRef>getOrEmpty(DeviceSessionRef.class)
                .orElse(null);
            DeviceSessionRef ref = localSessions.get(deviceId);
            if (ref != null) {
                //在compute时删除自己?
                if (inRef == ref) {
                    return Reactors.ALWAYS_ZERO_LONG;
                }
                return ref.close();
            }
            return Reactors.ALWAYS_ZERO_LONG;
        });
    }

    private Mono<Boolean> doRegister(DeviceSession session, DeviceSession old, ConditionalDeviceSession conditional) {
        if (session.getOperator() == null) return Reactors.ALWAYS_FALSE;
        return (old != null && old.isAlive() ? Reactors.ALWAYS_TRUE : remoteSessionIsAlive(session.getDeviceId()))
            .flatMap(alive -> publishConnection(session.getOperator(), session, alive ? -1 : session.connectTime(), null, conditional)
                .flatMap(accepted -> accepted ? Mono.just(alive) : Mono.empty()));
    }

    protected Mono<Void> fireEvent(DeviceSessionEvent event) {
        if (sessionEventHandlers.isEmpty()) {
            return Mono.empty();
        }
        return Flux
            .fromIterable(sessionEventHandlers)
            .flatMap(handler -> Mono
                .defer(() -> handler.apply(event))
                .onErrorResume(err -> {
                    log.error("fire session event error {}", event, err);
                    return Mono.empty();
                }))
            .then();
    }

    protected Mono<Boolean> doInit(String deviceId) {
        DeviceSessionRef ref = localSessions.get(deviceId);
        if (ref == null || ref.isDisposed()) return Reactors.ALWAYS_FALSE;
        DeviceSession session = ref.loaded;
        // 等待已有注册完成，失败候选不能留下“仍有连接”的假事实。
        Mono<DeviceSession> current = session == null ? ref.ref().onErrorResume(ignored -> Mono.empty()) : Mono.just(session);
        return current.flatMap(active -> active.isAliveAsync().flatMap(alive -> alive && active.getOperator() != null
            ? syncConnectionInfo(active.getOperator(), active) : Reactors.ALWAYS_FALSE)).defaultIfEmpty(false);
    }

    protected Mono<Long> removeFromCluster(String deviceId) {
        DeviceSessionRef ref = localSessions.remove(deviceId);
        if (ref == null) return Reactors.ALWAYS_ZERO_LONG;
        ref.dispose();
        DeviceSession session = ref.loaded;
        return session == null ? Reactors.ALWAYS_ZERO_LONG : closeSession(session).thenReturn(1L);
    }

    @Override
    public Disposable listenEvent(Function<DeviceSessionEvent, Mono<Void>> handler) {
        sessionEventHandlers.add(handler);
        return () -> sessionEventHandlers.remove(handler);
    }

    protected Mono<Void> checkSession() {
        return Flux
            .fromIterable(localSessions.values())
            .filter(ref -> ref.loaded != null)
            .flatMap(ref -> ref
                         .checkSessionAlive()
                         .onErrorResume(err -> {
                             log.warn("check session alive error", err);
                             return Mono.empty();
                         }),
                     sessionCheckConcurrency)
            .then();
    }


    protected DeviceSessionRef newDeviceSessionRef(String deviceId, AbstractDeviceSessionManager manager, Mono<DeviceSession> ref) {
        return new DeviceSessionRef(deviceId, manager, ref);
    }

    protected DeviceSessionRef newDeviceSessionRef(String deviceId, AbstractDeviceSessionManager manager, DeviceSession ref) {
        return new DeviceSessionRef(deviceId, manager, ref);
    }

    protected static class DeviceSessionRef implements Disposable {
        @SuppressWarnings("rawtypes")
        private final static AtomicReferenceFieldUpdater<DeviceSessionRef, Mono> LOADER
            = AtomicReferenceFieldUpdater.newUpdater(DeviceSessionRef.class, Mono.class, "loader");
        protected volatile Mono<DeviceSession> loader;

        @SuppressWarnings("rawtypes")
        private final static AtomicReferenceFieldUpdater<DeviceSessionRef, Sinks.One> AWAIT
            = AtomicReferenceFieldUpdater.newUpdater(DeviceSessionRef.class, Sinks.One.class, "await");
        private volatile Sinks.One<DeviceSession> await;

        private final AbstractDeviceSessionManager manager;
        public final String deviceId;

        private final static AtomicReferenceFieldUpdater<DeviceSessionRef, DeviceSession> LOADED
            = AtomicReferenceFieldUpdater.newUpdater(DeviceSessionRef.class, DeviceSession.class, "loaded");
        public volatile DeviceSession loaded;
        private volatile Set<String> children;

        private final Disposable.Swap disposable = Disposables.swap();

        public Set<String> children() {
            if (children != null) {
                return children;
            }
            synchronized (this) {
                if (children != null) {
                    return children;
                }
                return children = ConcurrentHashMap.newKeySet();
            }
        }

        public void removeChild(String id) {
            if (children != null) {
                children.remove(id);
            }
        }

        public DeviceSessionRef(String deviceId, AbstractDeviceSessionManager manager, Mono<DeviceSession> ref) {
            this.deviceId = deviceId;
            this.manager = manager;
            this.update(o -> ref);
        }

        public DeviceSessionRef(String deviceId, AbstractDeviceSessionManager manager, DeviceSession ref) {
            this.deviceId = deviceId;
            this.manager = manager;
            this.loaded = ref;
        }

        private void handleParentChanged(DeviceSession from, DeviceSession to) {
            DeviceSessionRef fromRef = manager.localSessions.get(from.getDeviceId());
            DeviceSessionRef toRef = manager.localSessions.get(to.getDeviceId());
            if (null != fromRef) {
                fromRef.removeChild(deviceId);
            }
            if (null != toRef) {
                toRef.children().add(deviceId);
            }
        }

        private Mono<DeviceSession> handleLoaded(DeviceSession session) {
            if (manager.isShutdown()) {
                session.close();
                return Mono.empty();
            }
            if (isDisposed()) {
                DeviceSessionRef ref = manager.localSessions.get(deviceId);
                if (ref != null && ref != this) {
                    if (ref.loaded != session) session.close();
                    return ref.ref();
                }
                if (session == loaded && session.isAlive())
                    return manager.compute(deviceId, Mono.just(session), Mono::just);
                session.close();
                return Mono.empty();
            }
            DeviceSession old = this.loaded;
            final ConditionalDeviceSession conditional;
            try {
                conditional = ConditionalDeviceSession.unwrap(session);
            } catch (Throwable error) {
                if (session != old) closeRejectedSession(session, error);
                return Mono.error(error);
            }
            // 条件会话即使端点/类型未变化，也必须核验本次发布代际；isChanged 不能绕过准入。
            Mono<Boolean> registration = old != null && !old.isChanged(session)
                && conditional == null
                ? Reactors.ALWAYS_TRUE : manager.doRegister(session, old, conditional);
            return registration.doOnError(error -> { if (session != old) closeRejectedSession(session, error); })
                .flatMap(clusterExists -> Mono.defer(() -> {
                    if (isDisposed() || manager.localSessions.get(deviceId) != this)
                        return Mono.error(() -> new java.util.ConcurrentModificationException("session ref changed before initialization"));
                    return manager.handleSessionCompute(old, session);
                })
                    .switchIfEmpty(Mono.error(() -> new IllegalStateException("session registration hook declined")))
                    .flatMap(next -> {
                        if (isDisposed() || manager.localSessions.get(deviceId) != this)
                            return Mono.error(() -> new java.util.ConcurrentModificationException("session ref changed before publication"));
                        LOADED.set(this, next);
                        handleParent(next, (s, parent) -> parent.children().add(s.getDeviceId()));
                        if (next.isWrapFrom(ChildrenDeviceSession.class))
                            next.unwrap(ChildrenDeviceSession.class).doOnParentChanged(this::handleParentChanged);
                        Mono<Void> registered = old == null && next.getOperator() != null
                            ? manager.fireEvent(DeviceSessionEvent.of(next.connectTime(), DeviceSessionEvent.Type.register,
                                next, clusterExists)) : Mono.empty();
                        return registered.thenReturn(next).doOnNext(accepted -> {
                            if (old != null && old != accepted) {
                                try { old.close(); } catch (Throwable error) { log.warn("close replaced session [{}] error", deviceId, error); }
                            }
                        });
                    }).onErrorResume(error -> Mono.defer(() -> cleanupRejected(old, session, conditional))
                        .onErrorResume(cleanupError -> {
                            if (cleanupError != error) error.addSuppressed(cleanupError);
                            return Mono.empty();
                        })
                        .then(Mono.error(error))))
                .switchIfEmpty(Mono.defer(() -> {
                    if (session != old) session.close();
                    return Mono.justOrEmpty(old);
                }));
        }

        private Mono<Void> cleanupRejected(DeviceSession old, DeviceSession candidate, ConditionalDeviceSession conditional) {
            if (candidate != old) candidate.close();
            boolean retained = !isDisposed() && manager.localSessions.get(deviceId) == this;
            if (retained && old != null && old.isAlive()) {
                LOADED.set(this, old);
                return old.getOperator() == null ? Mono.empty()
                    : manager.syncConnectionInfo(old.getOperator(), old).then();
            }
            if (retained) {
                LOADED.set(this, null);
                manager.localSessions.remove(deviceId, this);
            }
            return candidate.getOperator() == null ? Mono.empty()
                : manager.finishClose(candidate, System.currentTimeMillis(), 0, false, conditional);
        }

        protected Mono<Long> close(Predicate<DeviceSession> test) {
            synchronized (this) {
                DeviceSession loaded = this.loaded;
                if (loaded != null && test.test(loaded)) {
                    return close();
                }
                return Reactors.ALWAYS_ZERO_LONG;
            }
        }

        private void afterLoaded(DeviceSession session) {
            DeviceSession loaded = this.loaded;
            if (loaded != null && !session.equals(loaded)) {
                loaded.close();
            }
            @SuppressWarnings("all")
            Sinks.One<DeviceSession> await = AWAIT.getAndSet(this, null);
            if (await != null) {
                await.emitValue(session, Reactors.emitFailureHandler());
            }
        }

        protected void handleParent(DeviceSession session,
                                    BiConsumer<DeviceSession, DeviceSessionRef> parent) {
            if (session != null && session.isWrapFrom(ChildrenDeviceSession.class)) {
                DeviceSessionRef ref =
                    manager.localSessions
                        .get(session.unwrap(ChildrenDeviceSession.class).getParent().getDeviceId());

                if (null != ref) {
                    parent.accept(session, ref);
                }
            }
        }

        protected Mono<Void> checkChildren() {
            if (children != null) {
                return Flux
                    .fromIterable(children)
                    .flatMap(manager::checkSessionAlive)
                    .then();
            }
            return Mono.empty();
        }

        private Mono<Long> close() {
            try {
                if (isDisposed()) {
                    return Reactors.ALWAYS_ZERO_LONG;
                }
                boolean removed = manager.localSessions.remove(deviceId, this);
                if (removed) {
                    DeviceSession loaded = this.loaded;
                    if (loaded != null) {
                        return doClose(loaded);
                    }
                }
                return Reactors.ALWAYS_ZERO_LONG;
            } finally {
                dispose();
            }
        }

        private Mono<Long> doClose(DeviceSession session) {
            //移除上级设备的子设备信息
            handleParent(session, (s, ref) -> ref.removeChild(s.getDeviceId()));
            return manager
                .closeSession(session)
                .then(checkChildren())
                .then(Reactors.ALWAYS_ONE_LONG);
        }

        private void loadError(Throwable err) {
            if (this.loaded == null) manager.localSessions.remove(deviceId, this);
            @SuppressWarnings("all")
            Sinks.One<DeviceSession> await = AWAIT.getAndSet(this, null);
            if (await != null) {
                await.emitError(err, Reactors.emitFailureHandler());
            } else {
                log.error("load device [{}] session error", deviceId, err);
            }
        }

        private void loadEmpty() {
            if (this.loaded != null) {
                this.loaded.close();
            }
            manager.localSessions.remove(deviceId, this);
            @SuppressWarnings("all")
            Sinks.One<DeviceSession> await = AWAIT.getAndSet(this, null);
            if (await != null) {
                await.emitEmpty(Reactors.emitFailureHandler());
            }
            dispose();
        }

        public void update(Function<Mono<DeviceSession>, Mono<DeviceSession>> updater) {
            synchronized (this) {
                @SuppressWarnings("all")
                Mono<DeviceSession> loader = LOADER.getAndSet(this, null);
                if (loader != null) {
                    loader = updater.apply(loader);
                } else {
                    @SuppressWarnings("all")
                    Sinks.One<DeviceSession> await = AWAIT.get(this);
                    if (await != null) {
                        loader = updater.apply(await.asMono());
                    } else {
                        loader = updater.apply(Mono.fromSupplier(() -> this.loaded));
                    }
                }
                AWAIT.compareAndSet(this, null, Sinks.one());
                LOADER.set(this, loader);
            }

        }

        @SuppressWarnings("all")
        private Mono<DeviceSession> tryLoad(ContextView ctx) {
            Mono<DeviceSession> loader = LOADER.getAndSet(this, null);
            //直接load
            if (loader != null) {
                Sinks.One<DeviceSession> async = Sinks.one();
                loader
                    .flatMap(this::handleLoaded)
                    .switchIfEmpty(Mono.fromRunnable(this::loadEmpty))
                    .timeout(manager.sessionLoadTimeout,
                             Mono.error(() -> new TimeoutException("device [" + deviceId + "] session load timeout")))
                    // 创建会话
                    .as(MonoTracer.create(
                        DeviceTracer.SpanName.sessionCreated(deviceId),
                        (span,s) -> span.setAttributeLazy(
                            DeviceTracer.SpanKey.session,
                            () -> ObjectMappers.toJsonString(DeviceSessionInfo.of(manager.getCurrentServerId(),s)))))
                    .subscribe(
                        loaded -> {
                            afterLoaded(loaded);
                            async.emitValue(loaded, Reactors.emitFailureHandler());
                        },
                        err -> {
                            loadError(err);
                            async.emitError(err, Reactors.emitFailureHandler());
                        },
                        () -> {
                            async.emitEmpty(Reactors.emitFailureHandler());
                        },
                        Context.of(ctx).put(DeviceSessionRef.class, this)
                    );
                return async.asMono();
            }
            Sinks.One<DeviceSession> sink = AWAIT.get(this);
            if (sink == null) {
                return Mono.fromSupplier(() -> loaded);
            }
            //等待其他地方load
            return sink.asMono();
        }

        public Mono<DeviceSession> checkSessionAlive() {
            if (isDisposed()) {
                return Mono.empty();
            }
            DeviceSession session = this.loaded;
            if (session != null) {
                return session
                    .isAliveAsync()
                    .flatMap(alive -> {
                        if (!alive) {
                            return close().then(Mono.empty());
                        }
                        return Mono.just(session);
                    });
            }
            return ref().flatMap(ignore -> checkSessionAlive());
        }

        public Mono<DeviceSession> ref() {
            return Mono.deferContextual(ctx -> {
                //避免递归调用
                if (ctx.getOrEmpty(DeviceSessionRef.class).orElse(null) == this) {
                    return Mono.fromSupplier(() -> {
                        DeviceSession loaded = this.loaded;
                        if (loaded == null) {
                            log.warn("recursive call get device session [{}]", deviceId);
                        }
                        return loaded;
                    });
                }
                return tryLoad(ctx);
            });
        }

        @Override
        public void dispose() {
            @SuppressWarnings("all")
            Sinks.One<DeviceSession> await = AWAIT.getAndSet(this, null);
            if (await != null) {
                await.emitEmpty(Reactors.emitFailureHandler());
            }
            disposable.dispose();
        }

        @Override
        public boolean isDisposed() {
            return disposable.isDisposed();
        }
    }
}
