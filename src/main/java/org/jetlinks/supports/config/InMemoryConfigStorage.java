package org.jetlinks.supports.config;

import org.jetlinks.core.Value;
import org.jetlinks.core.Values;
import org.jetlinks.core.config.ConfigStorage;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.function.Tuple2;
import reactor.util.function.Tuples;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

public class InMemoryConfigStorage implements ConfigStorage {

    private final ConcurrentMap<String, Object> storage = new ConcurrentHashMap<>();

    @Override
    public boolean supportsAtomicStateLifecycle() {
        return true;
    }

    @Override
    public Mono<Boolean> clearExcept(Collection<String> retainedKeys) {
        return Mono.fromSupplier(() -> {
            synchronized (storage) {
                storage.keySet().removeIf(key -> !retainedKeys.contains(key));
                return true;
            }
        });
    }

    @Override
    public Mono<Boolean> clearExcept(String key, Object expected, Collection<String> retainedKeys) {
        return Mono.fromSupplier(() -> {
            synchronized (storage) {
                if (!java.util.Objects.equals(storage.get(key), expected)) return false;
                storage.keySet().removeIf(name -> !retainedKeys.contains(name));
                return true;
            }
        });
    }

    @Override
    public Mono<Boolean> compareAndSet(String key, Object expected, Map<String, Object> updates) {
        return Mono.fromSupplier(() -> {
            if (!updates.containsKey(key)) throw new IllegalArgumentException("comparison key missing from update");
            updates.forEach((name, value) -> {
                java.util.Objects.requireNonNull(name, "atomic update key");
                java.util.Objects.requireNonNull(value, "atomic update value");
            });
            synchronized (storage) {
                if (!java.util.Objects.equals(storage.get(key), expected)) return false;
                storage.putAll(updates);
                return true;
            }
        });
    }

    @Override
    public Mono<Value> getConfig(String key) {
        return Mono.fromSupplier(()->storage.get(key))
                .map(Value::simple);
    }


    @Override
    public Mono<Values> getConfigs(Collection<String> key) {
        return Flux.fromIterable(key)
                .filter(storage::containsKey)
                .map((k) -> Tuples.of(k, storage.get(k)))
                .collect(Collectors.toMap(Tuple2::getT1, Tuple2::getT2))
                .map(Values::of)
                ;
    }
    @Override
    public Mono<Boolean> setConfigs(Map<String, Object> values) {
        values.forEach(this::doSetConfig);
        return Mono.just(true);
    }


    public void doSetConfig(String key, Object value) {
        if (key == null || value == null) {
            return;
        }
        storage.put(key, value);
    }

    @Override
    public Mono<Boolean> setConfig(String key, Object value) {
        this.doSetConfig(key, value);
        return Mono.just(true);
    }


    @Override
    public Mono<Boolean> remove(String key) {
        return Mono.justOrEmpty(key)
                   .doOnNext(storage::remove)
                   .thenReturn(true);
    }

    @Override
    public Mono<Value> getAndRemove(String key) {
        return getConfig(key)
                .flatMap(v -> remove(key).thenReturn(v));
    }

    @Override
    public Mono<Boolean> remove(Collection<String> key) {
        return Flux.fromIterable(key)
                   .doOnNext(storage::remove)
                   .then()
                   .thenReturn(true);
    }

    @Override
    public Mono<Boolean> clear() {
        return Mono.fromRunnable(storage::clear);
    }
}
