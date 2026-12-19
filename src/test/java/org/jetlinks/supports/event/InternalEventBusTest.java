package org.jetlinks.supports.event;

import org.jetlinks.core.event.Subscription;
import org.junit.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

public class InternalEventBusTest {

    @Test
    public void localPublishFiltersBrokerOnlySubscriptionsBeforeSharedSelection() {
        var bus = new InternalEventBus();
        var local = new AtomicInteger();
        var both = new AtomicInteger();
        var shared = new AtomicInteger();
        var remote = new AtomicInteger();
        String topic = "/origin";
        CharSequence path = topic;
        try {
            bus.subscribe(Subscription.builder().subscriberId("default").topics(topic).build(),
                          payload -> Mono.fromRunnable(local::incrementAndGet));
            bus.subscribe(Subscription.of("both", topic, Subscription.Feature.local, Subscription.Feature.broker),
                          payload -> Mono.fromRunnable(both::incrementAndGet));
            bus.subscribe(Subscription.of("group", topic, Subscription.Feature.shared),
                          payload -> Mono.fromRunnable(shared::incrementAndGet));
            bus.subscribe(Subscription.of("group", topic, Subscription.Feature.shared, Subscription.Feature.broker),
                          payload -> Mono.fromRunnable(remote::incrementAndGet));
            bus.subscribe(Subscription.builder().subscriberId("remote").topics(topic, "/remote").justBroker().build(),
                          payload -> Mono.fromRunnable(remote::incrementAndGet));

            Flux.concat(bus.publish(topic, 1), bus.publish(path, 2),
                        bus.publish(topic, Flux.just(3, 4)), bus.publish(path, Mono.just(5)),
                        bus.publish(path, () -> 6), bus.publish(topic, 7, Schedulers.immediate()))
                .as(StepVerifier::create)
                .expectNext(3L, 3L, 3L, 3L, 3L, 3L)
                .verifyComplete();
            assertEquals(7, local.get());
            assertEquals(7, both.get());
            assertEquals(7, shared.get());
            assertEquals(0, remote.get());

            assertEquals(Long.valueOf(0), bus.publish((CharSequence) "/remote", remote::incrementAndGet).block());
            assertEquals(Long.valueOf(0), bus.publish("/remote", Mono.fromSupplier(remote::incrementAndGet)).block());
            assertEquals(0, remote.get());
        } finally {
            bus.shutdown();
        }
    }

    @Test
    public void test() {
        InternalEventBus eventBus = new InternalEventBus();

        AtomicInteger count = new AtomicInteger();

        eventBus
            .subscribe(Subscription.of("test", "/test", Subscription.Feature.local))
            .doOnNext(v -> count.getAndIncrement())
            .subscribe();

        eventBus.publish("/test", 1)
                .as(StepVerifier::create)
                .expectNext(1L)
                .verifyComplete();

        assertEquals(1, count.get());

    }

    @Test
    public void testPa() {
        InternalEventBus eventBus = new InternalEventBus();

        AtomicInteger count = new AtomicInteger();

        eventBus
            .subscribe(Subscription.of("test", "/test", Subscription.Feature.local))
            .handle((v, s) -> {
                count.incrementAndGet();
                s.next(v);
            })
            .subscribe();

        Flux.range(0, 1000)
            .flatMap(i -> eventBus
                .publish("/test", 123)
                .subscribeOn(Schedulers.boundedElastic()))
            .then()
            .as(StepVerifier::create)
            .expectComplete()
            .verify();

        assertEquals(1000,count.get());

    }
}
