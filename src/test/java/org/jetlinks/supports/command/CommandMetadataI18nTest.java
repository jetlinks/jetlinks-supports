package org.jetlinks.supports.command;

import org.jetlinks.core.annotation.command.CommandHandler;
import org.jetlinks.core.utils.MetadataUtils;
import org.junit.Test;
import org.springframework.context.support.StaticMessageSource;
import reactor.core.publisher.Mono;

import java.util.Locale;
import java.util.Map;

import static org.junit.Assert.assertEquals;

public class CommandMetadataI18nTest {
    @Test
    public void annotationMessagesStayNeutralAndResolveForEveryRequest() {
        var support = new JavaBeanCommandSupport(new Commands());
        var metadata = support.getCommandMetadata("current").block();
        var source = new StaticMessageSource();
        source.addMessage("message.test.current", Locale.CHINESE, "当前样本");
        source.addMessage("message.test.current", Locale.ENGLISH, "Current sample");
        source.addMessage("message.test.description", Locale.CHINESE, "读取当前样本");
        source.addMessage("message.test.description", Locale.ENGLISH, "Read the current sample");
        assertEquals("message.test.current", metadata.getName());
        assertEquals("message.test.description", metadata.getDescription());
        assertEquals("Current sample", MetadataUtils.resolveI18nMessage(Locale.ENGLISH, metadata, "name", metadata.getName(), source));
        assertEquals("读取当前样本", MetadataUtils.resolveI18nMessage(Locale.CHINESE, metadata, "description", metadata.getDescription(), source));
        var overridden = org.jetlinks.core.metadata.SimpleFunctionMetadata.of(metadata).copy();
        overridden.expand("i18nMessages", Map.of("name", Map.of("en", "User supplied name")));
        assertEquals("User supplied name", MetadataUtils.resolveI18nMessage(Locale.ENGLISH, overridden, "name", metadata.getName(), source));
        assertEquals("message.test.current", metadata.getName());
    }

    public static class Commands {
        @CommandHandler(id = "current", name = "message.test.current", description = "message.test.description")
        public Mono<Long> current() { return Mono.just(0L); }
    }
}
