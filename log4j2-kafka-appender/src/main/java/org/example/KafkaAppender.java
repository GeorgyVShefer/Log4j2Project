package org.example;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.Filter;
import org.apache.logging.log4j.core.Layout;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.plugins.Plugin;
import org.apache.logging.log4j.core.config.plugins.PluginAttribute;
import org.apache.logging.log4j.core.config.plugins.PluginElement;
import org.apache.logging.log4j.core.config.plugins.PluginFactory;
import org.apache.logging.log4j.core.config.plugins.validation.constraints.Required;
import org.apache.logging.log4j.core.layout.PatternLayout;

import java.io.Serializable;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;


@Plugin(name = "KafkaAppender", category = "Core", elementType = Appender.ELEMENT_TYPE, printObject = true)
public class KafkaAppender extends AbstractAppender {


    private final KafkaProducer<byte[], byte[]> producer;
    private final String topic;
    private final boolean syncSend;


    protected KafkaAppender(String name, Filter filter, Layout<? extends Serializable> layout,
                            boolean ignoreExceptions, KafkaProducer<byte[], byte[]> producer,
                            String topic, boolean syncSend) {
        super(name, filter, layout, ignoreExceptions);
        this.producer = producer;
        this.topic = topic;
        this.syncSend = syncSend;
    }


    @Override
    public void append(LogEvent event) {
        try {
            byte[] payload = getLayout().toByteArray(event);
            ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(topic, payload);


            if (syncSend) {

                Future<RecordMetadata> f = producer.send(record);
                try {
                    f.get(5, TimeUnit.SECONDS);
                } catch (Exception e) {
                    if (!ignoreExceptions()) {
                        throw new RuntimeException("Failed to send log to Kafka", e);
                    }
                }
            } else {
                producer.send(record, new Callback() {
                    @Override
                    public void onCompletion(RecordMetadata metadata, Exception exception) {
                        if (exception != null && !ignoreExceptions()) {
                            throw new RuntimeException("Failed to send log to Kafka", exception);
                        }
                    }
                });
            }
        } catch (Exception ex) {
            if (!ignoreExceptions()) {
                throw new RuntimeException("KafkaAppender error", ex);
            }
        }
    }


    @Override
    public void start() {
        super.start();
    }

    @Override
    public void stop() {

        if (!isStarted()) {
            return;
        }

        LOGGER.debug("Stopping KafkaAppender: {}", getName());

        try {
            if (producer != null) {
                producer.flush();
                producer.close(Duration.ofSeconds(5));
                LOGGER.info("KafkaAppender [{}] successfully closed KafkaProducer", getName());
            }
        } catch (Exception e) {
            LOGGER.warn("Error while closing KafkaProducer in KafkaAppender [{}]: {}", getName(), e.getMessage(), e);
        } finally {

            super.stop();
        }
    }


    @PluginFactory
    public static KafkaAppender createAppender(
            @PluginAttribute("name") @Required(message = "No name provided") String name,
            @PluginAttribute("bootstrapServers") @Required(message = "No bootstrapServers provided") String bootstrapServers,
            @PluginAttribute("topic") @Required(message = "No topic provided") String topic,
            @PluginAttribute(value = "syncSend", defaultBoolean = false) boolean syncSend,
            @PluginAttribute(value = "acks", defaultString = "1") String acks,
            @PluginAttribute(value = "retries", defaultString = "1") String retries,
            @PluginAttribute(value = "keySerializer", defaultString = "org.apache.kafka.common.serialization.ByteArraySerializer") String keySerializer,
            @PluginAttribute(value = "valueSerializer", defaultString = "org.apache.kafka.common.serialization.ByteArraySerializer") String valueSerializer,
            @PluginElement("Layout") Layout<? extends Serializable> layout,
            @PluginElement("Filter") final Filter filter) {


        if (layout == null) {
            layout = PatternLayout.newBuilder().withPattern("%d{ISO8601} %-5p [%t] %c - %m%n").build();
        }


        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("acks", acks);
        props.put("retries", retries);
        props.put("key.serializer", keySerializer);
        props.put("value.serializer", valueSerializer);


        KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props);


        return new KafkaAppender(name, filter, layout, true, producer, topic, syncSend);
    }
}
