package pl.mguzewski.demo.simplekafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;

import java.nio.charset.StandardCharsets;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public void send(final String topic, final String key, final String value, final Map<String, String> headers) {
        final ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        if (!CollectionUtils.isEmpty(headers)) {
            headers.forEach((headerKey, headerValue) -> record.headers().add(new RecordHeader(headerKey, headerValue.getBytes(StandardCharsets.UTF_8))));
        }
        log.info("Kafka producer sending message: {}", record);
        kafkaTemplate.send(record);
    }
}
