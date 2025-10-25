package pl.mguzewski.demo.simplekafka;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class KafkaConsumer {

    @KafkaListener(topics = "demo-topic", groupId = "kafka-demo")
    public void listen(final ConsumerRecord<String, String> record) {
        log.info("Receive message with topic: {}, partition: {}, offset: {}, key: {}, value: {}",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value());
    }
}
