package pl.mguzewski.demo.simplekafka;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/kafka")
@RequiredArgsConstructor
public class KafkaProducerController {

    private final KafkaProducerService kafkaProducerService;

    @PostMapping
    public ResponseEntity<Void> send(
            @RequestParam(defaultValue = "demo-topic") final String topic,
            @RequestParam(required = false) final String key,
            @RequestParam final String message,
            @RequestBody(required = false) final Map<String, String> header) {
        kafkaProducerService.send(topic, key, message, header);
        return ResponseEntity.ok(null);
    }
}
