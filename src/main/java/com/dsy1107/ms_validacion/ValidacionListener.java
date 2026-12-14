package com.dsy1107.ms_validacion;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import tools.jackson.databind.json.JsonMapper;

@Component
public class ValidacionListener {

    private static final Logger log = LoggerFactory.getLogger(ValidacionListener.class);

    private final VentaValidator validator;
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final MeterRegistry metricas;
    private final String topicValidadas;
    private final String topicDlq;
    private final String topicRechazadas;

    public ValidacionListener(VentaValidator validator,
                              KafkaTemplate<String, String> kafka,
                              JsonMapper json,
                              MeterRegistry metricas,
                              @Value("${app.topics.validadas}") String topicValidadas,
                              @Value("${app.topics.dlq}") String topicDlq,
                              @Value("${app.topics.rechazadas}") String topicRechazadas) {
        this.validator = validator;
        this.kafka = kafka;
        this.json = json;
        this.metricas = metricas;
        this.topicValidadas = topicValidadas;
        this.topicDlq = topicDlq;
        this.topicRechazadas = topicRechazadas;
    }

    @KafkaListener(topics = "${app.topics.raw}")
    public void procesar(ConsumerRecord<String, String> record) throws Exception {
        Timer.Sample muestra = Timer.start(metricas);
        try {
            String payload = record.value();
            VentaValidator.Resultado r = (payload == null)
                    ? VentaValidator.Resultado.rechazo(null, null, "PAYLOAD_VACIO")
                    : validator.validar(payload);

            if (r.valido()) {
                kafka.send(topicValidadas, r.storeId(), r.payloadNormalizado()).get(10, TimeUnit.SECONDS);
                metricas.counter("ventas.validadas").increment();
                log.info("VALIDA eventId={} correlationId={}", r.eventId(), r.correlationId());
                return;
            }
            rechazar(record, r);
            metricas.counter("ventas.rechazadas", "motivo", r.motivo()).increment();
        } finally {
            muestra.stop(metricas.timer("ventas.validacion.duracion"));
        }
    }

    private void rechazar(ConsumerRecord<String, String> record, VentaValidator.Resultado r) throws Exception {
        List<Header> headers = List.of(
                new RecordHeader("error.reason", bytes(r.motivo())),
                new RecordHeader("failed.by", bytes("ms-validacion")),
                new RecordHeader("source.topic", bytes(record.topic())),
                new RecordHeader("source.partition", bytes(String.valueOf(record.partition()))),
                new RecordHeader("source.offset", bytes(String.valueOf(record.offset()))));

        // 1) Evidencia: mensaje original intacto + motivo en cabeceras
        CompletableFuture<?> dlq = kafka.send(
                new ProducerRecord<String, String>(topicDlq, null, record.key(), record.value(), headers));

        // 2) Estado de rechazo correlacionable (solo si hay correlationId válido)
        CompletableFuture<?> rechazo = null;
        if (r.correlationId() != null) {
            Map<String, Object> ev = new LinkedHashMap<>();
            ev.put("schemaVersion", 1);
            ev.put("eventId", r.eventId());
            ev.put("correlationId", r.correlationId());
            ev.put("status", "REJECTED");
            ev.put("reason", r.motivo());
            ev.put("rejectedBy", "ms-validacion");
            ev.put("rejectedAt", Instant.now().toString());
            rechazo = kafka.send(topicRechazadas, r.correlationId(), json.writeValueAsString(ev));
        } else {
            log.warn("RECHAZO sin correlationId; solo queda en DLQ. motivo={}", r.motivo());
        }

        dlq.get(10, TimeUnit.SECONDS);
        if (rechazo != null) {
            rechazo.get(10, TimeUnit.SECONDS);
        }
        log.info("RECHAZADA motivo={} eventId={} correlationId={}", r.motivo(), r.eventId(), r.correlationId());
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
