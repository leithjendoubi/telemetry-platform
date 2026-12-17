package com.telemetry.alerting.adapters.in.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.telemetry.alerting.Contracts;
import com.telemetry.alerting.adapters.in.kafka.EpisodeParser.PoisonRecordException;
import com.telemetry.alerting.domain.EpisodeRecord;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class EpisodeParserTest {

    static final EpisodeParser PARSER = new EpisodeParser(Contracts.MAPPER);

    static ObjectNode example() {
        return (ObjectNode) Contracts.example("anomaly-episode.json");
    }

    static byte[] bytes(Object json) {
        return json.toString().getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void theContractExampleIsParsed() {
        ObjectNode e = example();
        EpisodeRecord r = PARSER.parse(bytes(e));
        assertThat(r.episodeId().toString()).isEqualTo(e.get("episodeId").asText());
        assertThat(r.type().name()).isEqualTo(e.get("type").asText());
        assertThat(r.subject().instanceId())
                .isEqualTo(e.at("/subject/instanceId").asText());
        assertThat(r.explanation()).hasSize(3);
        assertThat(r.modelVersion()).isEqualTo(e.at("/model/modelVersion").asText());
        assertThat(r.peakProbability()).isEqualTo(e.get("peakProbability").asDouble());
    }

    @Test
    void contractViolationsArePoison() {
        assertThatThrownBy(() -> PARSER.parse(new byte[0])).isInstanceOf(PoisonRecordException.class);
        assertThatThrownBy(() -> PARSER.parse(bytes("{not json"))).isInstanceOf(PoisonRecordException.class);
        ObjectNode e = example();
        e.put("type", "REOPENED");
        assertThatThrownBy(() -> PARSER.parse(bytes(e))).isInstanceOf(PoisonRecordException.class);
        ObjectNode f = example();
        f.remove("episodeId");
        assertThatThrownBy(() -> PARSER.parse(bytes(f))).isInstanceOf(PoisonRecordException.class);
        ObjectNode g = example();
        g.put("peakProbability", 1.5);
        assertThatThrownBy(() -> PARSER.parse(bytes(g))).isInstanceOf(PoisonRecordException.class);
    }

    @Test
    void timesOutOfOrderArePoison() {
        ObjectNode e = example();
        e.put("eventTime", "2000-01-01T00:00:00.000Z");
        assertThatThrownBy(() -> PARSER.parse(bytes(e)))
                .isInstanceOf(PoisonRecordException.class)
                .hasMessageContaining("order");
    }
}
