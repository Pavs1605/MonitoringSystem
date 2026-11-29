package com.monitoring.central.service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import com.monitoring.central.config.CentralProperties;
import com.monitoring.central.config.CentralProperties.Threshold;
import com.monitoring.central.dto.FeedMessage;
import com.monitoring.central.dto.ReadingMessage;
import com.monitoring.central.websocket.LiveFeed;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * D2: the threshold check, run by the Kafka listener for every record.
 *
 * <ol>
 *   <li>D19: a reading with a missing/empty field is logged and skipped.</li>
 *   <li>D27: a reading with an unknown unit, or a non-numeric value, is logged and skipped.</li>
 *   <li>D38: no threshold for this warehouse + sensor: WARN, no check, still logged and pushed as READING.</li>
 *   <li>D30: a reading older than max-age is logged and pushed as READING, never as ALARM.</li>
 *   <li>D26/D27: value converted to the threshold's unit; ALARM when value > threshold.</li>
 *   <li>D3/D29: every READING is logged at INFO, every ALARM at WARN, and both are pushed to the feed.</li>
 * </ol>
 */
@Slf4j
@Service
public class ReadingProcessor {

    private final ThresholdRegistry thresholds;
    private final LiveFeed feed;
    private final Duration maxAge;
    private final Clock clock;

    public ReadingProcessor(ThresholdRegistry thresholds, LiveFeed feed, CentralProperties properties, Clock clock) {
        this.thresholds = thresholds;
        this.feed = feed;
        this.maxAge = properties.alarm().maxAge();
        this.clock = clock;
    }

    public void process(ReadingMessage reading) {
        if (!isComplete(reading)) {
            log.warn("Skipping reading with missing fields: {}", reading);
            return;
        }
        Optional<Unit> unit = Unit.parse(reading.unit());
        if (unit.isEmpty()) {
            log.warn("Skipping reading {} with unknown unit '{}'", reading.readingId(), reading.unit());
            return;
        }
        BigDecimal value;
        try {
            value = new BigDecimal(reading.value().trim());
        } catch (NumberFormatException e) {
            log.warn("Skipping reading {} with non-numeric value '{}'", reading.readingId(), reading.value());
            return;
        }

        logReading(reading);

        Optional<Threshold> threshold = thresholds.find(reading.warehouseId(), reading.sensorId());
        if (threshold.isEmpty()) {
            log.warn("No threshold configured for {}:{}; reading {} is not checked",
                    reading.warehouseId(), reading.sensorId(), reading.readingId());
            feed.publish(FeedMessage.reading(reading));
            return;
        }
        Optional<BigDecimal> comparable = unit.get().convert(value, threshold.get().unit());
        if (comparable.isEmpty()) {
            log.warn("Skipping reading {}: unit {} cannot be compared with threshold unit {}",
                    reading.readingId(), unit.get(), threshold.get().unit());
            return;
        }
        if (isTooOld(reading.receivedAt())) {
            log.info("Reading {} is older than {}; no alarm check", reading.readingId(), maxAge);
            feed.publish(FeedMessage.reading(reading));
            return;
        }
        if (comparable.get().compareTo(threshold.get().value()) > 0) {
            raiseAlarm(reading, unit.get(), comparable.get(), threshold.get());
        } else {
            feed.publish(FeedMessage.reading(reading));
        }
    }

    /**
     * D29: when the reading's unit differs from the threshold's, the line also shows the converted value
     * (rounded to one decimal), e.g. {@code value 100 FAHRENHEIT (37.8 CELSIUS)}.
     */
    private void raiseAlarm(ReadingMessage reading, Unit unit, BigDecimal converted, Threshold threshold) {
        String conversion = unit == threshold.unit() ? ""
                : " (" + converted.setScale(1, RoundingMode.HALF_UP).toPlainString() + " " + threshold.unit() + ")";
        log.warn("******* {} {} sensor value {} {}{} has crossed threshold {} {} on {} *******",
                reading.warehouseId(), reading.sensorId(), reading.value(), reading.unit(), conversion,
                threshold.value().toPlainString(), threshold.unit(), reading.receivedAt());
        feed.publish(FeedMessage.alarm(reading, threshold.value(), threshold.unit().name()));
    }

    private void logReading(ReadingMessage reading) {
        log.info("Reading {} {} {} = {} {} at {}", reading.warehouseId(), reading.sensorId(), reading.sensorType(),
                reading.value(), reading.unit(), reading.receivedAt());
    }

    /** D30: a receivedAt in the future (clock skew) counts as fresh. */
    private boolean isTooOld(Instant receivedAt) {
        return receivedAt.isBefore(clock.instant().minus(maxAge));
    }

    private static boolean isComplete(ReadingMessage r) {
        return r != null && r.readingId() != null && notBlank(r.warehouseId()) && notBlank(r.sensorId())
                && notBlank(r.sensorType()) && notBlank(r.value()) && notBlank(r.unit()) && r.receivedAt() != null;
    }

    private static boolean notBlank(String s) {
        return s != null && !s.isBlank();
    }
}
