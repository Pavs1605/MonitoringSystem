package com.monitoring.central.service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Optional;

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
 *   <li>D25/D38: threshold = override for this warehouse + sensor, else the default for its sensor type. A sensor
 *       type with no default (e.g. a new type): WARN, no check, still logged and pushed as READING.</li>
 *   <li>D30: every over-threshold reading raises an ALARM, however old it is; the client judges age by receivedAt.</li>
 *   <li>D26/D27: value converted to the threshold's unit; ALARM when value > threshold.</li>
 *   <li>D3/D7/D29: every valid reading is logged at INFO and pushed to the feed as a READING; a reading above its
 *       threshold is also logged at WARN and pushed as an ALARM right after its READING.</li>
 * </ol>
 */
@Slf4j
@Service
public class ReadingProcessor {

    private final ThresholdRegistry thresholds;
    private final LiveFeed feed;

    public ReadingProcessor(ThresholdRegistry thresholds, LiveFeed feed) {
        this.thresholds = thresholds;
        this.feed = feed;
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

        Optional<Threshold> threshold = thresholds.find(reading.warehouseId(), reading.sensorId(), reading.sensorType());
        if (threshold.isEmpty()) {
            log.warn("No threshold configured for {}:{} (sensor type {} has no default); reading {} is not checked",
                    reading.warehouseId(), reading.sensorId(), reading.sensorType(), reading.readingId());
            feed.publish(FeedMessage.reading(reading));
            return;
        }
        Optional<BigDecimal> comparable = unit.get().convert(value, threshold.get().unit());
        if (comparable.isEmpty()) {
            log.warn("Skipping reading {}: unit {} cannot be compared with threshold unit {}",
                    reading.readingId(), unit.get(), threshold.get().unit());
            return;
        }
        // D7/D3: every valid reading goes to the feed as a READING; a breach adds an ALARM right after it
        feed.publish(FeedMessage.reading(reading));
        if (comparable.get().compareTo(threshold.get().value()) > 0) {
            raiseAlarm(reading, unit.get(), comparable.get(), threshold.get());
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

    private static boolean isComplete(ReadingMessage r) {
        return r != null && r.readingId() != null && notBlank(r.warehouseId()) && notBlank(r.sensorId())
                && notBlank(r.sensorType()) && notBlank(r.value()) && notBlank(r.unit()) && r.receivedAt() != null;
    }

    private static boolean notBlank(String s) {
        return s != null && !s.isBlank();
    }
}
