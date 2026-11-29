package com.monitoring.central.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import com.monitoring.central.config.CentralProperties;
import com.monitoring.central.dto.FeedMessage;
import com.monitoring.central.dto.MessageType;
import com.monitoring.central.dto.ReadingMessage;
import com.monitoring.central.websocket.LiveFeed;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

/** D2, D19, D25-D30, D38: the threshold check rules. */
@ExtendWith(OutputCaptureExtension.class)
class ReadingProcessorTest {

    private static final Instant NOW = Instant.parse("2026-11-29T10:00:00Z");

    private LiveFeed feed;
    private ReadingProcessor processor;

    @BeforeEach
    void setUp() {
        CentralProperties properties = new CentralProperties(
                new CentralProperties.Kafka(List.of("t"), new CentralProperties.Retry(3, Duration.ofSeconds(3))),
                new CentralProperties.Websocket("/ws/readings"),
                new CentralProperties.Thresholds(
                        List.of(new CentralProperties.DefaultThreshold("TEMPERATURE", new BigDecimal("35"), Unit.CELSIUS),
                                new CentralProperties.DefaultThreshold("HUMIDITY", new BigDecimal("50"), Unit.PERCENT)),
                        List.of(new CentralProperties.Threshold("w1", "t9", new BigDecimal("20"), Unit.CELSIUS))));
        feed = mock(LiveFeed.class);
        processor = new ReadingProcessor(new ThresholdRegistry(properties), feed);
    }

    @Test
    void valueAboveThresholdRaisesAlarmAndLogsWarn(CapturedOutput output) {
        processor.process(temperature("w1", "t1", "36", "CELSIUS", NOW));

        FeedMessage sent = published();
        assertThat(sent.messageType()).isEqualTo(MessageType.ALARM);
        assertThat(sent.threshold()).isEqualByComparingTo("35");
        assertThat(sent.thresholdUnit()).isEqualTo("CELSIUS");
        assertThat(sent.value()).isEqualTo("36");
        assertThat(output).contains("WARN").contains(
                "******* w1 t1 sensor value 36 CELSIUS has crossed threshold 35 CELSIUS on 2026-11-29T10:00:00Z *******");
    }

    @Test
    void alarmIsPublishedRightAfterItsReading() { // D7: READING always, then ALARM on a breach
        processor.process(temperature("w1", "t1", "36", "CELSIUS", NOW));

        List<FeedMessage> sent = publishedAll();
        assertThat(sent).extracting(FeedMessage::messageType).containsExactly(MessageType.READING, MessageType.ALARM);
        assertThat(sent.get(0).threshold()).isNull();
        assertThat(sent.get(0).readingId()).isEqualTo(sent.get(1).readingId());
    }

    @Test
    void valueEqualToThresholdIsOnlyAReading() { // D26: strictly greater
        processor.process(temperature("w1", "t1", "35", "CELSIUS", NOW));

        assertThat(publishedAll()).extracting(FeedMessage::messageType).containsExactly(MessageType.READING);
    }

    @Test
    void humidityAboveThresholdRaisesAlarm() {
        processor.process(new ReadingMessage(UUID.randomUUID(), "w1", "h1", "HUMIDITY", "51", "PERCENT", NOW));

        assertThat(published().messageType()).isEqualTo(MessageType.ALARM);
    }

    @Test
    void fahrenheitIsConvertedForTheCheckButSentAsReceived() { // D27
        processor.process(temperature("w1", "t1", "96", "FAHRENHEIT", NOW)); // 35.6 C

        FeedMessage sent = published();
        assertThat(sent.messageType()).isEqualTo(MessageType.ALARM);
        assertThat(sent.value()).isEqualTo("96");
        assertThat(sent.unit()).isEqualTo("FAHRENHEIT");
    }

    @Test
    void alarmLineShowsConvertedValueWhenUnitsDiffer(CapturedOutput output) { // D29
        processor.process(temperature("w1", "t1", "100", "FAHRENHEIT", NOW));

        assertThat(output).contains("******* w1 t1 sensor value 100 FAHRENHEIT (37.8 CELSIUS) "
                + "has crossed threshold 35 CELSIUS on 2026-11-29T10:00:00Z *******");
    }

    @Test
    void fahrenheitBelowThresholdIsAReading() {
        processor.process(temperature("w1", "t1", "95", "FAHRENHEIT", NOW)); // exactly 35 C

        assertThat(published().messageType()).isEqualTo(MessageType.READING);
    }

    @Test
    void sensorWithoutOverrideIsCheckedAgainstItsTypeDefault(CapturedOutput output) { // D25/D38
        processor.process(temperature("w2", "t7", "36", "CELSIUS", NOW)); // new warehouse and sensor, no config

        assertThat(published().messageType()).isEqualTo(MessageType.ALARM);
        assertThat(output).contains("******* w2 t7 sensor value 36 CELSIUS has crossed threshold 35 CELSIUS");
    }

    @Test
    void overrideWinsOverTheTypeDefault() { // D25: w1:t9 has an override of 20 CELSIUS
        processor.process(temperature("w1", "t9", "25", "CELSIUS", NOW));

        FeedMessage sent = published();
        assertThat(sent.messageType()).isEqualTo(MessageType.ALARM);
        assertThat(sent.threshold()).isEqualByComparingTo("20");
    }

    @Test
    void sensorTypeWithoutDefaultIsWarnedButStillPushedAsReading(CapturedOutput output) { // D38
        processor.process(new ReadingMessage(UUID.randomUUID(), "w1", "p1", "PRESSURE", "99", "CELSIUS", NOW));

        assertThat(published().messageType()).isEqualTo(MessageType.READING);
        assertThat(output).contains("No threshold configured for w1:p1 (sensor type PRESSURE has no default)");
    }

    @Test
    void oldReadingAboveThresholdStillRaisesAlarm() { // D30: no age filter, e.g. a backlog or a replay
        Instant dayOld = NOW.minus(Duration.ofDays(1));
        processor.process(temperature("w1", "t1", "40", "CELSIUS", dayOld));

        FeedMessage sent = published();
        assertThat(sent.messageType()).isEqualTo(MessageType.ALARM);
        assertThat(sent.receivedAt()).isEqualTo(dayOld);
    }

    @Test
    void missingFieldIsSkipped() { // D19
        processor.process(temperature("w1", "t1", null, "CELSIUS", NOW));
        processor.process(temperature("w1", "t1", "36", "CELSIUS", null));
        processor.process(temperature("", "t1", "36", "CELSIUS", NOW));

        verify(feed, never()).publish(any());
    }

    @Test
    void unknownUnitIsSkipped(CapturedOutput output) { // D27
        processor.process(temperature("w1", "t1", "300", "KELVIN", NOW));

        verify(feed, never()).publish(any());
        assertThat(output).contains("unknown unit 'KELVIN'");
    }

    @Test
    void unitOfAnotherKindIsSkipped() {
        processor.process(temperature("w1", "t1", "40", "PERCENT", NOW));

        verify(feed, never()).publish(any());
    }

    @Test
    void nonNumericValueIsSkipped() {
        processor.process(temperature("w1", "t1", "hot", "CELSIUS", NOW));

        verify(feed, never()).publish(any());
    }

    private static ReadingMessage temperature(String warehouseId, String sensorId, String value, String unit,
                                              Instant receivedAt) {
        return new ReadingMessage(UUID.randomUUID(), warehouseId, sensorId, "TEMPERATURE", value, unit, receivedAt);
    }

    /** Every message sent to the feed, in order. */
    private List<FeedMessage> publishedAll() {
        ArgumentCaptor<FeedMessage> captor = ArgumentCaptor.forClass(FeedMessage.class);
        verify(feed, atLeastOnce()).publish(captor.capture());
        return captor.getAllValues();
    }

    /** The last message sent to the feed (the ALARM when there is one). */
    private FeedMessage published() {
        List<FeedMessage> all = publishedAll();
        return all.get(all.size() - 1);
    }
}
