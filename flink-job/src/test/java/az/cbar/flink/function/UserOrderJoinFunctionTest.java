package az.cbar.flink.function;

import az.cbar.flink.model.OrderEvent;
import az.cbar.flink.model.OrderHistory;
import az.cbar.flink.model.UserEvent;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** The join and its State TTL, with the state clock moved by hand. */
class UserOrderJoinFunctionTest {

    private static final long DAY = Duration.ofDays(1).toMillis();

    private KeyedTwoInputStreamOperatorTestHarness<Long, UserEvent, OrderEvent, OrderHistory> harness;

    @BeforeEach
    void setUp() throws Exception {
        harness = new KeyedTwoInputStreamOperatorTestHarness<>(
                new KeyedCoProcessOperator<>(new UserOrderJoinFunction(Duration.ofDays(30))),
                UserEvent::id, OrderEvent::userId, Types.LONG);
        harness.open();
    }

    @AfterEach
    void tearDown() throws Exception {
        harness.close();
    }

    @Test
    void orderWaitsForItsUserThenIsJoined() throws Exception {
        harness.setStateTtlProcessingTime(0);
        harness.processElement2(new StreamRecord<>(order(10, "Laptop")));
        assertEquals(List.of(), products());               // user not known yet: the order waits

        harness.processElement1(new StreamRecord<>(user("+994501112233")));
        assertEquals(List.of("Laptop +994501112233"), products());
    }

    @Test
    void orderOlderThanTtlIsNoLongerReEmittedWhenUserChanges() throws Exception {
        harness.setStateTtlProcessingTime(0);
        harness.processElement1(new StreamRecord<>(user("+994501112233")));
        harness.processElement2(new StreamRecord<>(order(10, "Laptop")));        // day 0

        harness.setStateTtlProcessingTime(20 * DAY);
        harness.processElement2(new StreamRecord<>(order(11, "Mouse")));         // day 20
        harness.getOutput().clear();

        harness.setStateTtlProcessingTime(25 * DAY);                             // both still within 30 days
        harness.processElement1(new StreamRecord<>(user("+994509990000")));
        assertEquals(List.of("Laptop +994509990000", "Mouse +994509990000"), products());
        harness.getOutput().clear();

        harness.setStateTtlProcessingTime(31 * DAY);                             // Laptop expired, Mouse not
        harness.processElement1(new StreamRecord<>(user("+994507770000")));
        assertEquals(List.of("Mouse +994507770000"), products());
    }

    private List<String> products() {
        return harness.extractOutputValues().stream()
                .map(h -> h.order().product() + " " + h.user().phone())
                .sorted()
                .toList();
    }

    private static UserEvent user(String phone) {
        return new UserEvent(1L, "Aysel Məmmədova", "aysel@example.az", phone, "2026-12-01T00:00:00Z",
                "2026-12-01T00:00:00Z");
    }

    private static OrderEvent order(long id, String product) {
        return new OrderEvent(id, 1L, product, 1, BigDecimal.TEN, "AZN", "NEW", "2026-12-01T00:00:00Z",
                "2026-12-01T00:00:00Z");
    }
}
