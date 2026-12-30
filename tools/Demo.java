import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

/** The jobs of a made-up shop, for screenshots.py. The argument names one. */
public class Demo {
    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        switch (args[0]) {
            case "enrichment" -> {
                env.enableCheckpointing(10_000);
                env.getCheckpointConfig().setCheckpointTimeout(8_000);
                env.getCheckpointConfig().setTolerableCheckpointFailureNumber(1000);
                read(env, "Orders", 600, Long.MAX_VALUE).rebalance()
                    .map(new Lookup(8)).name("Look up customer").setParallelism(2).rebalance()
                    .sinkTo(new DiscardingSink<>()).name("Order store").setParallelism(2);
                env.execute("Order Enrichment");
            }
            case "fraud" -> {
                env.enableCheckpointing(10_000);
                read(env, "Payments", 400, Long.MAX_VALUE).keyBy(n -> n % 5_000)
                    .map(new Score()).name("Score by card").setParallelism(2).rebalance()
                    .filter(n -> n % 7 == 0).name("Suspicious only").rebalance()
                    .sinkTo(new DiscardingSink<>()).name("Alerts");
                env.execute("Payment Fraud Detection");
            }
            case "tracking" -> {
                env.enableCheckpointing(15_000);
                read(env, "Shipments", 150, Long.MAX_VALUE).keyBy(n -> n % 800)
                    .map(new Count()).name("Latest position").rebalance()
                    .sinkTo(new DiscardingSink<>()).name("Tracking page");
                env.execute("Shipment Tracking");
            }
            case "stock" -> {
                env.enableCheckpointing(10_000);
                read(env, "Stock changes", 50, Long.MAX_VALUE).rebalance()
                    .map(new Upsert()).name("Write to inventory-db").rebalance()
                    .sinkTo(new DiscardingSink<>()).name("Audit log");
                env.execute("Stock Sync");
            }
            case "returns" -> {
                env.enableCheckpointing(10_000);
                var returns = read(env, "Returns", 400, Long.MAX_VALUE);
                var checked = returns.rebalance()
                    .map(new Lookup(3)).name("Check condition").setParallelism(2);
                checked.rebalance().sinkTo(new DiscardingSink<>()).name("Returns archive");
                // The desk also reads every return as it comes in, past the check.
                checked.keyBy(n -> n % 500).union(returns.broadcast())
                    .sinkTo(new DiscardingSink<>()).name("Refund desk");
                env.execute("Returns Handling");
            }
            case "import" -> {
                read(env, "Price list", 5_000, 20_000).rebalance()
                    .sinkTo(new DiscardingSink<>()).name("Product catalog");
                env.execute("Daily Price Import");
            }
            default -> throw new IllegalArgumentException(args[0]);
        }
    }

    static DataStream<Long> read(
            StreamExecutionEnvironment env, String name, int perSecond, long records) {
        var numbers = new DataGeneratorSource<Long>(
            n -> n, records, RateLimiterStrategy.perSecond(perSecond), Types.LONG);
        env.setParallelism(1);
        return env.fromSource(numbers, WatermarkStrategy.forMonotonousTimestamps(), name);
    }

    /** Waits for an answer, as from a service that is too slow. */
    static class Lookup extends RichMapFunction<Long, Long> {
        private final int milliseconds;

        Lookup(int milliseconds) {
            this.milliseconds = milliseconds;
        }

        @Override
        public Long map(Long order) throws Exception {
            Thread.sleep(milliseconds);
            return order;
        }
    }

    static class Count extends RichMapFunction<Long, Long> {
        private transient ValueState<Long> seen;

        @Override
        public void open(OpenContext context) {
            seen = getRuntimeContext().getState(new ValueStateDescriptor<>("seen", Types.LONG));
        }

        @Override
        public Long map(Long n) throws Exception {
            seen.update(seen.value() == null ? 1 : seen.value() + 1);
            return n;
        }
    }

    /** Registers metrics of its own, which come and go like waves. */
    static class Score extends Count {
        private transient Counter flagged;
        private transient Counter blocked;

        @Override
        public void open(OpenContext context) {
            super.open(context);
            var metrics = getRuntimeContext().getMetricGroup().addGroup("fraud");
            flagged = metrics.counter("flagged");
            blocked = metrics.counter("blocked");
            // A lambda that uses no variable is one object for all subtasks in a TaskManager, and
            // Flink 2.3 reported it for one of them only.
            int subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
            metrics.gauge("openReviews",
                (Gauge<Long>) () -> Math.round(40 - 6 * subtask + 25 * wave(140)));
            metrics.gauge("averageRisk",
                (Gauge<Double>) () -> 0.4 - 0.05 * subtask + 0.2 * wave(100));
        }

        @Override
        public Long map(Long payment) throws Exception {
            if (Math.random() < 0.12 + 0.1 * wave(90)) {
                flagged.inc();
                if (Math.random() < 0.2 + 0.15 * wave(60)) {
                    blocked.inc();
                }
            }
            return super.map(payment);
        }

        /** From -1 to 1 and back. */
        private static double wave(int seconds) {
            return Math.sin(2 * Math.PI * System.currentTimeMillis() / 1000 / seconds);
        }
    }

    /** Loses its database after a while, and does not get it back. */
    static class Upsert extends RichMapFunction<Long, Long> {
        @Override
        public Long map(Long change) throws Exception {
            if (change > 1_500) {
                try (Socket database = new Socket()) {
                    database.connect(new InetSocketAddress("127.0.0.1", 5432), 1_000);
                } catch (IOException e) {
                    throw new IOException("Could not write to inventory-db:5432", e);
                }
            }
            return change;
        }
    }
}
