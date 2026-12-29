import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.reflect.Proxy;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;

/** A job that causes the problem named by its first argument, for measure-analysis.py. */
public class Trouble {
    public static void main(String[] args) throws Exception {
        String problem = args[0];
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(args.length > 1 ? Integer.parseInt(args[1]) : 1);
        env.addSource(new Numbers(problem)).name("Orders").setParallelism(1)
                .rebalance().map(new Work(problem)).name("Enrich")
                .rebalance().addSink(new Nothing()).name("Store");
        env.execute("Trouble");
    }

    static class Numbers implements SourceFunction<Long> {
        private final String problem;
        private volatile boolean isRunning = true;

        Numbers(String problem) {
            this.problem = problem;
        }

        @Override
        public void run(SourceContext<Long> out) throws Exception {
            for (long n = 0; isRunning; n++) {
                synchronized (out.getCheckpointLock()) {
                    out.collect(n);
                }
                if (problem.equals("bursts")) {
                    // Fills the buffers, then leaves time to drain them, so that this vertex is
                    // held back although the next one is not busy all the time.
                    if (n % 25_000 == 0) {
                        Thread.sleep(550);
                    }
                } else if (!problem.equals("bottleneck")) {
                    Thread.sleep(20);
                }
            }
        }

        @Override
        public void cancel() {
            isRunning = false;
        }
    }

    static class Work extends RichMapFunction<Long, Long> implements CheckpointedFunction {
        private static final double NEARLY_FULL = 0.93;
        private static final List<Object> KEPT = Collections.synchronizedList(new ArrayList<>());

        private final String problem;

        Work(String problem) {
            this.problem = problem;
        }

        @Override
        public Long map(Long n) throws Exception {
            if (problem.equals("bottleneck")) {
                Thread.sleep(2);
            } else if (problem.equals("bursts")) {
                long end = System.nanoTime() + 40_000;
                while (System.nanoTime() < end) {}
            } else if (n > 100) {
                // After the job has run for a moment, as one in production would have.
                fail(n);
            }
            return n;
        }

        private void fail(long n) throws Exception {
            switch (problem) {
                case "heap":
                    while (true) KEPT.add(new byte[1 << 20]);
                case "heapfull":
                    Runtime jvm = Runtime.getRuntime();
                    long used = jvm.totalMemory() - jvm.freeMemory();
                    if (n % 5 == 0 && used < jvm.maxMemory() * NEARLY_FULL) {
                        KEPT.add(new byte[400 << 10]);
                    }
                    break;
                case "metaspace":
                    while (true) loadClasses(1);
                case "metafull":
                    while (metaspace() < NEARLY_FULL) loadClasses(NEARLY_FULL);
                    break;
                case "direct":
                    while (true) KEPT.add(ByteBuffer.allocateDirect(8 << 20));
                case "threads":
                    while (true) {
                        Thread thread = new Thread(Work::sleepLong);
                        thread.setDaemon(true);
                        thread.start();
                    }
                case "external":
                    new Socket("127.0.0.1", 9).close();
                    break;
                case "other":
                    throw new IllegalStateException("order " + n + " has no customer");
                default:
            }
        }

        private static void sleepLong() {
            try {
                Thread.sleep(600_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        /** Many in one loader, as the classes of a job are, so that little space is wasted. */
        private static void loadClasses(double limit) {
            Class<?>[] some = {
                List.class, Runnable.class, Comparable.class, java.util.Map.class,
                java.util.Queue.class, java.util.concurrent.Callable.class, java.util.Set.class,
                java.util.Iterator.class, java.util.Comparator.class, CharSequence.class
            };
            ClassLoader loader = new ClassLoader(Work.class.getClassLoader()) {};
            for (int bits = 1; bits < 1 << some.length; bits++) {
                List<Class<?>> chosen = new ArrayList<>();
                for (int i = 0; i < some.length; i++) {
                    if ((bits >> i & 1) == 1) chosen.add(some[i]);
                }
                try {
                    KEPT.add(Proxy.getProxyClass(loader, chosen.toArray(new Class<?>[0])));
                } catch (IllegalArgumentException e) {
                    // Some of these cannot be implemented by the same class.
                    continue;
                }
                if (limit < 1 && bits % 20 == 0 && metaspace() > limit) return;
            }
        }

        private static double metaspace() {
            for (MemoryPoolMXBean pool : ManagementFactory.getMemoryPoolMXBeans()) {
                if (pool.getName().equals("Metaspace")) {
                    return (double) pool.getUsage().getUsed() / pool.getUsage().getMax();
                }
            }
            throw new IllegalStateException("this JVM has no pool named Metaspace");
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            if (problem.equals("neartimeout")) Thread.sleep(7_000);
            if (problem.equals("backtoback")) Thread.sleep(1_500);
        }

        @Override
        public void initializeState(FunctionInitializationContext context) {}
    }

    static class Nothing implements SinkFunction<Long> {
        @Override
        public void invoke(Long value, Context context) {}
    }
}
