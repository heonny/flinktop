import java.net.InetAddress;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.plugin.PluginUtils;
import org.apache.flink.runtime.taskexecutor.TaskManagerRunner;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

/** Usage: Large (JobManager) (TaskManagers) (jobs) (subtasks of one more job, or 0). All in one JVM. */
public class Large {
    public static void main(String[] args) throws Exception {
        int nodes = Integer.parseInt(args[1]);
        int jobs = Integer.parseInt(args[2]);
        int wide = Integer.parseInt(args[3]);
        for (int i = 0; i < nodes; i++) {
            start(args[0], "tm-" + i, (jobs + wide) / nodes + 1);
        }
        if (wide > 0) {
            submit(args[0], "wide", wide);
        }
        for (int i = 0; i < jobs; i++) {
            submit(args[0], "job-" + i, 1);
        }
        System.out.println("SUBMITTED");
        Thread.sleep(Long.MAX_VALUE);
    }

    static void start(String jobManager, String id, int slots) throws Exception {
        String[] options = {
            "jobmanager.rpc.address", jobManager,
            "taskmanager.resource-id", id,
            "taskmanager.host", InetAddress.getLocalHost().getHostAddress(),
            "taskmanager.numberOfTaskSlots", "" + slots,
            "io.tmp.dirs", "/tmp/" + id,
            // As little memory and as few threads as 100 of them in one JVM need.
            "taskmanager.cpu.cores", "1",
            "taskmanager.memory.segment-size", "4kb",
            "taskmanager.memory.network.min", "6mb",
            "taskmanager.memory.network.max", "6mb",
            "taskmanager.memory.managed.size", "4mb",
            "taskmanager.memory.task.heap.size", "64mb",
            "taskmanager.memory.task.off-heap.size", "0b",
            "taskmanager.memory.framework.heap.size", "16mb",
            "taskmanager.memory.framework.off-heap.size", "16mb",
            "taskmanager.memory.jvm-metaspace.size", "64mb",
            "taskmanager.memory.jvm-overhead.min", "16mb",
            "taskmanager.memory.jvm-overhead.max", "16mb",
            "taskmanager.network.netty.num-arenas", "1",
            "taskmanager.network.netty.server.numThreads", "1",
            "taskmanager.network.netty.client.numThreads", "1",
            "cluster.io-pool.size", "1",
            "pekko.fork-join-executor.parallelism-min", "1",
            "pekko.fork-join-executor.parallelism-max", "2",
        };
        Configuration config = new Configuration();
        for (int i = 0; i < options.length; i += 2) {
            config.setString(options[i], options[i + 1]);
        }
        new TaskManagerRunner(
                config,
                PluginUtils.createPluginManagerFromRootFolder(config),
                TaskManagerRunner::createTaskExecutorService)
            .start();
    }

    /** Four vertices, or two when wide: another shuffle would need too many buffers. */
    static void submit(String jobManager, String name, int wide) throws Exception {
        var env = StreamExecutionEnvironment.createRemoteEnvironment(jobManager, 8081);
        env.setParallelism(1);
        env.enableCheckpointing(10_000);
        var enriched = env.fromSequence(0, Long.MAX_VALUE)
            .map(n -> { Thread.sleep(20); return n; }).returns(Types.LONG).name("Pace")
            .rebalance()
            .map(n -> n + 1).returns(Types.LONG).name("Enrich").setParallelism(wide);
        var even = (wide == 1 ? enriched.rebalance() : enriched)
            .filter(n -> n % 2 == 0).name("Even").setParallelism(wide);
        (wide == 1 ? even.rebalance() : even)
            .sinkTo(new DiscardingSink<Long>()).name("Store").setParallelism(wide);
        env.executeAsync(name);
    }
}
