package practika4;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Vector;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;

public class WorkStealing {

    enum TaskDistribution {
        UNIFORM,
        PERIODIC,
        PARETO
    }

    enum TaskKind {
        SLEEP,
        BLACK_HOLE
    }

    interface Shutdownable{
        void shutdown();
    }

    public interface ShutdownableExecutor extends Shutdownable, Executor{}
    static class ThreadPerTaskExecutor implements ShutdownableExecutor{
        List<Thread> threads = new ArrayList<>();
        @Override
        public void execute(Runnable command) {
            var t = new Thread(command);
            threads.add(t);
            t.start();
        }
        public void shutdown(){
            threads.forEach(t -> {try {t.join();} catch (InterruptedException e) {throw new RuntimeException(e);}});
        }
    }

    static class FixedThreadPoolExecutor implements ShutdownableExecutor {
        private final ExecutorService pool;

        FixedThreadPoolExecutor(int threads) {
            this.pool = Executors.newFixedThreadPool(threads);
        }

        @Override
        public void execute(Runnable command) {
            pool.execute(command);
        }

        @Override
        public void shutdown() {
            pool.shutdown();
            try {
                while (!pool.awaitTermination(1, TimeUnit.MINUTES)) {
                    // ждём, пока все задачи не выполнятся
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                pool.shutdownNow();
                throw new RuntimeException(e);
            }
        }
    }

    static class RoundRobinExecutor implements ShutdownableExecutor {

        protected static final Runnable EXIT_TASK = () -> {};

        AtomicInteger counter = new AtomicInteger(0);

        List<Thread> threads;
        Vector<BlockingDeque<Runnable>> tasks;
        volatile boolean isShuttingDown = false;

        RoundRobinExecutor(int threads){
            Supplier<IntStream> stream = () -> IntStream.iterate(0, x->x<threads, x->x+1);
            tasks = new Vector<>(
                    stream.get()
                            .mapToObj(x-> new LinkedBlockingDeque<Runnable>())
                            .toList());
            this.threads = stream.get()
                    .mapToObj(this::spawnThread)
                    .toList();
            this.threads.forEach(Thread::start);
        }

        Thread spawnThread(int id){
            return new Thread(() ->
            {
                while (true) {
                    Runnable task;
                    try {
                        task = tasks.get(id).takeFirst();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    if (task == EXIT_TASK)
                        return;
                    task.run();
                }
            }
            );
        }

        @Override
        public void shutdown() {
            synchronized (this) {
                if (!isShuttingDown) {
                    isShuttingDown = true;
                    tasks.forEach(queue -> queue.addLast(EXIT_TASK));
                }
            }
            threads.forEach(t -> {
                try {
                    t.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            });
        }

        @Override
        public synchronized void execute(Runnable command) {
            if (isShuttingDown)
                throw new RejectedExecutionException("Executor is shutting down");
            tasks.get(counter.addAndGet(1) % threads.size()).addLast(command);
        }
    }

    static class WorkStealingExecutor extends RoundRobinExecutor {

        WorkStealingExecutor(int threads) {
            super(threads);
        }

        @Override
        Thread spawnThread(int id) {
            return new Thread(() -> {
                while (true) {
                    Runnable task = tasks.get(id).pollFirst();
                    if (task == null)
                        task = stealTask(id);

                    if (task == null) {
                        try {
                            task = tasks.get(id).pollFirst(1, TimeUnit.MILLISECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                        if (task == null)
                            continue;
                    }

                    if (task == EXIT_TASK) {
                        task = stealTask(id);
                        if (task == null)
                            return;
                        tasks.get(id).addLast(EXIT_TASK);
                    }

                    task.run();
                }
            });
        }

        private Runnable stealTask(int thiefId) {
            for (int offset = 1; offset < tasks.size(); offset++) {
                var queue = tasks.get((thiefId + offset) % tasks.size());
                var task = queue.pollLast();

                if (task == EXIT_TASK) {
                    task = queue.pollLast();
                    queue.addLast(EXIT_TASK);
                }

                if (task != null)
                    return task;
            }
            return null;
        }
    }

    // Это вещи, которые нам нужны
    static final int THREAD_NUMBER = 10;
    static final int TASK_NUMBER = 100_000;
    // для быстрой проверки можно запустить с -Dtarget=1000
    static final int TARGET_OPTIMAL_FULL_TIME = Integer.getInteger("target", 10_000); //ms = 10 s

    // Это всякое вспомогательное побочное
    static final int MEAN_TASK_TIME =  (int) Math.round((TARGET_OPTIMAL_FULL_TIME + 0d) / TASK_NUMBER * THREAD_NUMBER); //ms
    static final int LOWER_TASK_TIME_BOUND = 0;
    static final int HIGHER_TASK_TIME_BOUND = MEAN_TASK_TIME * 2+1;
    static final int ESTIMATED_OPTIMAL_TIME = MEAN_TASK_TIME * TASK_NUMBER / THREAD_NUMBER;
    static final long TARGET_TOTAL_TASK_TIME = (long) TARGET_OPTIMAL_FULL_TIME * THREAD_NUMBER;
    static final long RANDOM_SEED = 42;
    static final double PARETO_SHAPE = 1.5;
    static final int PARETO_RAW_MAX_TASK_TIME = MEAN_TASK_TIME * 100;


    static volatile long sink;

    static long blackHole(long difficulty) {
        long x = 0x9E3779B97F4A7C15L;
        for (long i = 0; i < difficulty; i++) {
            x ^= x << 13;
            x ^= x >>> 7;
            x ^= x << 17;
        }
        sink = x;
        return x;
    }

    static volatile double difficultyPerMs = 1;

    static void calibrateBlackHole() {
        for (int i = 0; i < 20; i++) blackHole(50_000_000L); // прогрев JIT
        long difficulty = 200_000_000L;
        long best = Long.MAX_VALUE;
        for (int i = 0; i < 5; i++) {
            long start = System.nanoTime();
            blackHole(difficulty);
            best = Math.min(best, System.nanoTime() - start);
        }
        difficultyPerMs = difficulty / (best / 1_000_000d);
    }

    static void checkLinearity() {
        long base = 50_000_000L;
        long t1 = Long.MAX_VALUE;
        for (int r = 0; r < 5; r++) {
            long s = System.nanoTime();
            blackHole(base);
            t1 = Math.min(t1, System.nanoTime() - s);
        }
        for (int k : new int[]{1, 2, 4, 8}) {
            long tk = Long.MAX_VALUE;
            for (int r = 0; r < 5; r++) {
                long s = System.nanoTime();
                blackHole(base * k);
                tk = Math.min(tk, System.nanoTime() - s);
            }
            System.out.printf("blackHole(%d * base): %.1f ms, ratio to base: %.2f%n",
                    k, tk / 1_000_000d, (double) tk / t1);
        }
    }

    static volatile TaskKind taskKind = TaskKind.SLEEP;

    static Runnable createTask(int duration){
        if (taskKind == TaskKind.BLACK_HOLE) {
            long difficulty = Math.round(duration * difficultyPerMs);
            return () -> blackHole(difficulty);
        }
        return () -> {
            try {
                Thread.sleep(duration);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        };
    }

    static int createTaskDuration(TaskDistribution distribution, int taskId, Random random) {
        return switch (distribution) {
            case UNIFORM -> random.nextInt(LOWER_TASK_TIME_BOUND, HIGHER_TASK_TIME_BOUND);
            case PERIODIC -> taskId % THREAD_NUMBER == 0
                    ? MEAN_TASK_TIME * THREAD_NUMBER
                    : 0;
            case PARETO -> {
                var scale = MEAN_TASK_TIME * (PARETO_SHAPE - 1) / PARETO_SHAPE;
                var duration = scale / Math.pow(1 - random.nextDouble(), 1 / PARETO_SHAPE);
                yield (int) Math.min(Math.round(duration), PARETO_RAW_MAX_TASK_TIME);
            }
        };
    }

    static int[] createTaskDurations(TaskDistribution distribution) {
        var random = new Random(RANDOM_SEED);
        var durations = new int[TASK_NUMBER];

        long totalDuration = 0;
        for (int taskId = 0; taskId < TASK_NUMBER; taskId++) {
            durations[taskId] = createTaskDuration(distribution, taskId, random);
            totalDuration += durations[taskId];
        }

        double scale = (double) TARGET_TOTAL_TASK_TIME / totalDuration;
        double remainder = 0;
        long normalizedTotal = 0;
        for (int taskId = 0; taskId < TASK_NUMBER; taskId++) {
            double scaledDuration = durations[taskId] * scale + remainder;
            durations[taskId] = (int) scaledDuration;
            remainder = scaledDuration - durations[taskId];
            normalizedTotal += durations[taskId];
        }

        for (int taskId = 0; normalizedTotal < TARGET_TOTAL_TASK_TIME; taskId++) {
            durations[taskId % TASK_NUMBER]++;
            normalizedTotal++;
        }
        for (int taskId = 0; normalizedTotal > TARGET_TOTAL_TASK_TIME; taskId++) {
            int index = taskId % TASK_NUMBER;
            if (durations[index] > 0) {
                durations[index]--;
                normalizedTotal--;
            }
        }

        return durations;
    }

    static Vector<Runnable> createTasks(TaskDistribution distribution){
        var durations = createTaskDurations(distribution);
        return new Vector<>(
                IntStream
                        .iterate(0, x -> x < TASK_NUMBER, x -> x + 1)
                        .mapToObj(x -> createTask(durations[x]))
                        .toList()
        );
    }

    public record Pair<A,B>(A first, B second){};

    public static Pair<Long, Long> measureExecutor(ShutdownableExecutor executor, TaskDistribution distribution){
        var tasks = createTasks(distribution);
        var start = System.nanoTime();
        tasks.forEach(executor::execute);
        var submitionEnd = System.nanoTime();
        executor.shutdown();
        var finish = System.nanoTime();
        return new Pair<>(submitionEnd - start, finish - start);
    }

    static void report(String name, Pair<Long, Long> result) {
        System.out.println(name + " submition time: " + result.first / 1_000_000d);
        System.out.println(name + " execution time: " + result.second / 1_000_000d);
    }

    public static void main(String[] args) {
        System.out.println("Cores: " + Runtime.getRuntime().availableProcessors());
        System.out.println("Target optimal time: " + TARGET_OPTIMAL_FULL_TIME);
        System.out.println("Estimated optimal time: " + ESTIMATED_OPTIMAL_TIME);

        calibrateBlackHole();
        System.out.println("blackHole difficulty per ms: " + difficultyPerMs);
        checkLinearity();

        for (var kind : TaskKind.values()) {
            taskKind = kind;
            System.out.println("==================== Task kind: " + kind + " ====================");

            if (!Boolean.getBoolean("skipThreadPerTask")) {
                report("Thread per task executor",
                        measureExecutor(new ThreadPerTaskExecutor(), TaskDistribution.UNIFORM));
            }

            for (var distribution : TaskDistribution.values()) {
                System.out.println("Task distribution: " + distribution);

                report("Round Robin Executor", measureExecutor(new RoundRobinExecutor(THREAD_NUMBER), distribution));
                report("Work Stealing Executor", measureExecutor(new WorkStealingExecutor(THREAD_NUMBER), distribution));
                report("Fixed Thread Pool Executor", measureExecutor(new FixedThreadPoolExecutor(THREAD_NUMBER), distribution));
            }
        }
    }
}
