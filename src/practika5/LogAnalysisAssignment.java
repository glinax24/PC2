package practika5;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/*
 * ПРАКТИЧЕСКОЕ ЗАДАНИЕ: МНОГОПОТОЧНЫЙ АНАЛИЗ ЛОГОВ ВЕБ-СЕРВЕРА
 *
 * Крупные части задания:
 * 1. Сгенерировать набор настоящих файлов с логами.
 * 2. Реализовать разбор строк и последовательный отчёт.
 * 3. Распараллелить обработку нескольких файлов через ExecutorService.
 * 4. Сделать общую статистику потокобезопасной.
 * 5. Ограничить число одновременно читаемых файлов через Semaphore.
 * 6. Добавить Atomic-счётчики, CAS и корректное ожидание завершения.
 * 7. Реализовать досрочную остановку анализа через volatile.
 * 8. Сформулировать и доказать инварианты корректности и отсутствия дедлоков.
 * 9. Реализовать обработку повреждённых файлов и частичный отчёт.
 *
 * ФАЙЛ МОЖНО ЗАПУСТИТЬ САМОСТОЯТЕЛЬНО:
 *   java LogAnalysisAssignment generate logs 20 1000
 *   java LogAnalysisAssignment check
 *
 * Первая команда создаёт каталог logs и файлы access-000.log, access-001.log и т.д.
 * Аргументы: каталог, количество файлов, количество строк в каждом файле.
 * Вторая команда выполняет встроенную проверку генератора и итератора строк.
 *
 * ФОРМАТ СТРОКИ:
 *   METHOD PATH STATUS RESPONSE_BYTES DURATION_MILLIS
 * Например:
 *   GET /api/users 200 820 4
 *
 * Поля разделены одним или несколькими пробелами.
 * Успешный запрос имеет статус от 200 до 399 включительно.
 * Ошибочный запрос имеет статус от 400 и выше.
 *
 * ГОТОВЫЕ СТРУКТУРЫ:
 *   LogEntry       — одна разобранная запись.
 *   LogFile        — путь к одному файлу.
 *   PathStatistics — неизменяемая статистика одного URL.
 *   Report         — итоговый отчёт.
 *   LogFileLines   — итератор строк файла.
 *   GenerateLogs   — генератор входных файлов.
 *
 * ВАЖНО ПРО LogFileLines:
 * Итератор потоконебезопасен. Один экземпляр Iterator<String> нельзя читать
 * из нескольких потоков одновременно. Каждый поток должен получить собственный
 * итератор для своего файла. Нельзя разделить один итератор между задачами.
 * Сам файл можно читать параллельно разными потоками только при условии, что
 * каждый поток создаёт отдельный итератор.
 *
 * ЧАСТИ ЗАДАНИЯ:
 *
 * 1. РАЗБОР СТРОКИ
 * Реализуйте преобразование одной строки в LogEntry. Проверьте количество
 * полей, преобразуйте числовые значения и выбрасывайте понятную ошибку для
 * повреждённой строки.
 *
 * 2. ПОСЛЕДОВАТЕЛЬНЫЙ ОТЧЁТ
 * Напишите обработку всех файлов одним потоком. Для каждого URL собирайте
 * количество запросов, количество успешных запросов и ошибок, объём ответов,
 * суммарное и максимальное время обработки. Этот вариант станет эталоном для
 * проверки многопоточной версии.
 *
 * 3. ПАРАЛЛЕЛЬНАЯ ОБРАБОТКА ФАЙЛОВ
 * Создайте фиксированный ExecutorService. Каждый файл обрабатывается отдельной
 * задачей. Рабочий поток создаёт собственный LogFileLines.Iterator, читает свой
 * файл и передаёт записи в общий аккумулятор. Главный поток должен дождаться
 * завершения всех файлов и только потом построить Report.
 *
 * 4. ПОТОКОБЕЗОПАСНАЯ СТАТИСТИКА
 * Реализуйте аккумулятор статистики. Сначала допустимо использовать один общий
 * synchronized-метод. Затем реализуйте вариант с отдельным synchronized-аккумулятором
 * для каждого URL и ConcurrentHashMap. Сравните эти варианты на данных, где почти
 * все запросы относятся к одному URL, и на данных с большим числом URL.
 *
 * 5. ОГРАНИЧЕНИЕ ЧТЕНИЯ ФАЙЛОВ
 * Добавьте Semaphore, ограничивающий число файлов, которые могут обрабатываться
 * одновременно. Рабочих потоков может быть больше разрешений семафора. Разрешение
 * нужно получить перед чтением файла и гарантированно вернуть после завершения.
 * Добавьте наблюдение за текущим и максимальным числом активных файлов.
 *
 * 6. ATOMIC-СЧЁТЧИКИ И CAS
 * Добавьте счётчики обработанных файлов, прочитанных строк, корректных записей,
 * повреждённых записей, ошибок чтения и активных файлов. Для максимального числа
 * активных файлов используйте AtomicInteger и compareAndSet. Обычные изменяемые
 * int/long для этих глобальных счётчиков не используйте.
 *
 * 7. ОЖИДАНИЕ ЗАВЕРШЕНИЯ
 * Организуйте ожидание всех файлов через CountDownLatch либо через набор Future.
 * Завершение задачи должно учитываться даже при исключении. ExecutorService нужно
 * корректно закрыть и дождаться его завершения.
 *
 * CountDownLatch — это одноразовый счётчик-сигнал. Его создают с начальным
 * числом, например равным количеству файлов. Главный поток вызывает await()
 * и блокируется, пока счётчик не станет равен нулю. Каждая завершившаяся задача
 * один раз вызывает countDown(), уменьшая счётчик. Когда последний счётчик
 * уменьшен до нуля, все ожидающие потоки продолжают работу. Увеличить latch
 * обратно или использовать его повторно нельзя, поэтому для нового запуска
 * создаётся новый объект. Вызов countDown() нужно помещать в finally, чтобы
 * исключение в задаче не оставило главный поток ждать бесконечно.
 *
 * 8. ДОСРОЧНАЯ ОСТАНОВКА
 * Добавьте volatile-флаг остановки. После остановки новые строки не начинают
 * обрабатываться, а уже начатая операция может завершиться. Опишите, какие данные
 * входят в частичный отчёт. Не оставляйте рабочие потоки и разрешения семафора
 * в подвешенном состоянии.
 *
 * 9. ПОВРЕЖДЁННЫЕ ФАЙЛЫ И ЧАСТИЧНЫЙ ОТЧЁТ
 * Сделайте так, чтобы ошибка одного файла не отменяла обработку остальных файлов.
 * В итоговом результате отдельно храните список или число файлов, которые не удалось
 * обработать. Решите, что происходит при повреждённой строке: прекращается обработка
 * всего файла или пропускается только эта строка. Выберите один вариант и явно
 * зафиксируйте его в документации. Для полного запуска корректные файлы должны
 * давать полный отчёт, а ошибка должна быть видна пользователю.
 *
 * ИНВАРИАНТЫ, КОТОРЫЕ НУЖНО ДОКАЗАТЬ:
 * - каждая строка полного запуска обработана ровно один раз;
 * - для каждого URL requests = successful + errors;
 * - maxDuration <= totalDuration при наличии запросов;
 * - 0 <= activeFiles <= semaphoreLimit;
 * - после завершения анализа activeFiles равно нулю;
 * - один повреждённый файл не мешает обработке остальных;
 * - в программе нет дедлока.
 *
 * В доказательстве отсутствия дедлока укажите порядок захвата мониторов и
 * семафоров. Отдельно объясните, может ли поток ждать acquire(), удерживая
 * synchronized-монитор, и почему разрешение семафора возвращается при исключении.
 * Объясните, почему volatile нужен для флага остановки.
 *
 * НЕБОЛЬШИЕ ЭКСПЕРИМЕНТЫ ПОСЛЕ РЕАЛИЗАЦИИ:
 * - сравнить 1 и 4 рабочих потока;
 * - сравнить лимит семафора 1 и 4;
 * - сравнить глобальную блокировку и блокировки по URL;
 * - добавить одну повреждённую строку или один повреждённый файл и проверить,
 *   что остальные данные всё равно попадают в отчёт.
 * Эксперименты не требуют дополнительной архитектуры или новых классов.
 */

public class LogAnalysisAssignment {

    public record LogEntry(
            String method,
            String path,
            int status,
            long responseBytes,
            long durationMillis
    ) {}

    public record LogFile(Path path) {}

    public record PathStatistics(
            long requests,
            long successful,
            long errors,
            long responseBytes,
            long totalDurationMillis,
            long maxDurationMillis
    ) {}

    public record Report(
            long totalRequests,
            long successfulRequests,
            long errorRequests,
            long responseBytes,
            long maxDurationMillis
    ) {}

    public static final class LineParseException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public LineParseException(String message) {
            super(message);
        }

        public LineParseException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    public enum StatisticsStrategy {
        GLOBAL_LOCK,
        PER_PATH_LOCK
    }

    public record AnalysisOptions(
            int workerThreads,
            int semaphoreLimit,
            StatisticsStrategy strategy
    ) {
        public AnalysisOptions {
            if (workerThreads < 1) {
                throw new IllegalArgumentException(
                        "workerThreads must be at least 1"
                );
            }
            if (semaphoreLimit < 1) {
                throw new IllegalArgumentException(
                        "semaphoreLimit must be at least 1"
                );
            }
            Objects.requireNonNull(strategy, "strategy");
        }
    }

    public record AnalysisResult(
            Report report,
            Map<String, PathStatistics> pathStatistics,
            List<Path> failedFiles,
            List<String> diagnostics,
            boolean stoppedEarly,
            long discoveredFiles,
            long processedFiles,
            long readLines,
            long validRecords,
            long corruptedRecords,
            long readErrors,
            int maxActiveFiles,
            int activeFilesAfter
    ) {
        public AnalysisResult {
            Objects.requireNonNull(report, "report");
            Objects.requireNonNull(pathStatistics, "pathStatistics");
            Objects.requireNonNull(failedFiles, "failedFiles");
            Objects.requireNonNull(diagnostics, "diagnostics");
            pathStatistics = Collections.unmodifiableMap(
                    new TreeMap<>(pathStatistics)
            );
            failedFiles = List.copyOf(failedFiles);
            diagnostics = List.copyOf(diagnostics);
        }

        public boolean isComplete() {
            return !stoppedEarly
                    && failedFiles.isEmpty()
                    && corruptedRecords == 0
                    && processedFiles == discoveredFiles;
        }

        public void verifyInvariants(int semaphoreLimit) {
            long requests = 0;
            long successful = 0;
            long errors = 0;
            long bytes = 0;
            long maxDuration = 0;

            for (PathStatistics statistics : pathStatistics.values()) {
                if (statistics.requests()
                        != statistics.successful() + statistics.errors()) {
                    throw new AssertionError(
                            "requests != successful + errors: " + statistics
                    );
                }
                if (statistics.requests() > 0
                        && statistics.maxDurationMillis()
                        > statistics.totalDurationMillis()) {
                    throw new AssertionError(
                            "maxDuration > totalDuration: " + statistics
                    );
                }
                requests += statistics.requests();
                successful += statistics.successful();
                errors += statistics.errors();
                bytes += statistics.responseBytes();
                maxDuration = Math.max(
                        maxDuration,
                        statistics.maxDurationMillis()
                );
            }

            if (report.totalRequests() != requests
                    || report.successfulRequests() != successful
                    || report.errorRequests() != errors
                    || report.responseBytes() != bytes
                    || report.maxDurationMillis() != maxDuration) {
                throw new AssertionError(
                        "Report does not match per-path statistics"
                );
            }
            if (validRecords + corruptedRecords != readLines) {
                throw new AssertionError(
                        "validRecords + corruptedRecords != readLines"
                );
            }
            if (processedFiles > discoveredFiles) {
                throw new AssertionError(
                        "processedFiles > discoveredFiles"
                );
            }
            if (maxActiveFiles > semaphoreLimit) {
                throw new AssertionError(
                        "maxActiveFiles > semaphoreLimit: "
                                + maxActiveFiles + " > " + semaphoreLimit
                );
            }
            if (activeFilesAfter != 0) {
                throw new AssertionError(
                        "activeFilesAfter != 0: " + activeFilesAfter
                );
            }
        }
    }

    public static final class AnalysisCounters {
        private final AtomicLong processedFiles = new AtomicLong();
        private final AtomicLong readLines = new AtomicLong();
        private final AtomicLong validRecords = new AtomicLong();
        private final AtomicLong corruptedRecords = new AtomicLong();
        private final AtomicLong readErrors = new AtomicLong();
        private final AtomicInteger activeFiles = new AtomicInteger();
        private final AtomicInteger maxActiveFiles = new AtomicInteger();

        void fileStarted() {
            int active = activeFiles.incrementAndGet();
            int observed;
            do {
                observed = maxActiveFiles.get();
                if (active <= observed) {
                    return;
                }
            } while (!maxActiveFiles.compareAndSet(observed, active));
        }

        void fileFinished() {
            activeFiles.decrementAndGet();
        }

        void fileTaskFinished() {
            processedFiles.incrementAndGet();
        }

        long processedFiles() {
            return processedFiles.get();
        }

        long readLines() {
            return readLines.get();
        }

        long validRecords() {
            return validRecords.get();
        }

        long corruptedRecords() {
            return corruptedRecords.get();
        }

        long readErrors() {
            return readErrors.get();
        }

        int activeFiles() {
            return activeFiles.get();
        }

        int maxActiveFiles() {
            return maxActiveFiles.get();
        }
    }

    public interface PathAccumulator {
        void add(LogEntry entry);

        Map<String, PathStatistics> snapshot();
    }

    private static final class MutablePathStatistics {
        private long requests;
        private long successful;
        private long errors;
        private long responseBytes;
        private long totalDurationMillis;
        private long maxDurationMillis;

        synchronized void add(LogEntry entry) {
            requests++;
            if (entry.status() >= 200 && entry.status() <= 399) {
                successful++;
            } else {
                errors++;
            }
            responseBytes += entry.responseBytes();
            totalDurationMillis += entry.durationMillis();
            if (entry.durationMillis() > maxDurationMillis) {
                maxDurationMillis = entry.durationMillis();
            }
        }

        synchronized PathStatistics snapshot() {
            return new PathStatistics(
                    requests,
                    successful,
                    errors,
                    responseBytes,
                    totalDurationMillis,
                    maxDurationMillis
            );
        }
    }

    public static final class GlobalLockAccumulator implements PathAccumulator {
        private final Map<String, MutablePathStatistics> byPath =
                new HashMap<>();

        @Override
        public synchronized void add(LogEntry entry) {
            MutablePathStatistics statistics = byPath.computeIfAbsent(
                    entry.path(),
                    ignored -> new MutablePathStatistics()
            );
            statistics.add(entry);
        }

        @Override
        public synchronized Map<String, PathStatistics> snapshot() {
            Map<String, PathStatistics> result = new TreeMap<>();
            for (Map.Entry<String, MutablePathStatistics> entry
                    : byPath.entrySet()) {
                result.put(entry.getKey(), entry.getValue().snapshot());
            }
            return result;
        }
    }

    public static final class PerPathAccumulator implements PathAccumulator {
        private final ConcurrentHashMap<String, MutablePathStatistics> byPath =
                new ConcurrentHashMap<>();

        @Override
        public void add(LogEntry entry) {
            MutablePathStatistics statistics = byPath.computeIfAbsent(
                    entry.path(),
                    ignored -> new MutablePathStatistics()
            );
            statistics.add(entry);
        }

        @Override
        public Map<String, PathStatistics> snapshot() {
            Map<String, PathStatistics> result = new TreeMap<>();
            byPath.forEach(
                    (path, statistics) ->
                            result.put(path, statistics.snapshot())
            );
            return result;
        }
    }

    public static LogEntry parseLine(String line) {
        if (line == null) {
            throw new LineParseException("Line is null");
        }

        String trimmed = line.trim();
        if (trimmed.isEmpty()) {
            throw new LineParseException("Empty log line");
        }

        String[] fields = trimmed.split("\\s+");
        if (fields.length != 5) {
            throw new LineParseException(
                    "Expected 5 fields but found " + fields.length
                            + " in line: \"" + trimmed + "\""
            );
        }

        int status;
        try {
            status = Integer.parseInt(fields[2]);
        } catch (NumberFormatException exception) {
            throw new LineParseException(
                    "Invalid status: \"" + fields[2] + "\"",
                    exception
            );
        }

        long responseBytes;
        try {
            responseBytes = Long.parseLong(fields[3]);
        } catch (NumberFormatException exception) {
            throw new LineParseException(
                    "Invalid response bytes: \"" + fields[3] + "\"",
                    exception
            );
        }

        long durationMillis;
        try {
            durationMillis = Long.parseLong(fields[4]);
        } catch (NumberFormatException exception) {
            throw new LineParseException(
                    "Invalid duration: \"" + fields[4] + "\"",
                    exception
            );
        }

        if (status < 200 || status > 599) {
            throw new LineParseException(
                    "Status must be in range 200..599: " + status
            );
        }
        if (responseBytes < 0) {
            throw new LineParseException(
                    "Response bytes must be non-negative: " + responseBytes
            );
        }
        if (durationMillis < 0) {
            throw new LineParseException(
                    "Duration must be non-negative: " + durationMillis
            );
        }

        return new LogEntry(
                fields[0],
                fields[1],
                status,
                responseBytes,
                durationMillis
        );
    }

    public static final class LogAnalyzer {
        private static final int MAX_DIAGNOSTICS = 25;

        private final Path directory;
        private final AnalysisOptions options;
        private final AnalysisCounters counters = new AnalysisCounters();
        private final PathAccumulator accumulator;
        private final Semaphore fileSemaphore;
        private final List<Path> failedFiles = new ArrayList<>();
        private final List<String> diagnostics = new ArrayList<>();

        private volatile boolean stopRequested;

        public LogAnalyzer(Path directory, AnalysisOptions options) {
            this.directory = Objects.requireNonNull(
                    directory,
                    "directory"
            ).toAbsolutePath().normalize();
            this.options = Objects.requireNonNull(options, "options");
            this.accumulator = switch (options.strategy()) {
                case GLOBAL_LOCK -> new GlobalLockAccumulator();
                case PER_PATH_LOCK -> new PerPathAccumulator();
            };
            this.fileSemaphore = new Semaphore(options.semaphoreLimit());
        }

        public void requestStop() {
            stopRequested = true;
        }

        public boolean isStopRequested() {
            return stopRequested;
        }

        public AnalysisResult analyze() throws IOException {
            List<Path> files = listLogFiles(directory);
            if (files.isEmpty()) {
                return buildResult(files);
            }

            AtomicInteger workerIds = new AtomicInteger();
            ExecutorService executor = Executors.newFixedThreadPool(
                    Math.min(options.workerThreads(), files.size()),
                    runnable -> {
                        Thread thread = new Thread(
                                runnable,
                                "log-worker-" + workerIds.incrementAndGet()
                        );
                        thread.setDaemon(false);
                        return thread;
                    }
            );

            CountDownLatch latch = new CountDownLatch(files.size());
            boolean interrupted = false;

            try {
                for (Path file : files) {
                    try {
                        executor.execute(
                                () -> processFileTask(file, latch)
                        );
                    } catch (RuntimeException exception) {
                        counters.readErrors.incrementAndGet();
                        recordFailure(file, exception);
                        counters.fileTaskFinished();
                        latch.countDown();
                    }
                }

                try {
                    latch.await();
                } catch (InterruptedException exception) {
                    interrupted = true;
                    requestStop();
                }
            } finally {
                executor.shutdown();
                try {
                    if (!executor.awaitTermination(1, TimeUnit.MINUTES)) {
                        executor.shutdownNow();
                        executor.awaitTermination(1, TimeUnit.MINUTES);
                    }
                } catch (InterruptedException exception) {
                    interrupted = true;
                    requestStop();
                    executor.shutdownNow();
                }
            }

            AnalysisResult result = buildResult(files);
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            return result;
        }

        public AnalysisResult analyzeSequential() throws IOException {
            List<Path> files = listLogFiles(directory);

            for (Path file : files) {
                if (stopRequested) {
                    break;
                }
                counters.fileStarted();
                try {
                    processFile(file);
                } catch (RuntimeException exception) {
                    counters.readErrors.incrementAndGet();
                    recordFailure(file, exception);
                } finally {
                    counters.fileFinished();
                    counters.fileTaskFinished();
                }
            }

            return buildResult(files);
        }

        private void processFileTask(Path file, CountDownLatch latch) {
            try {
                processFileWithPermit(file);
            } catch (RuntimeException exception) {
                counters.readErrors.incrementAndGet();
                recordFailure(file, exception);
            } finally {
                counters.fileTaskFinished();
                latch.countDown();
            }
        }

        private void processFileWithPermit(Path file) {
            if (stopRequested) {
                return;
            }

            try {
                fileSemaphore.acquire();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                requestStop();
                return;
            }

            counters.fileStarted();
            try {
                processFile(file);
            } catch (RuntimeException exception) {
                counters.readErrors.incrementAndGet();
                recordFailure(file, exception);
            } finally {
                counters.fileFinished();
                fileSemaphore.release();
            }
        }

        private void processFile(Path file) {
            long lineNumber = 0;
            Iterator<String> iterator = LogFileLines.iterator(file);

            while (iterator.hasNext()) {
                if (stopRequested) {
                    break;
                }

                String line = iterator.next();
                lineNumber++;
                counters.readLines.incrementAndGet();

                try {
                    LogEntry entry = parseLine(line);
                    accumulator.add(entry);
                    counters.validRecords.incrementAndGet();
                } catch (LineParseException exception) {
                    counters.corruptedRecords.incrementAndGet();
                    diagnose(file, lineNumber, exception);
                }
            }
        }

        private void diagnose(
                Path file,
                long lineNumber,
                LineParseException exception
        ) {
            String message = file.getFileName()
                    + ":" + lineNumber
                    + ": " + exception.getMessage();
            synchronized (diagnostics) {
                if (diagnostics.size() < MAX_DIAGNOSTICS) {
                    diagnostics.add(message);
                }
            }
        }

        private void recordFailure(Path file, Throwable throwable) {
            synchronized (failedFiles) {
                failedFiles.add(file);
            }
            String message = file.getFileName()
                    + ": " + throwable.getClass().getSimpleName()
                    + ": " + throwable.getMessage();
            synchronized (diagnostics) {
                if (diagnostics.size() < MAX_DIAGNOSTICS) {
                    diagnostics.add(message);
                }
            }
        }

        private AnalysisResult buildResult(List<Path> discoveredFiles) {
            Map<String, PathStatistics> pathStatistics =
                    accumulator.snapshot();
            Report report = aggregate(pathStatistics);

            List<Path> failed;
            synchronized (failedFiles) {
                failed = List.copyOf(failedFiles);
            }

            List<String> messages;
            synchronized (diagnostics) {
                messages = List.copyOf(diagnostics);
            }

            return new AnalysisResult(
                    report,
                    pathStatistics,
                    failed,
                    messages,
                    stopRequested,
                    discoveredFiles.size(),
                    counters.processedFiles(),
                    counters.readLines(),
                    counters.validRecords(),
                    counters.corruptedRecords(),
                    counters.readErrors(),
                    counters.maxActiveFiles(),
                    counters.activeFiles()
            );
        }
    }

    private static Report aggregate(
            Map<String, PathStatistics> pathStatistics
    ) {
        long totalRequests = 0;
        long successful = 0;
        long errors = 0;
        long responseBytes = 0;
        long maxDuration = 0;

        for (PathStatistics statistics : pathStatistics.values()) {
            totalRequests += statistics.requests();
            successful += statistics.successful();
            errors += statistics.errors();
            responseBytes += statistics.responseBytes();
            maxDuration = Math.max(
                    maxDuration,
                    statistics.maxDurationMillis()
            );
        }

        return new Report(
                totalRequests,
                successful,
                errors,
                responseBytes,
                maxDuration
        );
    }

    public static AnalysisResult analyzeSequential(Path directory)
            throws IOException {
        return new LogAnalyzer(
                directory,
                new AnalysisOptions(
                        1,
                        1,
                        StatisticsStrategy.PER_PATH_LOCK
                )
        ).analyzeSequential();
    }

    private static List<Path> listLogFiles(Path directory) throws IOException {
        if (!Files.isDirectory(directory)) {
            throw new IOException("Not a directory: " + directory);
        }
        try (Stream<Path> paths = Files.list(directory)) {
            return paths
                    .filter(Files::isRegularFile)
                    .sorted()
                    .toList();
        }
    }

    /**
     * Возвращает отдельный итератор для чтения строк одного файла.
     *
     * ВАЖНО: Iterator<String> потоконебезопасен. Один экземпляр нельзя
     * одновременно читать из нескольких потоков. Для каждого потока нужен
     * отдельный вызов LogFileLines.iterator(path).
     */
    public static final class LogFileLines {
        private LogFileLines() {}

        public static Iterator<String> iterator(Path path) {
            try {
                BufferedReader reader = Files.newBufferedReader(
                        path,
                        StandardCharsets.UTF_8
                );

                return new Iterator<>() {
                    private String nextLine = readNext();
                    private boolean closed;

                    private String readNext() {
                        try {
                            String line = reader.readLine();
                            if (line == null) {
                                close();
                            }
                            return line;
                        } catch (IOException exception) {
                            close();
                            throw new RuntimeException(
                                    "Cannot read " + path,
                                    exception
                            );
                        }
                    }

                    private void close() {
                        if (closed) {
                            return;
                        }
                        closed = true;
                        try {
                            reader.close();
                        } catch (IOException exception) {
                            throw new RuntimeException(
                                    "Cannot close " + path,
                                    exception
                            );
                        }
                    }

                    @Override
                    public boolean hasNext() {
                        return nextLine != null;
                    }

                    @Override
                    public String next() {
                        if (nextLine == null) {
                            throw new NoSuchElementException();
                        }
                        String result = nextLine;
                        nextLine = readNext();
                        return result;
                    }
                };
            } catch (IOException exception) {
                throw new RuntimeException(
                        "Cannot open " + path,
                        exception
                );
            }
        }
    }

    /** Генерирует реальные текстовые файлы с детерминированными данными. */
    public static final class GenerateLogs {
        private static final String[] METHODS = {
                "GET", "POST", "PUT", "DELETE"
        };
        private static final String[] PATHS = {
                "/", "/index.html", "/login", "/api/users",
                "/api/orders", "/api/products", "/search", "/health"
        };
        private static final int[] STATUSES = {
                200, 200, 200, 201, 204,
                301, 400, 401, 404, 500
        };

        private GenerateLogs() {}

        public static void generate(
                Path outputDirectory,
                int fileCount,
                int linesPerFile
        ) throws IOException {
            if (fileCount < 0 || linesPerFile < 0) {
                throw new IllegalArgumentException(
                        "Counts must be non-negative"
                );
            }

            Files.createDirectories(outputDirectory);
            Random random = new Random(42);

            for (int fileId = 0; fileId < fileCount; fileId++) {
                Path file = outputDirectory.resolve(
                        "access-%03d.log".formatted(fileId)
                );

                try (BufferedWriter writer = Files.newBufferedWriter(
                        file,
                        StandardCharsets.UTF_8
                )) {
                    for (int line = 0; line < linesPerFile; line++) {
                        String method =
                                METHODS[random.nextInt(METHODS.length)];
                        String path =
                                PATHS[random.nextInt(PATHS.length)];
                        int status =
                                STATUSES[random.nextInt(STATUSES.length)];
                        long responseBytes =
                                100L + random.nextInt(100_000);
                        long durationMillis =
                                1L + random.nextInt(500);

                        writer.write(
                                "%s %s %d %d %d%n".formatted(
                                        method,
                                        path,
                                        status,
                                        responseBytes,
                                        durationMillis
                                )
                        );
                    }
                }
            }
        }
    }

    /** Проверяет генератор и чтение строк без участия студенческого анализатора. */
    private static void selfCheck() throws IOException {
        Path directory = Files.createTempDirectory("log-assignment-");
        GenerateLogs.generate(directory, 3, 7);

        int files = 0;
        int lines = 0;

        try (var paths = Files.list(directory)) {
            for (Path path : paths.toList()) {
                files++;
                Iterator<String> iterator = LogFileLines.iterator(path);

                while (iterator.hasNext()) {
                    String line = iterator.next();
                    String[] fields = line.trim().split("\\s+");
                    if (fields.length != 5) {
                        throw new AssertionError(
                                "Unexpected line: " + line
                        );
                    }
                    Integer.parseInt(fields[2]);
                    Long.parseLong(fields[3]);
                    Long.parseLong(fields[4]);
                    lines++;
                }
            }
        }

        if (files != 3 || lines != 21) {
            throw new AssertionError(
                    "Expected 3 files and 21 lines, got "
                            + files + " files and " + lines + " lines"
            );
        }

        System.out.println(
                "OK: generated " + files
                        + " files and read " + lines + " lines"
        );

        selfCheckAnalysis();
    }

    private static void selfCheckAnalysis() throws IOException {
        Path directory = Files.createTempDirectory("log-analysis-");
        GenerateLogs.generate(directory, 3, 7);

        AnalysisResult sequential = new LogAnalyzer(
                directory,
                new AnalysisOptions(
                        1,
                        1,
                        StatisticsStrategy.PER_PATH_LOCK
                )
        ).analyzeSequential();

        AnalysisResult parallelPerPath = new LogAnalyzer(
                directory,
                new AnalysisOptions(
                        4,
                        2,
                        StatisticsStrategy.PER_PATH_LOCK
                )
        ).analyze();

        AnalysisResult parallelGlobal = new LogAnalyzer(
                directory,
                new AnalysisOptions(
                        4,
                        2,
                        StatisticsStrategy.GLOBAL_LOCK
                )
        ).analyze();

        if (sequential.report().totalRequests() != 21) {
            throw new AssertionError(
                    "Expected 21 requests, got "
                            + sequential.report().totalRequests()
            );
        }
        if (!sequential.report().equals(parallelPerPath.report())
                || !sequential.pathStatistics().equals(
                        parallelPerPath.pathStatistics()
                )) {
            throw new AssertionError(
                    "Sequential and per-path parallel reports differ"
            );
        }
        if (!sequential.report().equals(parallelGlobal.report())
                || !sequential.pathStatistics().equals(
                        parallelGlobal.pathStatistics()
                )) {
            throw new AssertionError(
                    "Sequential and global-lock parallel reports differ"
            );
        }

        sequential.verifyInvariants(1);
        parallelPerPath.verifyInvariants(2);
        parallelGlobal.verifyInvariants(2);

        Path firstFile = listLogFiles(directory).get(0);
        Files.writeString(
                firstFile,
                "broken line without fields" + System.lineSeparator(),
                StandardCharsets.UTF_8,
                StandardOpenOption.APPEND
        );

        Path brokenFile = directory.resolve("access-broken.log");
        Files.write(
                brokenFile,
                new byte[]{(byte) 0xC3, (byte) 0x28, (byte) '\n'}
        );

        AnalysisResult damaged = new LogAnalyzer(
                directory,
                new AnalysisOptions(
                        4,
                        2,
                        StatisticsStrategy.PER_PATH_LOCK
                )
        ).analyze();

        if (damaged.corruptedRecords() != 1) {
            throw new AssertionError(
                    "Expected 1 corrupted record, got "
                            + damaged.corruptedRecords()
            );
        }
        if (damaged.failedFiles().isEmpty()) {
            throw new AssertionError(
                    "Expected one failed file, got none"
            );
        }
        if (!damaged.report().equals(sequential.report())) {
            throw new AssertionError(
                    "Damaged data changed valid statistics"
            );
        }
        damaged.verifyInvariants(2);

        System.out.println(
                "OK: parser, sequential/parallel reports and damaged data"
        );
        System.out.println(
                "    corruptedRecords=" + damaged.corruptedRecords()
                        + ", failedFiles=" + damaged.failedFiles().size()
                        + ", readErrors=" + damaged.readErrors()
        );
    }

    private static void printResult(
            String title,
            AnalysisResult result,
            int semaphoreLimit,
            long elapsedNanos
    ) {
        result.verifyInvariants(semaphoreLimit);

        Report report = result.report();
        System.out.println(title);
        System.out.printf(
                Locale.ROOT,
                "  time=%.3f ms, files=%d/%d, failed=%d, stoppedEarly=%s%n",
                elapsedNanos / 1_000_000.0,
                result.processedFiles(),
                result.discoveredFiles(),
                result.failedFiles().size(),
                result.stoppedEarly()
        );
        System.out.printf(
                Locale.ROOT,
                "  lines: read=%d, valid=%d, corrupted=%d, readErrors=%d%n",
                result.readLines(),
                result.validRecords(),
                result.corruptedRecords(),
                result.readErrors()
        );
        System.out.printf(
                Locale.ROOT,
                "  activeFiles: max=%d, after=%d (limit=%d)%n",
                result.maxActiveFiles(),
                result.activeFilesAfter(),
                semaphoreLimit
        );
        System.out.printf(
                Locale.ROOT,
                "  report: requests=%d, successful=%d, errors=%d, "
                        + "bytes=%d, maxDuration=%d ms%n",
                report.totalRequests(),
                report.successfulRequests(),
                report.errorRequests(),
                report.responseBytes(),
                report.maxDurationMillis()
        );

        for (Map.Entry<String, PathStatistics> entry
                : result.pathStatistics().entrySet()) {
            PathStatistics statistics = entry.getValue();
            System.out.printf(
                    Locale.ROOT,
                    "    %-16s requests=%d ok=%d err=%d bytes=%d "
                            + "total=%d max=%d%n",
                    entry.getKey(),
                    statistics.requests(),
                    statistics.successful(),
                    statistics.errors(),
                    statistics.responseBytes(),
                    statistics.totalDurationMillis(),
                    statistics.maxDurationMillis()
            );
        }

        if (!result.failedFiles().isEmpty()) {
            System.out.println("  FAILED FILES:");
            for (Path file : result.failedFiles()) {
                System.out.println("    " + file);
            }
        }
        if (!result.diagnostics().isEmpty()) {
            System.out.println("  diagnostics:");
            for (String message : result.diagnostics()) {
                System.out.println("    " + message);
            }
        }
    }

    private record ExperimentRun(
            String label,
            int workers,
            int permits,
            StatisticsStrategy strategy
    ) {}

    private static void runExperiments(
            Path directory,
            int fileCount,
            int linesPerFile
    ) throws IOException {
        GenerateLogs.generate(directory, fileCount, linesPerFile);
        System.out.println(
                "Generated " + fileCount + " files x " + linesPerFile
                        + " lines in " + directory
        );

        long started = System.nanoTime();
        AnalysisResult reference = analyzeSequential(directory);
        long sequentialNanos = System.nanoTime() - started;
        printResult(
                "Sequential reference (1 thread)",
                reference,
                1,
                sequentialNanos
        );

        List<ExperimentRun> runs = List.of(
                new ExperimentRun(
                        "1 worker, 4 permits, per-path",
                        1,
                        4,
                        StatisticsStrategy.PER_PATH_LOCK
                ),
                new ExperimentRun(
                        "4 workers, 4 permits, per-path",
                        4,
                        4,
                        StatisticsStrategy.PER_PATH_LOCK
                ),
                new ExperimentRun(
                        "8 workers, 4 permits, per-path",
                        8,
                        4,
                        StatisticsStrategy.PER_PATH_LOCK
                ),
                new ExperimentRun(
                        "4 workers, 1 permit, per-path",
                        4,
                        1,
                        StatisticsStrategy.PER_PATH_LOCK
                ),
                new ExperimentRun(
                        "4 workers, 4 permits, global lock",
                        4,
                        4,
                        StatisticsStrategy.GLOBAL_LOCK
                )
        );

        for (ExperimentRun run : runs) {
            LogAnalyzer analyzer = new LogAnalyzer(
                    directory,
                    new AnalysisOptions(
                            run.workers(),
                            run.permits(),
                            run.strategy()
                    )
            );
            long runStarted = System.nanoTime();
            AnalysisResult result = analyzer.analyze();
            long elapsed = System.nanoTime() - runStarted;

            boolean matches = reference.report().equals(result.report())
                    && reference.pathStatistics().equals(
                            result.pathStatistics()
                    );
            printResult(
                    run.label() + " [matches reference=" + matches + "]",
                    result,
                    run.permits(),
                    elapsed
            );
            if (!matches) {
                throw new AssertionError(
                        "Report mismatch for " + run.label()
                );
            }
        }

        runDamageExperiment(
                directory,
                reference,
                fileCount,
                linesPerFile
        );
    }

    private static void runDamageExperiment(
            Path cleanDirectory,
            AnalysisResult reference,
            int fileCount,
            int linesPerFile
    ) throws IOException {
        Path damagedDirectory = cleanDirectory.resolveSibling(
                cleanDirectory.getFileName() + "-damaged"
        );
        GenerateLogs.generate(damagedDirectory, fileCount, linesPerFile);

        List<Path> files = listLogFiles(damagedDirectory);
        if (files.isEmpty()) {
            throw new AssertionError("No files generated for damage test");
        }

        Files.writeString(
                files.get(0),
                "BROKEN LINE" + System.lineSeparator(),
                StandardCharsets.UTF_8,
                StandardOpenOption.APPEND
        );
        Files.write(
                damagedDirectory.resolve("access-broken.log"),
                new byte[]{(byte) 0xC3, (byte) 0x28, (byte) '\n'}
        );

        LogAnalyzer analyzer = new LogAnalyzer(
                damagedDirectory,
                new AnalysisOptions(
                        4,
                        4,
                        StatisticsStrategy.PER_PATH_LOCK
                )
        );
        AnalysisResult damaged = analyzer.analyze();
        printResult(
                "Damaged data (1 broken line + 1 broken file)",
                damaged,
                4,
                0L
        );

        boolean validStatisticsSurvived = reference.report().equals(
                damaged.report()
        ) && reference.pathStatistics().equals(
                damaged.pathStatistics()
        );
        System.out.println(
                "  valid statistics preserved=" + validStatisticsSurvived
                        + ", corruptedRecords=" + damaged.corruptedRecords()
                        + ", failedFiles=" + damaged.failedFiles().size()
        );

        if (!validStatisticsSurvived
                || damaged.corruptedRecords() != 1
                || damaged.failedFiles().isEmpty()) {
            throw new AssertionError(
                    "Damage isolation experiment failed"
            );
        }
    }

    private static String argument(String[] args, int index, String fallback) {
        return args.length > index ? args[index] : fallback;
    }

    private static int intArgument(String[] args, int index, int fallback) {
        return args.length > index
                ? Integer.parseInt(args[index])
                : fallback;
    }

    private static long longArgument(String[] args, int index, long fallback) {
        return args.length > index
                ? Long.parseLong(args[index])
                : fallback;
    }

    private static StatisticsStrategy strategyArgument(String value) {
        return switch (value.toLowerCase()) {
            case "global", "global_lock", "global-lock" ->
                    StatisticsStrategy.GLOBAL_LOCK;
            case "per_path", "per-path", "perpath" ->
                    StatisticsStrategy.PER_PATH_LOCK;
            default -> throw new IllegalArgumentException(
                    "Unknown strategy: " + value
                            + " (expected global or per_path)"
            );
        };
    }

    private static void printUsage() {
        System.out.println(
                "Usage: java LogAnalysisAssignment "
                        + "generate <directory> <files> <lines>"
        );
        System.out.println(
                "       java LogAnalysisAssignment check"
        );
        System.out.println(
                "       java LogAnalysisAssignment analyze <directory> "
                        + "[workers] [permits] [global|per_path] [stopAfterMillis]"
        );
        System.out.println(
                "       java LogAnalysisAssignment experiment <directory> "
                        + "<files> <lines>"
        );
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("generate")) {
            Path directory = Path.of(
                    args.length > 1 ? args[1] : "logs"
            );
            int fileCount = args.length > 2
                    ? Integer.parseInt(args[2])
                    : 20;
            int linesPerFile = args.length > 3
                    ? Integer.parseInt(args[3])
                    : 1_000;

            GenerateLogs.generate(
                    directory,
                    fileCount,
                    linesPerFile
            );

            System.out.println(
                    "Generated " + fileCount
                            + " files in " + directory
            );
            return;
        }

        if (args.length > 0 && args[0].equals("check")) {
            selfCheck();
            return;
        }

        if (args.length > 0 && args[0].equals("analyze")) {
            Path directory = Path.of(argument(args, 1, "logs"));
            int workers = intArgument(args, 2, 4);
            int permits = intArgument(args, 3, 4);
            StatisticsStrategy strategy = strategyArgument(
                    argument(args, 4, "per_path")
            );
            long stopAfterMillis = longArgument(args, 5, 0L);

            LogAnalyzer analyzer = new LogAnalyzer(
                    directory,
                    new AnalysisOptions(workers, permits, strategy)
            );

            if (stopAfterMillis > 0) {
                Thread stopper = new Thread(() -> {
                    try {
                        Thread.sleep(stopAfterMillis);
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    analyzer.requestStop();
                }, "stop-requester");
                stopper.setDaemon(true);
                stopper.start();
            }

            long started = System.nanoTime();
            AnalysisResult result = analyzer.analyze();
            long elapsed = System.nanoTime() - started;

            printResult(
                    "Parallel analysis",
                    result,
                    permits,
                    elapsed
            );
            if (!result.isComplete()) {
                System.out.println(
                        "WARNING: partial report (stoppedEarly="
                                + result.stoppedEarly()
                                + ", failedFiles="
                                + result.failedFiles().size()
                                + ", corruptedRecords="
                                + result.corruptedRecords() + ")"
                );
            }
            return;
        }

        if (args.length > 0 && args[0].equals("experiment")) {
            Path directory = Path.of(argument(args, 1, "logs-experiment"));
            int fileCount = intArgument(args, 2, 20);
            int linesPerFile = intArgument(args, 3, 1_000);
            runExperiments(directory, fileCount, linesPerFile);
            return;
        }

        printUsage();
    }
}
