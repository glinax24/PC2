package practika3;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class Mandelbrot {

    static final double RE_MIN = -2.5, RE_MAX = 1.0;
    static final double IM_MIN = -1.2, IM_MAX = 1.2;

    static int iterations(double cRe, double cIm, int maxIter) {
        double zRe = 0, zIm = 0;
        int i = 0;
        while (i < maxIter && zRe * zRe + zIm * zIm <= 4.0) {
            double t = zRe * zRe - zIm * zIm + cRe;
            zIm = 2 * zRe * zIm + cIm;
            zRe = t;
            i++;
        }
        return i;
    }

    static void computeRow(int y, int width, int height, int maxIter, int[] iters) {
        double cIm = IM_MAX - (IM_MAX - IM_MIN) * y / (height - 1);
        int offset = y * width;
        for (int x = 0; x < width; x++) {
            double cRe = RE_MIN + (RE_MAX - RE_MIN) * x / (width - 1);
            iters[offset + x] = iterations(cRe, cIm, maxIter);
        }
    }

    static int[] computeParallel(int width, int height, int maxIter, int threads) {
        int[] iters = new int[width * height];
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>(height);
            for (int y = 0; y < height; y++) {
                final int row = y;
                futures.add(pool.submit(() -> computeRow(row, width, height, maxIter, iters)));
            }
            for (Future<?> f : futures)
                f.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } catch (ExecutionException e) {
            throw new RuntimeException(e.getCause());
        } finally {
            pool.shutdown();
        }
        return iters;
    }

    static int[] computeSequential(int width, int height, int maxIter) {
        int[] iters = new int[width * height];
        for (int y = 0; y < height; y++)
            computeRow(y, width, height, maxIter, iters);
        return iters;
    }

    static long count(int[] iters, int maxIter) {
        long c = 0;
        for (int n : iters) if (n >= maxIter) c++;
        return c;
    }

    public static void main(String[] args) {
        int width = args.length > 0 ? Integer.parseInt(args[0]) : 1400;
        int height = args.length > 1 ? Integer.parseInt(args[1]) : 800;
        int maxIter = args.length > 2 ? Integer.parseInt(args[2]) : 1000;
        int cores = Runtime.getRuntime().availableProcessors();
        int threads = args.length > 3 ? Integer.parseInt(args[3]) : cores;

        System.out.printf("%dx%d, maxIter=%d, cores=%d%n", width, height, maxIter, cores);

        computeParallel(200, 120, maxIter, threads);

        long t0 = System.nanoTime();
        int[] seq = computeSequential(width, height, maxIter);
        long tSeq = System.nanoTime() - t0;

        t0 = System.nanoTime();
        int[] par = computeParallel(width, height, maxIter, threads);
        long tPar = System.nanoTime() - t0;

        System.out.printf("Последовательно: %.1f ms%n", tSeq / 1e6);
        System.out.printf("Параллельно (%d потоков): %.1f ms, speedup x%.2f%n", threads, tPar / 1e6, (double) tSeq / tPar);
        System.out.println("Результат одинаковый: " + java.util.Arrays.equals(seq, par));
        long inside = count(par, maxIter);
        System.out.printf("Пикселей в наборе: %d of %d (%.2f%%)%n", inside, par.length, 100.0 * inside / par.length);
    }
}