package practika9;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;

public final class Future<T> {

    private final Promise<T> source;

    public Future(Promise<T> source) {
        this.source = source;
    }

    public Future() {
        this(new Promise<>());
    }

    public T await() throws InterruptedException {
        return source.get();
    }

    public boolean isComplete() {
        return source.isReady();
    }

    public Future<T> apply(Supplier<T> task, ExecutorService executor) {
        executor.execute(() -> {
            source.complete(task.get());
        });

        return this;
    }
}