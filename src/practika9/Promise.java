package practika9;
public final class Promise<T> {

    private T result;
    private volatile boolean completed = false;

    public synchronized boolean complete(T data) {
        if (completed) return false;

        result = data;
        completed = true;
        notifyAll();

        return true;
    }

    public T get() throws InterruptedException {
        if (!completed) {
            synchronized (this) {
                while (!completed) {
                    wait();
                }
            }
        }
        return result;
    }

    public boolean isReady() {
        return completed;
    }

    public Future<T> toFuture() {
        return new Future<>(this);
    }
}