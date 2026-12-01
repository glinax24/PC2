package practika7;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
public class Semaphore {
    private final AtomicInteger counter;
    private final ConcurrentLinkedQueue<Thread> queue = new ConcurrentLinkedQueue<>();

    public Semaphore(int count) {
        counter = new AtomicInteger(count);
    }

    public void acquire() {
        Thread thread = Thread.currentThread();
        boolean interrupted = false;
        queue.offer(thread);

        while (queue.peek() != thread || !takePermit()) {
            LockSupport.park(this);
            if (Thread.interrupted()) {
                interrupted = true;
            }
        }

        queue.poll();
        LockSupport.unpark(queue.peek());
        if (interrupted) {
            thread.interrupt();
        }
    }

    private boolean takePermit() {
        while (true) {
            int value = counter.get();
            if (value == 0) {
                return false;
            }
            if (counter.compareAndSet(value, value - 1)) {
                return true;
            }
        }
    }

    public void release() {
        counter.incrementAndGet();
        LockSupport.unpark(queue.peek());
    }


}
