import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import io.github.elimelt.pmqueue.MessageQueue;
import io.github.elimelt.pmqueue.QueueConfig;
import io.github.elimelt.pmqueue.core.PersistentMessageQueue;
import io.github.elimelt.pmqueue.message.Message;

/**
 * The Java side of the benchmark: the same scenarios, arguments and output as
 * src/main.rs, run against the Java implementation that pmqueue replaces.
 *
 * <p>
 * Everything runs on throwaway queues first until the JIT has settled.
 */
public final class PmqueueBench {
  /** The queue's own default: offers are written and synced 64 at a time. */
  private static final int DEFAULT_BATCH = 64;
  private static final int HEADER = QueueConfig.QUEUE_HEADER_SIZE;
  /** Size and checksum, then the timestamp, type and length of the message. */
  private static final int BLOCK_HEADER = PersistentMessageQueue.BLOCK_HEADER_SIZE + 16;

  private final String scenario;
  private final int threads;
  private final byte[] base;

  private record Timing(int ops, long elapsedNs, long[] samples) {
  }

  /** Has to count every finished operation in {@code finished}. */
  private interface Work {
    void run(int thread, AtomicInteger finished) throws Exception;
  }

  private PmqueueBench(String scenario, int size, int threads) {
    this.scenario = scenario;
    this.threads = threads;
    this.base = payload(size);
  }

  public static void main(String[] args) throws Exception {
    Map<String, String> a = new HashMap<>();
    for (String arg : args) {
      int eq = arg.indexOf('=');
      a.put(arg.substring(0, eq), arg.substring(eq + 1));
    }
    int ops = Integer.parseInt(a.get("ops"));
    int size = Integer.parseInt(a.get("size"));
    int threads = Integer.parseInt(a.get("threads"));
    File file = new File(a.get("dir"), "bench.queue");
    PmqueueBench bench = new PmqueueBench(a.get("scenario"), size, threads);

    // Several rounds rather than one long one, so that the timed run enters
    // compiled methods and not loops that were replaced half way.
    int rounds = Integer.parseInt(a.get("warmup_rounds"));
    int warmupOps = Integer.parseInt(a.get("warmup_ops"));
    long deadline = System.nanoTime() + Long.parseLong(a.get("warmup_max_ms")) * 1_000_000;
    for (int i = 0; i < rounds && System.nanoTime() < deadline; i++) {
      bench.run(file, warmupOps, true);
      delete(file);
    }
    System.gc();

    Timing t = bench.run(file, ops, false);
    delete(file);

    StringBuilder json = new StringBuilder(String.format(Locale.ROOT,
        "{\"engine\":\"java\",\"scenario\":\"%s\",\"durability\":\"%s\",\"size\":%d,"
            + "\"threads\":%d,\"trial\":%s,\"ops\":%d,\"elapsed_ns\":%d,\"ops_per_sec\":%.1f",
        a.get("scenario"), a.get("durability"), size, threads, a.get("trial"), t.ops,
        t.elapsedNs, t.ops * 1e9 / t.elapsedNs));
    if (t.samples != null) {
      Arrays.sort(t.samples);
      int n = t.samples.length;
      json.append(String.format(Locale.ROOT, ",\"p50_us\":%.2f,\"p99_us\":%.2f,\"max_us\":%.2f",
          t.samples[(int) (n * 0.5)] / 1e3, t.samples[(int) (n * 0.99)] / 1e3,
          t.samples[n - 1] / 1e3));
    }
    System.out.println(json.append('}'));
  }

  private Timing run(File file, int ops, boolean warmup) throws Exception {
    return switch (scenario) {
      case "push1" -> push(file, ops, 1);
      case "push64" -> push(file, ops, DEFAULT_BATCH);
      case "pop1" -> pop(file, ops);
      case "roundtrip" -> roundtrip(file, ops);
      case "mt-push1" -> pushThreads(file, ops);
      case "mt-pop1" -> popThreads(file, ops);
      case "open5k" -> open(file, ops, 5_000);
      case "open200k" -> open(file, ops, warmup ? 5_000 : 200_000);
      default -> throw new IllegalArgumentException("unknown scenario " + scenario);
    };
  }

  /** Defaults, apart from how many offers go into one write and sync. */
  private static MessageQueue open(File file, int batch) throws IOException {
    return new PersistentMessageQueue(
        new QueueConfig.Builder().filePath(file.getPath()).batchThreshold(batch).build());
  }

  private static void offer(MessageQueue q, byte[] payload) throws IOException {
    if (!q.offer(new Message(payload, 1))) {
      throw new IllegalStateException("the queue file has reached its size limit");
    }
  }

  // ---- scenarios ----

  private Timing push(File file, int ops, int batch) throws Exception {
    byte[] p = base.clone();
    MessageQueue q = open(file, batch);
    long start = System.nanoTime();
    for (int i = 0; i < ops; i++) {
      stamp(p, i);
      offer(q, p);
    }
    if (batch > 1) {
      // Only now is the last batch sure to be on disk.
      q.close();
    }
    long end = System.nanoTime();
    if (batch == 1) {
      q.close();
    }
    checkFile(file, ops);
    return new Timing(ops, end - start, null);
  }

  private Timing pop(File file, int ops) throws Exception {
    prefill(file, ops);
    try (MessageQueue q = open(file, 1)) {
      long start = System.nanoTime();
      for (int i = 0; i < ops; i++) {
        check(q.poll(), i, i == 0 || i == ops - 1);
      }
      long end = System.nanoTime();
      checkThat(q.isEmpty(), "the queue is empty");
      return new Timing(ops, end - start, null);
    }
  }

  private Timing roundtrip(File file, int ops) throws Exception {
    byte[] p = base.clone();
    long[] samples = new long[ops];
    try (MessageQueue q = open(file, 1)) {
      long start = System.nanoTime();
      for (int i = 0; i < ops; i++) {
        stamp(p, i);
        long begin = System.nanoTime();
        offer(q, p);
        Message m = q.poll();
        samples[i] = System.nanoTime() - begin;
        check(m, i, i == 0 || i == ops - 1);
      }
      return new Timing(ops, System.nanoTime() - start, samples);
    }
  }

  private Timing pushThreads(File file, int ops) throws Exception {
    AtomicInteger left = new AtomicInteger(ops);
    int[] pushed = new int[threads];
    Timing timing;
    try (MessageQueue q = open(file, 1)) {
      timing = onThreads((t, finished) -> {
        byte[] p = base.clone();
        int i = 0;
        while (left.getAndDecrement() > 0) {
          stamp(p, ((long) t << 32) | i);
          offer(q, p);
          finished.incrementAndGet();
          i++;
        }
        pushed[t] = i;
      });
    }
    checkFile(file, pushed);
    return timing;
  }

  private Timing popThreads(File file, int ops) throws Exception {
    prefill(file, ops);
    AtomicLong count = new AtomicLong();
    AtomicLong sum = new AtomicLong();
    Timing timing;
    try (MessageQueue q = open(file, 1)) {
      timing = onThreads((t, finished) -> {
        long n = 0;
        long s = 0;
        long last = -1;
        for (Message m = q.poll(); m != null; m = q.poll()) {
          byte[] data = m.getData();
          long i = stampOf(data);
          checkThat(data.length == base.length && i > last, "messages come in order");
          last = i;
          s += i;
          finished.incrementAndGet();
          n++;
        }
        count.addAndGet(n);
        sum.addAndGet(s);
      });
    }
    checkThat(count.get() == ops, "every message came once");
    checkThat(sum.get() == (long) ops * (ops - 1) / 2, "the right ones");
    return timing;
  }

  private Timing open(File file, int ops, int messages) throws Exception {
    prefill(file, messages);
    long[] samples = new long[ops];
    long start = System.nanoTime();
    for (int i = 0; i < ops; i++) {
      long begin = System.nanoTime();
      boolean empty;
      try (MessageQueue q = open(file, DEFAULT_BATCH)) {
        empty = q.isEmpty();
      }
      samples[i] = System.nanoTime() - begin;
      checkThat(!empty, "the queue has messages");
    }
    return new Timing(ops, System.nanoTime() - start, samples);
  }

  // ---- helpers ----

  /** Fills the queue, with few syncs, and closes it. */
  private void prefill(File file, int count) throws IOException {
    byte[] p = base.clone();
    try (MessageQueue q = open(file, 1 << 20)) {
      for (int i = 0; i < count; i++) {
        stamp(p, i);
        offer(q, p);
      }
    }
  }

  /**
   * Runs {@code work} on every thread until it returns.
   *
   * <p>
   * The clock runs from when all threads are ready to when the first of them
   * finds nothing left to do. What others still have under way by then is not
   * counted, so a thread that is slow to notice the end costs nothing.
   */
  private Timing onThreads(Work work) throws Exception {
    AtomicReference<Throwable> failure = new AtomicReference<>();
    AtomicReference<Timing> timing = new AtomicReference<>();
    AtomicInteger finished = new AtomicInteger();
    AtomicLong start = new AtomicLong();
    CyclicBarrier barrier = new CyclicBarrier(threads, () -> start.set(System.nanoTime()));
    Thread[] workers = new Thread[threads];
    for (int t = 0; t < threads; t++) {
      int id = t;
      workers[t] = new Thread(() -> {
        try {
          barrier.await();
          work.run(id, finished);
          long end = System.nanoTime();
          timing.compareAndSet(null, new Timing(finished.get(), end - start.get(), null));
        } catch (Throwable e) {
          failure.compareAndSet(null, e);
        }
      });
      workers[t].start();
    }
    for (Thread w : workers) {
      w.join();
    }
    if (failure.get() != null) {
      throw new IllegalStateException("a thread failed", failure.get());
    }
    return timing.get();
  }

  private static void delete(File file) throws IOException {
    if (!file.delete()) {
      throw new IOException("cannot delete " + file);
    }
  }

  private static void checkThat(boolean ok, String what) {
    if (!ok) {
      throw new IllegalStateException("check failed: " + what);
    }
  }

  private void check(Message m, long i, boolean whole) {
    checkThat(m != null, "no message is missing");
    byte[] data = m.getData();
    checkThat(data.length == base.length && stampOf(data) == i
        && (!whole || sameBytes(data)), "payloads are right and in order");
  }

  private boolean sameBytes(byte[] data) {
    return Arrays.equals(data, 8, data.length, base, 8, base.length);
  }

  /**
   * Reads the file itself instead of calling poll(), which would sync once per
   * message. Thread t must have written {@code counts[t]} messages, in order.
   */
  private void checkFile(File file, int... counts) throws IOException {
    int[] next = new int[counts.length];
    byte[] data = new byte[base.length];
    try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
      MappedByteBuffer map = raf.getChannel().map(FileChannel.MapMode.READ_ONLY, 0, raf.length());
      ByteBuffer in = map;
      long rear = in.getLong(8);
      int at = HEADER;
      while (at < rear) {
        int size = in.getInt(at);
        checkThat(size == base.length + 16, "messages have the right size");
        in.get(at + BLOCK_HEADER, data);
        long stamp = stampOf(data);
        int writer = (int) (stamp >> 32);
        checkThat((int) stamp == next[writer]++ && sameBytes(data),
            "payloads are right and in order");
        at += PersistentMessageQueue.BLOCK_HEADER_SIZE + size;
      }
    }
    checkThat(Arrays.equals(next, counts), "no message is missing");
  }

  /** Random bytes, the same as in src/main.rs. */
  private static byte[] payload(int size) {
    byte[] out = new byte[size];
    long x = 0x9e3779b97f4a7c15L;
    for (int at = 0; at < size; at += 8) {
      x ^= x << 13;
      x ^= x >>> 7;
      x ^= x << 17;
      for (int b = 0; b < 8 && at + b < size; b++) {
        out[at + b] = (byte) (x >>> (8 * b));
      }
    }
    return out;
  }

  /** Every message starts with its number, so that checks can tell them apart. */
  private static void stamp(byte[] payload, long i) {
    for (int b = 0; b < 8; b++) {
      payload[b] = (byte) (i >>> (8 * b));
    }
  }

  private static long stampOf(byte[] payload) {
    long i = 0;
    for (int b = 7; b >= 0; b--) {
      i = i << 8 | (payload[b] & 0xff);
    }
    return i;
  }
}
