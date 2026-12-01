package local.bench;
import java.io.*;
import java.net.URI;
import java.util.*;
import java.util.concurrent.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;

// One invocation per phase. The controller supplies a fresh run-specific base URI.
public class FsPhase {
    static Path file(Path root, String prefix, int i) {
        return new Path(root, String.format(Locale.ROOT, "d%02d/%s%08d", i % 64, prefix, i));
    }

    static void perform(FileSystem fs, String op, Path p, Path renamed, byte[] payload) throws IOException {
        switch (op) {
            case "create":
                try (FSDataOutputStream out = fs.create(p, false)) { out.write(payload); }
                break;
            case "open":
                try (FSDataInputStream in = fs.open(p)) { }
                break;
            case "read":
                try (FSDataInputStream in = fs.open(p)) {
                    byte[] buf = new byte[8192];
                    long size = 0;
                    int n;
                    while ((n = in.read(buf)) != -1) size += n;
                    if (size != payload.length) throw new IOException("wrong length: " + p);
                }
                break;
            case "rename":
                if (!fs.rename(p, renamed)) throw new IOException("rename failed: " + p);
                break;
            case "delete":
                if (!fs.delete(renamed, false)) throw new IOException("delete failed: " + renamed);
                break;
            default: throw new IllegalArgumentException(op);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 8) throw new IllegalArgumentException(
            "baseURI operation prefix count bytes threads seed eventDirectory");
        Path base = new Path(URI.create(args[0]));
        String op = args[1], prefix = args[2];
        int count = Integer.parseInt(args[3]), size = Integer.parseInt(args[4]);
        int workers = Integer.parseInt(args[5]);
        long seed = Long.parseLong(args[6]);
        java.nio.file.Path events = java.nio.file.Paths.get(args[7]);
        java.nio.file.Files.createDirectory(events);
        byte[] payload = new byte[size];
        new Random(seed).nextBytes(payload);
        List<Integer> order = new ArrayList<>();
        for (int i = 0; i < count; i++) order.add(i);
        if (op.equals("open")) Collections.shuffle(order, new Random(seed));
        try (FileSystem fs = FileSystem.newInstance(base.toUri(), new Configuration())) {
            for (int i = 0; i < 64; i++)
                if (!fs.mkdirs(file(base, prefix, i).getParent())) throw new IOException("mkdir failed");
            ExecutorService pool = Executors.newFixedThreadPool(workers);
            CountDownLatch ready = new CountDownLatch(workers), start = new CountDownLatch(1);
            List<Future<Void>> jobs = new ArrayList<>();
            try {
                for (int w = 0; w < workers; w++) {
                    final int worker = w;
                    jobs.add(pool.submit(() -> {
                        ready.countDown();
                        start.await();
                        try (BufferedWriter log = java.nio.file.Files.newBufferedWriter(events.resolve(worker + ".csv"))) {
                            log.write("index,start_ns,end_ns,latency_ns,success\n");
                            for (int j = worker; j < count; j += workers) {
                                int i = order.get(j);
                                Path p = file(base, prefix + "a", i), dest = file(base, prefix + "b", i);
                                long begin = System.nanoTime();
                                boolean ok = false;
                                long opened = 0;
                                try {
                                    if (op.equals("open")) {
                                        try (FSDataInputStream in = fs.open(p)) { opened = System.nanoTime(); }
                                    } else perform(fs, op, p, dest, payload);
                                    ok = true;
                                } finally {
                                    long end = System.nanoTime();
                                    log.write(i + "," + begin + "," + end + "," + ((opened == 0 ? end : opened) - begin) + "," + ok + "\n");
                                }
                            }
                        }
                        return null;
                    }));
                }
                ready.await();
                start.countDown();
                for (Future<Void> job : jobs) job.get();
            } finally {
                pool.shutdownNow();
            }
        }
    }
}
