package local.bench;

import java.io.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;

public class BatchLayout {
    static final int WRITERS = 4;
    final Configuration conf = new Configuration();
    final Path root;
    final FileSystem fs;
    final int count;
    final int perShard;
    final byte[][] records;
    final Path[] individual;
    final Path[] shards = new Path[WRITERS];
    final boolean packed;

    BatchLayout(String dir, int count, long seed, boolean packed) throws IOException {
        this.count = count;
        this.packed = packed;
        perShard = count / WRITERS;
        root = new Path(dir);
        fs = root.getFileSystem(conf);
        records = new byte[count][4096];
        individual = new Path[count];
        Random rng = new Random(seed);
        for (int w = 0; w < WRITERS; w++) shards[w] = new Path(root, "shard-" + w);
        for (int i = 0; i < count; i++) {
            rng.nextBytes(records[i]);
            individual[i] = new Path(shards[i / perShard], "event-" + i);
        }
    }

    void ingest(int shard) throws IOException {
        int begin = shard * perShard;
        if (packed) {
            try (MapFile.Writer writer = new MapFile.Writer(conf, shards[shard],
                    MapFile.Writer.keyClass(IntWritable.class),
                    MapFile.Writer.valueClass(BytesWritable.class),
                    MapFile.Writer.compression(SequenceFile.CompressionType.NONE))) {
                for (int i = begin; i < begin + perShard; i++)
                    writer.append(new IntWritable(i), new BytesWritable(records[i]));
            }
        } else {
            if (!fs.mkdirs(shards[shard])) throw new IOException("Cannot create shard");
            for (int i = begin; i < begin + perShard; i++) {
                try (FSDataOutputStream out = fs.create(individual[i], false)) {
                    out.write(records[i]);
                }
            }
        }
    }

    void writeAll() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(WRITERS);
        try {
            List<Callable<Void>> jobs = new ArrayList<>();
            for (int w = 0; w < WRITERS; w++) {
                final int shard = w;
                jobs.add(() -> { ingest(shard); return null; });
            }
            for (Future<Void> result : pool.invokeAll(jobs)) result.get();
        } finally {
            pool.shutdownNow();
        }
    }

    void verify(int id, BytesWritable value) throws IOException {
        if (value.getLength() != records[id].length) throw new IOException("wrong length " + id);
        for (int i = 0; i < value.getLength(); i++)
            if (value.getBytes()[i] != records[id][i]) throw new IOException("wrong content " + id);
    }

    void readFile(int id) throws IOException {
        byte[] bytes = new byte[records[id].length];
        try (FSDataInputStream in = fs.open(individual[id])) {
            in.readFully(bytes);
            if (in.read() != -1 || !Arrays.equals(records[id], bytes))
                throw new IOException("wrong record " + id);
        }
    }

    void lookup(int id, MapFile.Reader[] readers) throws IOException {
        if (!packed) { readFile(id); return; }
        int shard = id / perShard;
        if (readers[shard] == null) readers[shard] = new MapFile.Reader(shards[shard], conf);
        BytesWritable value = new BytesWritable();
        if (readers[shard].get(new IntWritable(id), value) == null)
            throw new IOException("missing key " + id);
        verify(id, value);
    }

    void scan() throws IOException {
        for (int shard = 0; shard < WRITERS; shard++) {
            if (packed) {
                try (MapFile.Reader reader = new MapFile.Reader(shards[shard], conf)) {
                    IntWritable key = new IntWritable();
                    BytesWritable value = new BytesWritable();
                    for (int i = shard * perShard; i < (shard + 1) * perShard; i++) {
                        if (!reader.next(key, value) || key.get() != i) throw new IOException("key " + i);
                        verify(i, value);
                    }
                    if (reader.next(key, value)) throw new IOException("extra record");
                }
            } else {
                for (int i = shard * perShard; i < (shard + 1) * perShard; i++) readFile(i);
            }
        }
    }

    void measure(long seed, String output) throws Exception {
        if (fs.exists(root) || !fs.mkdirs(root)) throw new IOException("Expected fresh root " + root);
        try (PrintWriter log = new PrintWriter(new BufferedWriter(new FileWriter(output)))) {
            log.println("phase,index,elapsed_ns");
            long begin = System.nanoTime();
            writeAll();
            log.println("ingest,-1," + (System.nanoTime() - begin));
            MapFile.Reader[] readers = new MapFile.Reader[WRITERS];
            List<Integer> order = new ArrayList<>();
            for (int i = 0; i < count; i++) order.add(i);
            Collections.shuffle(order, new Random(seed));
            Set<Integer> seen = new HashSet<>();
            try {
                for (int id : order) {
                    boolean first = seen.add(id / perShard);
                    begin = System.nanoTime();
                    lookup(id, readers);
                    long elapsed = System.nanoTime() - begin;
                    log.println((first ? "first_lookup" : "repeat_lookup") + "," + id + "," + elapsed);
                }
            } finally {
                for (MapFile.Reader reader : readers) if (reader != null) reader.close();
            }
            begin = System.nanoTime();
            scan();
            log.println("scan,-1," + (System.nanoTime() - begin));
            if (log.checkError()) throw new IOException("Failed to save timing log");
        }
    }

    public static void main(String[] args) throws Exception {
        int count = Integer.parseInt(args[1]);
        if (count < 8 || count % WRITERS != 0) throw new IllegalArgumentException("Invalid count");
        long seed = Long.parseLong(args[2]);
        BatchLayout bench = new BatchLayout(args[0], count, seed, args[3].equals("indexed"));
        try { bench.measure(seed, args[4]); } finally { bench.fs.close(); }
    }
}
