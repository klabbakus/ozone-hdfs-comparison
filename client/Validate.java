package local.bench;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;

public class Validate {
    public static void main(String[] a) throws Exception {
        Path root = new Path(a[0]);
        String mode = a[1], prefix = a[2];
        int count = Integer.parseInt(a[3]), size = Integer.parseInt(a[4]);
        long seed = Long.parseLong(a[5]);
        try (FileSystem fs = FileSystem.newInstance(root.toUri(), new Configuration())) {
            Map<String,FileStatus> actual = new HashMap<>();
            RemoteIterator<LocatedFileStatus> it = fs.listFiles(root, true);
            while (it.hasNext()) {
                LocatedFileStatus s = it.next();
                actual.put(s.getPath().toUri().getPath(), s);
            }
            Random sample = new Random(seed);
            Set<Integer> selected = new HashSet<>();
            while (selected.size() < Math.min(8,count)) selected.add(sample.nextInt(count));
            byte[] expected = new byte[mode.equals("dfsio") ? 1000000 : size];
            // Hadoop 3.4.2 allocates a fresh zero-filled buffer in configure().
            if (!mode.equals("dfsio")) new Random(seed).nextBytes(expected);
            for (int i=0;i<count;i++) {
                Path p = mode.equals("dfsio") ? new Path(root,"test_io_"+i) :
                    FsPhase.file(root,prefix,i);
                FileStatus s = actual.remove(p.toUri().getPath());
                if (s == null || s.getLen()!=size || (size>0 && s.getReplication()!=3))
                    throw new IllegalStateException("wrong name, size or replication: "+p);
                if (mode.equals("dfsio")) {
                    BlockLocation[] blocks = fs.getFileBlockLocations(s, 0, size);
                    if (blocks.length == 0) throw new IllegalStateException("no block locations: "+p);
                    for (BlockLocation block : blocks)
                        if (new HashSet<>(Arrays.asList(block.getHosts())).size() != 3)
                            throw new IllegalStateException("expected three distinct block hosts: "+p);
                }
                if (selected.contains(i)) try (FSDataInputStream in=fs.open(p)) {
                    byte[] buf=new byte[65536];
                    int pos=0;
                    while(pos<size) {
                        int n=Math.min(buf.length,size-pos);
                        in.readFully(buf,0,n);
                        for(int j=0;j<n;j++) if(buf[j]!=expected[(pos+j)%expected.length])
                            throw new IllegalStateException("wrong content: "+p);
                        pos+=n;
                    }
                    if(in.read()!=-1) throw new IllegalStateException("trailing bytes: "+p);
                }
            }
            for (int i=0; i<Integer.parseInt(a[6]); i++) {
                Path p=FsPhase.file(root,"ea",i);
                FileStatus status=actual.remove(p.toUri().getPath());
                if (status==null || status.getLen()!=0) throw new IllegalStateException("wrong preload: "+p);
            }
            if (!actual.isEmpty()) throw new IllegalStateException("unexpected files: "+actual.size());
        }
    }
}
