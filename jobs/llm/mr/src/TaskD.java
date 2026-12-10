import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class TaskD {

    private static final int TOP_N = 10;

    // In-mapper combining: counts per (PU,DO) pair, emitted once in cleanup.
    public static class RouteMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private final Map<String, long[]> counts = new HashMap<>();

        @Override
        protected void map(LongWritable key, Text value, Context context) {
            String line = value.toString();
            String[] f = line.split(",", -1);
            if (f.length != 19) {
                return;
            }
            int pu;
            int dO;
            try {
                String a = f[7].trim();
                String b = f[8].trim();
                if (a.isEmpty() || b.isEmpty()) {
                    return;
                }
                pu = Integer.parseInt(a);
                dO = Integer.parseInt(b);
            } catch (NumberFormatException e) {
                return;
            }
            String k = pu + "," + dO;
            long[] c = counts.get(k);
            if (c == null) {
                counts.put(k, new long[] {1L});
            } else {
                c[0]++;
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            Text outKey = new Text();
            LongWritable outVal = new LongWritable();
            for (Map.Entry<String, long[]> e : counts.entrySet()) {
                outKey.set(e.getKey());
                outVal.set(e.getValue()[0]);
                context.write(outKey, outVal);
            }
            counts.clear();
        }
    }

    public static class SumCombiner extends Reducer<Text, LongWritable, Text, LongWritable> {
        private final LongWritable result = new LongWritable();

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            long sum = 0;
            for (LongWritable v : values) {
                sum += v.get();
            }
            result.set(sum);
            context.write(key, result);
        }
    }

    // Single reducer: keeps a bounded heap of the best TOP_N routes.
    public static class TopReducer extends Reducer<Text, LongWritable, NullWritable, Text> {
        // Head of the heap is the worst entry: fewest trips, then larger PU, then larger DO.
        private final PriorityQueue<long[]> heap = new PriorityQueue<>(TOP_N + 1, (a, b) -> {
            if (a[2] != b[2]) {
                return Long.compare(a[2], b[2]);
            }
            if (a[0] != b[0]) {
                return Long.compare(b[0], a[0]);
            }
            return Long.compare(b[1], a[1]);
        });

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context context) {
            long sum = 0;
            for (LongWritable v : values) {
                sum += v.get();
            }
            String[] p = key.toString().split(",");
            long pu = Long.parseLong(p[0]);
            long dO = Long.parseLong(p[1]);
            heap.add(new long[] {pu, dO, sum});
            if (heap.size() > TOP_N) {
                heap.poll();
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            List<long[]> list = new ArrayList<>(heap.size());
            while (!heap.isEmpty()) {
                list.add(heap.poll());
            }
            Collections.reverse(list); // best first
            Text out = new Text();
            for (long[] r : list) {
                out.set(r[0] + "," + r[1] + "," + r[2]);
                context.write(NullWritable.get(), out);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: TaskD <input> <output>");
            System.exit(2);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "TaskD top routes");
        job.setJarByClass(TaskD.class);

        job.setMapperClass(RouteMapper.class);
        job.setCombinerClass(SumCombiner.class);
        job.setReducerClass(TopReducer.class);
        job.setNumReduceTasks(1);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}