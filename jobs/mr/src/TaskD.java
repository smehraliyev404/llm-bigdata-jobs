import java.io.IOException;
import java.util.Comparator;
import java.util.TreeSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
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

    static final int N = 10;
    static final Comparator<long[]> ORDER = (a, b) -> {
        if (a[2] != b[2]) return Long.compare(b[2], a[2]);
        if (a[0] != b[0]) return Long.compare(a[0], b[0]);
        return Long.compare(a[1], b[1]);
    };

    static void keepTop(TreeSet<long[]> top, long[] row) {
        top.add(row);
        if (top.size() > N) top.pollLast();          // drop the worst one
    }

    public static class PairMapper extends Mapper<Object, Text, Text, LongWritable> {
        private static final LongWritable ONE = new LongWritable(1);

        @Override
        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String[] f = value.toString().split(",", -1);
            if (f.length != 19) return;
            if (f[7].isEmpty() || f[8].isEmpty()) return;
            try {
                int pu = Integer.parseInt(f[7]);
                int dropoff = Integer.parseInt(f[8]);
                context.write(new Text(pu + "," + dropoff), ONE);
            } catch (NumberFormatException e) { }
        }
    }

    public static class SumReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            long sum = 0;
            for (LongWritable v : values) sum += v.get();
            context.write(key, new LongWritable(sum));
        }
    }

    public static class TopMapper extends Mapper<Object, Text, NullWritable, Text> {
        private final TreeSet<long[]> top = new TreeSet<>(ORDER);

        @Override
        public void map(Object key, Text value, Context context) {
            String[] kv = value.toString().split("\t");
            String[] pd = kv[0].split(",");
            keepTop(top, new long[] { Long.parseLong(pd[0]), Long.parseLong(pd[1]), Long.parseLong(kv[1]) });
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            for (long[] r : top)                      
                context.write(NullWritable.get(), new Text(r[0] + "," + r[1] + "," + r[2]));
        }
    }

    public static class TopReducer extends Reducer<NullWritable, Text, Text, NullWritable> {
        @Override
        public void reduce(NullWritable key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            TreeSet<long[]> top = new TreeSet<>(ORDER);
            for (Text v : values) {
                String[] p = v.toString().split(",");
                keepTop(top, new long[] { Long.parseLong(p[0]), Long.parseLong(p[1]), Long.parseLong(p[2]) });
            }
            for (long[] r : top)
                context.write(new Text(r[0] + "," + r[1] + "," + r[2]), NullWritable.get());
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Path in = new Path(args[0]);
        Path out = new Path(args[1]);
        Path tmp = new Path(args[1] + "-counts");
        FileSystem fs = tmp.getFileSystem(conf);
        fs.delete(tmp, true);                         

        Job count = Job.getInstance(conf, "TaskD count");
        count.setJarByClass(TaskD.class);
        count.setMapperClass(PairMapper.class);
        count.setCombinerClass(SumReducer.class);     
        count.setReducerClass(SumReducer.class);
        count.setOutputKeyClass(Text.class);
        count.setOutputValueClass(LongWritable.class);
        FileInputFormat.addInputPath(count, in);
        FileOutputFormat.setOutputPath(count, tmp);
        if (!count.waitForCompletion(true)) System.exit(1);

        Job topJob = Job.getInstance(conf, "TaskD top10");
        topJob.setJarByClass(TaskD.class);
        topJob.setMapperClass(TopMapper.class);
        topJob.setReducerClass(TopReducer.class);
        topJob.setNumReduceTasks(1);
        topJob.setMapOutputKeyClass(NullWritable.class);
        topJob.setMapOutputValueClass(Text.class);
        topJob.setOutputKeyClass(Text.class);
        topJob.setOutputValueClass(NullWritable.class);
        FileInputFormat.addInputPath(topJob, tmp);
        FileOutputFormat.setOutputPath(topJob, out);
        boolean ok = topJob.waitForCompletion(true);
        fs.delete(tmp, true);
        System.exit(ok ? 0 : 1);
    }
}