import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class TaskC {

    public static class JoinMapper extends Mapper<Object, Text, Text, DoubleWritable> {
        private final Map<Integer, String> boroughOf = new HashMap<>();

        @Override
        protected void setup(Context context) throws IOException {
            Configuration conf = context.getConfiguration();
            Path p = new Path(conf.get("taskc.zones"));
            FileSystem fs = p.getFileSystem(conf);
            try (BufferedReader r = new BufferedReader(
                    new InputStreamReader(fs.open(p), StandardCharsets.UTF_8))) {
                String line;
                while ((line = r.readLine()) != null) {
                    String[] z = line.split(",", -1);
                    if (z.length < 2) continue;
                    try {
                        boroughOf.put(Integer.parseInt(z[0].trim()), z[1]);
                    } catch (NumberFormatException e) { }
                }
            }
        }

        @Override
        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String[] f = value.toString().split(",", -1);
            if (f.length != 19) return;
            if (f[7].isEmpty() || f[16].isEmpty()) return;
            try {
                int pu = Integer.parseInt(f[7]);
                double total = Double.parseDouble(f[16]);
                String borough = boroughOf.get(pu);
                if (borough == null) return;                  // inner join: no match -> drop
                context.write(new Text(borough), new DoubleWritable(total));
            } catch (NumberFormatException e) { }
        }
    }

    public static class RevenueReducer extends Reducer<Text, DoubleWritable, Text, NullWritable> {
        private static class Row {
            String borough; long trips; double revenue;
            Row(String b, long t, double r) { borough = b; trips = t; revenue = r; }
        }
        private final List<Row> rows = new ArrayList<>();

        @Override
        public void reduce(Text key, Iterable<DoubleWritable> values, Context context) {
            long trips = 0;
            double revenue = 0;
            for (DoubleWritable v : values) {
                revenue += v.get();
                trips++;
            }
            rows.add(new Row(key.toString(), trips, revenue));
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            rows.sort((a, b) -> Double.compare(b.revenue, a.revenue));
            for (Row r : rows) {
                String line = String.format(Locale.US, "%s,%d,%.2f", r.borough, r.trips, r.revenue);
                context.write(new Text(line), NullWritable.get());
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        conf.set("taskc.zones", args[2]);
        Job job = Job.getInstance(conf, "TaskC join");
        job.setJarByClass(TaskC.class);
        job.setMapperClass(JoinMapper.class);
        job.setReducerClass(RevenueReducer.class);
        job.setNumReduceTasks(1);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(DoubleWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(NullWritable.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}