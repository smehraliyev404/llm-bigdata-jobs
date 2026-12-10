import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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

public class TaskC {

    static final String LOOKUP_KEY = "taskc.lookup.path";

    /** Map-side join with in-mapper combining: emits one record per borough per mapper. */
    public static class JoinMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Map<Integer, String> zoneToBorough = new HashMap<>();
        private final Map<String, long[]> counts = new HashMap<>();
        private final Map<String, BigDecimal> sums = new HashMap<>();
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void setup(Context context) throws IOException {
            Configuration conf = context.getConfiguration();
            Path p = new Path(conf.get(LOOKUP_KEY));
            FileSystem fs = p.getFileSystem(conf);
            try (BufferedReader br = new BufferedReader(
                    new InputStreamReader(fs.open(p), StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    if (line.endsWith("\r")) line = line.substring(0, line.length() - 1);
                    if (line.isEmpty()) continue;
                    String[] f = line.split(",", 4);
                    if (f.length < 2) continue;
                    try {
                        int id = Integer.parseInt(f[0].trim());
                        zoneToBorough.put(id, f[1]);
                    } catch (NumberFormatException e) {
                        // skip malformed lookup line
                    }
                }
            }
        }

        @Override
        protected void map(LongWritable key, Text value, Context context) {
            String line = value.toString();
            if (line.endsWith("\r")) line = line.substring(0, line.length() - 1);
            String[] f = line.split(",", -1);
            if (f.length != 19) return;

            int pu;
            BigDecimal total;
            try {
                String puS = f[7].trim();
                String totS = f[16].trim();
                if (puS.isEmpty() || totS.isEmpty()) return;
                pu = Integer.parseInt(puS);
                total = new BigDecimal(totS);
            } catch (NumberFormatException e) {
                return;
            }

            String borough = zoneToBorough.get(pu);
            if (borough == null) return; // inner join

            long[] c = counts.get(borough);
            if (c == null) {
                c = new long[1];
                counts.put(borough, c);
                sums.put(borough, total);
            } else {
                sums.put(borough, sums.get(borough).add(total));
            }
            c[0]++;
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            for (Map.Entry<String, long[]> e : counts.entrySet()) {
                outKey.set(e.getKey());
                outVal.set(e.getValue()[0] + "\t" + sums.get(e.getKey()).toPlainString());
                context.write(outKey, outVal);
            }
        }
    }

    /** Single reducer: aggregates per borough, then writes sorted by revenue desc in cleanup. */
    public static class JoinReducer extends Reducer<Text, Text, Text, NullWritable> {
        private static class Row {
            final String borough;
            final long trips;
            final BigDecimal revenue;
            Row(String b, long t, BigDecimal r) { borough = b; trips = t; revenue = r; }
        }

        private final List<Row> rows = new ArrayList<>();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) {
            long trips = 0;
            BigDecimal sum = BigDecimal.ZERO;
            for (Text v : values) {
                String s = v.toString();
                int tab = s.indexOf('\t');
                trips += Long.parseLong(s.substring(0, tab));
                sum = sum.add(new BigDecimal(s.substring(tab + 1)));
            }
            rows.add(new Row(key.toString(), trips, sum));
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            rows.sort((a, b) -> {
                int c = b.revenue.compareTo(a.revenue);
                return c != 0 ? c : a.borough.compareTo(b.borough);
            });
            Text out = new Text();
            for (Row r : rows) {
                out.set(r.borough + "," + r.trips + ","
                        + r.revenue.setScale(2, RoundingMode.HALF_UP).toPlainString());
                context.write(out, NullWritable.get());
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Usage: TaskC <input> <output> <lookup>");
            System.exit(2);
        }
        Configuration conf = new Configuration();
        conf.set(LOOKUP_KEY, args[2]);

        Job job = Job.getInstance(conf, "TaskC revenue per borough");
        job.setJarByClass(TaskC.class);
        job.setMapperClass(JoinMapper.class);
        job.setReducerClass(JoinReducer.class);
        job.setNumReduceTasks(1);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(NullWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}