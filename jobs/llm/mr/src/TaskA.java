import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.ResolverStyle;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

public class TaskA {

    static final int NUM_FIELDS = 19;

    static final DateTimeFormatter TS_FORMAT =
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss").withResolverStyle(ResolverStyle.STRICT);

    static final Pattern INT_PATTERN = Pattern.compile("[+-]?\\d+");
    static final Pattern DOUBLE_PATTERN =
            Pattern.compile("[+-]?(\\d+(\\.\\d*)?|\\.\\d+)([eE][+-]?\\d+)?");

    static boolean validTimestamp(String s) {
        if (s.length() != 19) {
            return false;
        }
        try {
            LocalDateTime.parse(s, TS_FORMAT);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    static boolean validInt(String s) {
        if (s.isEmpty() || !INT_PATTERN.matcher(s).matches()) {
            return false;
        }
        try {
            Integer.parseInt(s);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    static Double parseDouble(String s) {
        if (s.isEmpty() || !DOUBLE_PATTERN.matcher(s).matches()) {
            return null;
        }
        try {
            double d = Double.parseDouble(s);
            if (Double.isNaN(d) || Double.isInfinite(d)) {
                return null;
            }
            return d;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public static class FilterMapper extends Mapper<LongWritable, Text, NullWritable, Text> {
        private final Text outValue = new Text();
        private final String[] fields = new String[NUM_FIELDS];

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString();

            // split on ',' keeping empty fields; require exactly 19 fields
            int count = 0;
            int start = 0;
            int len = line.length();
            while (true) {
                int idx = line.indexOf(',', start);
                if (count >= NUM_FIELDS) {
                    return; // more than 19 fields
                }
                if (idx < 0) {
                    fields[count++] = line.substring(start, len);
                    break;
                }
                fields[count++] = line.substring(start, idx);
                start = idx + 1;
            }
            if (count != NUM_FIELDS) {
                return;
            }

            String pickup = fields[1];
            String puLoc = fields[7];
            String doLoc = fields[8];
            String dist = fields[4];
            String total = fields[16];

            if (!validTimestamp(pickup)) {
                return;
            }
            if (!validInt(puLoc) || !validInt(doLoc)) {
                return;
            }
            Double distance = parseDouble(dist);
            if (distance == null) {
                return;
            }
            if (parseDouble(total) == null) {
                return;
            }

            if (distance > 20.0) {
                outValue.set(pickup + "," + puLoc + "," + doLoc + "," + dist + "," + total);
                context.write(NullWritable.get(), outValue);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: TaskA <input> <output>");
            System.exit(2);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "TaskA long trips filter");
        job.setJarByClass(TaskA.class);

        job.setMapperClass(FilterMapper.class);
        job.setNumReduceTasks(0);

        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        job.setMapOutputKeyClass(NullWritable.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}