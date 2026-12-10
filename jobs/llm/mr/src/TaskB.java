import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class TaskB {

    private static final int FIELDS = 19;
    private static final int IDX_PICKUP = 1;
    private static final int IDX_FARE = 10;
    private static final int IDX_TIP = 13;

    /** Returns hour 0-23 if ts is a valid "yyyy-MM-dd HH:mm:ss", else -1. */
    static int parseHour(String ts) {
        if (ts.length() != 19) return -1;
        if (ts.charAt(4) != '-' || ts.charAt(7) != '-' || ts.charAt(10) != ' '
                || ts.charAt(13) != ':' || ts.charAt(16) != ':') return -1;
        int[] pos = {0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18};
        for (int p : pos) {
            char c = ts.charAt(p);
            if (c < '0' || c > '9') return -1;
        }
        int year = d4(ts, 0);
        int month = d2(ts, 5);
        int day = d2(ts, 8);
        int hour = d2(ts, 11);
        int min = d2(ts, 14);
        int sec = d2(ts, 17);
        if (month < 1 || month > 12) return -1;
        if (day < 1 || day > daysInMonth(year, month)) return -1;
        if (hour > 23 || min > 59 || sec > 59) return -1;
        return hour;
    }

    private static int d2(String s, int i) {
        return (s.charAt(i) - '0') * 10 + (s.charAt(i + 1) - '0');
    }

    private static int d4(String s, int i) {
        return d2(s, i) * 100 + d2(s, i + 2);
    }

    private static int daysInMonth(int year, int month) {
        switch (month) {
            case 2:
                boolean leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
                return leap ? 29 : 28;
            case 4: case 6: case 9: case 11:
                return 30;
            default:
                return 31;
        }
    }

    /** Parses a plain decimal number; returns null if empty or invalid. */
    static BigDecimal parseNumber(String s) {
        int n = s.length();
        if (n == 0) return null;
        boolean hasDigit = false;
        for (int i = 0; i < n; i++) {
            char c = s.charAt(i);
            if (c >= '0' && c <= '9') {
                hasDigit = true;
            } else if (c != '+' && c != '-' && c != '.' && c != 'e' && c != 'E') {
                return null;
            }
        }
        if (!hasDigit) return null;
        try {
            double d = Double.parseDouble(s);
            if (Double.isNaN(d) || Double.isInfinite(d)) return null;
            return new BigDecimal(s);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public static class HourMapper extends Mapper<LongWritable, Text, IntWritable, Text> {
        private final long[] counts = new long[24];
        private final BigDecimal[] fareSums = new BigDecimal[24];
        private final BigDecimal[] tipSums = new BigDecimal[24];
        private final int[] starts = new int[FIELDS + 1];
        private final int[] ends = new int[FIELDS + 1];

        @Override
        protected void setup(Context context) {
            for (int i = 0; i < 24; i++) {
                fareSums[i] = BigDecimal.ZERO;
                tipSums[i] = BigDecimal.ZERO;
            }
        }

        @Override
        protected void map(LongWritable key, Text value, Context context) {
            String line = value.toString();
            int len = line.length();

            // locate field boundaries; require exactly 19 fields
            int fieldCount = 0;
            int start = 0;
            for (int i = 0; i <= len; i++) {
                if (i == len || line.charAt(i) == ',') {
                    if (fieldCount >= FIELDS) return; // too many fields
                    starts[fieldCount] = start;
                    ends[fieldCount] = i;
                    fieldCount++;
                    start = i + 1;
                }
            }
            if (fieldCount != FIELDS) return;

            String ts = line.substring(starts[IDX_PICKUP], ends[IDX_PICKUP]);
            int hour = parseHour(ts);
            if (hour < 0) return;

            BigDecimal fare = parseNumber(line.substring(starts[IDX_FARE], ends[IDX_FARE]));
            if (fare == null) return;
            BigDecimal tip = parseNumber(line.substring(starts[IDX_TIP], ends[IDX_TIP]));
            if (tip == null) return;

            counts[hour]++;
            fareSums[hour] = fareSums[hour].add(fare);
            tipSums[hour] = tipSums[hour].add(tip);
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            IntWritable k = new IntWritable();
            Text v = new Text();
            for (int h = 0; h < 24; h++) {
                if (counts[h] == 0) continue;
                k.set(h);
                v.set(counts[h] + "," + fareSums[h].toString() + "," + tipSums[h].toString());
                context.write(k, v);
            }
        }
    }

    public static class HourReducer extends Reducer<IntWritable, Text, NullWritable, Text> {
        private final Text out = new Text();

        @Override
        protected void reduce(IntWritable key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            long count = 0;
            BigDecimal fare = BigDecimal.ZERO;
            BigDecimal tip = BigDecimal.ZERO;
            for (Text t : values) {
                String[] p = t.toString().split(",", -1);
                count += Long.parseLong(p[0]);
                fare = fare.add(new BigDecimal(p[1]));
                tip = tip.add(new BigDecimal(p[2]));
            }
            if (count == 0) return;
            BigDecimal c = new BigDecimal(count);
            String avgFare = fare.divide(c, 2, RoundingMode.HALF_UP).toPlainString();
            String avgTip = tip.divide(c, 2, RoundingMode.HALF_UP).toPlainString();
            out.set(key.get() + "," + count + "," + avgFare + "," + avgTip);
            context.write(NullWritable.get(), out);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: TaskB <input> <output>");
            System.exit(2);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "TaskB hourly demand");
        job.setJarByClass(TaskB.class);

        job.setMapperClass(HourMapper.class);
        job.setReducerClass(HourReducer.class);
        job.setNumReduceTasks(1);

        job.setMapOutputKeyClass(IntWritable.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}