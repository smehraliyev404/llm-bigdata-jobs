import java.io.IOException;
import java.util.Locale;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;


public class TaskB {
        public static class HourMapper extends Mapper<Object, Text, IntWritable, Text>{

        @Override 
        public void map(Object key, Text value, Context context ) 
            throws IOException,InterruptedException{

            String[] words = value.toString().split(",", -1);
            if (words.length != 19 ) return;
            if (words[1].isEmpty() || words[10].isEmpty() || words[13].isEmpty()) return;
            try {
                int hour = Integer.parseInt(words[1].substring(11,13));
                double fare = Double.parseDouble(words[10]);
                double tip = Double.parseDouble(words[13]);
                context.write(new IntWritable(hour), new Text(fare +  ","  + tip));
            }
            catch (NumberFormatException | StringIndexOutOfBoundsException e ) {}
            }
    }

        public static class HourReducer extends Reducer<IntWritable,Text,Text,NullWritable>{

            @Override 
            public void reduce(IntWritable key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException{

                long count = 0;
                double sumFare = 0, sumTip = 0;

                for (Text trip: values){
                    String[] p = trip.toString().split(",");
                    sumFare += Double.parseDouble(p[0]);
                    sumTip += Double.parseDouble(p[1]);
                    count++;
                }
                String line = key.get() + "," + count + "," + String.format(Locale.US, "%.2f", sumFare / count) + "," + String.format(Locale.US, "%.2f", sumTip / count);
                context.write(new Text(line), NullWritable.get());
            }
        }


        public static void main (String[] args) throws Exception{
            Job job = Job.getInstance();
            job.setJarByClass(TaskB.class);
            job.setMapperClass(HourMapper.class);
            job.setReducerClass(HourReducer.class);
            job.setNumReduceTasks(1);
            job.setMapOutputKeyClass(IntWritable.class);
            job.setMapOutputValueClass(Text.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(NullWritable.class);
            FileInputFormat.addInputPath(job, new Path(args[0]));
            FileOutputFormat.setOutputPath(job, new Path(args[1]));
            boolean result = job.waitForCompletion(true);
            System.exit(result ? 0 :1);
        }
}