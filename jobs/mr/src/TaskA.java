import java.io.IOException;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;


public class TaskA {
        public static class FilterMapper extends Mapper<Object, Text, Text, NullWritable>{

        @Override 
        public void map(Object key, Text value, Context context ) 
            throws IOException,InterruptedException{

            String[] words = value.toString().split(",", -1);
            if (words.length != 19) return;

            try {
                double fare = Double.parseDouble(words[10]);
                if (fare > 50) context.write(value, NullWritable.get());
            }
            catch (NumberFormatException e) {}
            }
    }
        public static void main (String[] args) throws Exception{
            Job job = Job.getInstance();
            job.setJarByClass(TaskA.class);
            job.setMapperClass(FilterMapper.class);
            job.setNumReduceTasks(0);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(NullWritable.class);
            FileInputFormat.addInputPath(job, new Path(args[0]));
            FileOutputFormat.setOutputPath(job, new Path(args[1]));
            boolean result = job.waitForCompletion(true);
            System.exit(result ? 0 :1);
        }
}