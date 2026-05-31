package lab.twitter;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Kafka -> Flink cleaning stage for a Twitter/X follow graph.
 *
 * Input Kafka message format: follower_id<TAB>followed_id.
 * Output file format: follower_id<TAB>followed_id, cleaned and deduplicated.
 */
public class FlinkEdgeCleaner {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        String bootstrap = params.get("bootstrap", System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "kafka:19092"));
        String topic = params.get("topic", System.getenv().getOrDefault("KAFKA_TOPIC", "twitter_edges"));
        String output = params.get("output", System.getenv().getOrDefault("OUTPUT", "file:///data/processed/edges_clean.tsv"));
        String group = params.get("group", "flink-edge-cleaner-" + System.currentTimeMillis());

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(params.getInt("parallelism", 1));

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(topic)
                .setGroupId(group)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setBounded(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> raw = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Twitter edge source");

        DataStream<String> clean = raw
                .flatMap(new ParseAndCleanEdge())
                .keyBy(edge -> edge)
                .process(new EmitFirstOccurrence());

        clean.writeAsText(output, FileSystem.WriteMode.OVERWRITE).setParallelism(1);

        env.execute("Twitter/X Kafka Edge Cleaner");
    }

    public static final class ParseAndCleanEdge implements FlatMapFunction<String, String> {
        @Override
        public void flatMap(String value, Collector<String> out) {
            if (value == null) {
                return;
            }
            String line = value.trim();
            if (line.isEmpty() || line.startsWith("#") || line.startsWith("%")) {
                return;
            }
            line = line.replace(',', '\t');
            String[] parts = line.split("\\s+");
            if (parts.length < 2) {
                return;
            }
            String src = parts[0].trim();
            String dst = parts[1].trim();
            if (!src.matches("\\d+") || !dst.matches("\\d+")) {
                return;
            }
            if (src.equals(dst)) {
                return;
            }
            out.collect(src + "\t" + dst);
        }
    }

    public static final class EmitFirstOccurrence extends KeyedProcessFunction<String, String, String> {
        private transient ValueState<Boolean> seen;

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            seen = getRuntimeContext().getState(new ValueStateDescriptor<>("seen", Boolean.class));
        }

        @Override
        public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
            Boolean alreadySeen = seen.value();
            if (alreadySeen == null || !alreadySeen) {
                seen.update(true);
                out.collect(value);
            }
        }
    }
}
