package jetbrains.buildServer.agent;


import com.example.BuildRecord;
import com.example.RecordKey;
import com.example.kafka.JsonSerializer;
import com.example.kafka.JsonSerializerConfig;
import jetbrains.buildServer.agent.impl.AgentEventDispatcher;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.jetbrains.annotations.NotNull;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.logging.Level;
import java.util.logging.Logger;


public class BuildReporterAgentAdapter extends AgentLifeCycleAdapter {
    public static final String SHADOW_KAFKA_AVRO_SERIALIZER = "shadow.io.confluent.kafka.serializers.KafkaAvroSerializer";
    private KafkaProducer<RecordKey, BuildRecord> producer;
    private final String topic = "teamcity.build";

    private static Logger LOG = Logger.getLogger(BuildReporterAgentAdapter.class.getName());


    public BuildReporterAgentAdapter(@NotNull final AgentEventDispatcher dispatcher) {
        dispatcher.addListener(this);
    }

    @Override
    public void agentInitialized(@NotNull final BuildAgent agent) {
        LOG.info("BuildReporterAgentAdapter: agentInitialized");

        String bootstrapServers = "kafka:29092";

        Properties config = new Properties();

        config.put(ProducerConfig.CLIENT_ID_CONFIG, "teamcity-plugin-agent");
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.ACKS_CONFIG, "all");

        JsonSerializer<RecordKey> kSer = new JsonSerializer<>();
        Map<String, Object> configs = new HashMap<>();
        configs.put(JsonSerializerConfig.JSON_INDENT_OUTPUT, true);
        kSer.configure(configs, true);
        JsonSerializer<BuildRecord> vSer = new JsonSerializer<>();
        vSer.configure(configs, false);
        this.producer = new KafkaProducer<>(config, kSer, vSer);
    }

    @Override
    public void afterAgentConfigurationLoaded(@NotNull BuildAgent agent) {
        LOG.info("BuildReporterAgentAdapter: afterAgentConfigurationLoaded");
        Map<String, String> configurationParameters = agent.getConfiguration().getConfigurationParameters();
        for (Map.Entry<String, String> entry : configurationParameters.entrySet()) {
            LOG.info(String.format("BuildReporterAgentAdapter: Parameter: %s = %s", entry.getKey(), entry.getValue()));
        }
    }

    public void sendEvent(RecordKey key, BuildRecord buildEventRecord) {

        final ProducerRecord<RecordKey, BuildRecord> record = new ProducerRecord<>(this.topic, key, buildEventRecord);
        Future<RecordMetadata> future = producer.send(
                record,
                (event, ex) -> {
                    if (ex != null)
                        LOG.log(Level.WARNING, "Failed to produce message to Kafka", ex);
                    else
                        LOG.log(Level.INFO, String.format("[%s] Produced event to topic %s/%d[%d]", key.getTcbuildid(), event.topic(), event.partition(), event.offset()));
                });
    }

    @Override
    public void buildStarted(@NotNull AgentRunningBuild build) {
        RecordKey key = RecordKey.newBuilder().setTcbuildid(String.valueOf(build.getBuildId())).build();
        BuildRecord br = BuildRecord.newBuilder()
                .setTcbuildid(String.valueOf(build.getBuildId()))
                .setTimestamp(Instant.now())
                .setDescription("Build started")
                .setTag("agent")
                .build();
        this.sendEvent(key, br);
    }

    @Override
    public void buildFinished(@NotNull AgentRunningBuild build, @NotNull BuildFinishedStatus buildStatus) {
        RecordKey key = RecordKey.newBuilder().setTcbuildid(String.valueOf(build.getBuildId())).build();
        BuildRecord br = BuildRecord.newBuilder()
                .setTcbuildid(String.valueOf(build.getBuildId()))
                .setTimestamp(Instant.now())
                .setDescription("Build finished")
                .setTag("agent")
                .build();
        this.sendEvent(key, br);
    }

}
