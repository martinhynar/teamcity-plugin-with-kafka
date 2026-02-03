package jetbrains.buildServer.server;

import com.example.BuildRecord;
import com.example.RecordKey;
import com.example.kafka.JsonSerializer;
import com.example.kafka.JsonSerializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig;
import io.confluent.kafka.serializers.context.NullContextNameStrategy;
import jetbrains.buildServer.messages.Status;
import jetbrains.buildServer.serverSide.BuildServerAdapter;
import jetbrains.buildServer.serverSide.SBuildServer;
import jetbrains.buildServer.serverSide.SRunningBuild;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.Serializer;
import org.jetbrains.annotations.NotNull;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.logging.Level;
import java.util.logging.Logger;

@Component
public class BuildReporterServerAdapter extends BuildServerAdapter {

    private KafkaProducer<RecordKey, BuildRecord> producer;
    private String topic = "teamcity.build";
    private static Logger LOG = Logger.getLogger(BuildReporterServerAdapter.class.getName());

    public BuildReporterServerAdapter(@NotNull SBuildServer server) {
        server.addListener(this);
        LOG.info("Registered");
    }


    private KafkaProducer<RecordKey, BuildRecord> createAvroProducerStandardWay(String clientId, String bootstrapServers, String schemaRegistryUrl, String schemaRegistryCredentials) {
        KafkaProducer<RecordKey, BuildRecord> producer;


        Properties config = new Properties();
        config.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, io.confluent.kafka.serializers.KafkaAvroSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, io.confluent.kafka.serializers.KafkaAvroSerializer.class.getName());

        config.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
//        When Schema Registry authentication is enabled
//        config.put(SchemaRegistryClientConfig.BASIC_AUTH_CREDENTIALS_SOURCE, "USER_INFO");
//        config.put(SchemaRegistryClientConfig.USER_INFO_CONFIG, schemaRegistryCredentials);
        config.put(ProducerConfig.ACKS_CONFIG, "all");

        producer = new KafkaProducer<>(config);

        return producer;
    }

    private KafkaProducer<RecordKey, BuildRecord> createAvroProducerManually(String clientId, String bootstrapServers, String schemaRegistryUrl, String schemaRegistryCredentials) {
        Properties config = new Properties();
        config.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
//        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, io.confluent.kafka.serializers.KafkaAvroSerializer.class.getName());
//        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, io.confluent.kafka.serializers.KafkaAvroSerializer.class.getName());

//        When Schema Registry authentication is enabled
//        config.put(SchemaRegistryClientConfig.BASIC_AUTH_CREDENTIALS_SOURCE, "USER_INFO");
//        config.put(SchemaRegistryClientConfig.USER_INFO_CONFIG, schemaRegistryCredentials);
        config.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        config.put(ProducerConfig.ACKS_CONFIG, "all");

        KafkaProducer<RecordKey, BuildRecord> producer = null;
        try {
            Map<String, Object> configs = new HashMap<>();
            KafkaAvroSerializer keySerializer = new KafkaAvroSerializer();
            keySerializer.configure(configs, true);

            KafkaAvroSerializer valueSerializer = new KafkaAvroSerializer();
            valueSerializer.configure(configs, false);

            producer = new KafkaProducer<>(config, keySerializer, (Serializer) valueSerializer);
        } catch (Throwable e) {
            LOG.log(Level.SEVERE, String.format("%s", e.getCause()));
        }
        return producer;
    }

    private KafkaProducer<RecordKey, BuildRecord> createAvroProducerJson(String clientId, String bootstrapServers) {

        Properties config = new Properties();
        config.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.ACKS_CONFIG, "all");

        JsonSerializer<RecordKey> kSer = new JsonSerializer<>();
        Map<String, Object> configs = new HashMap<>();
        configs.put(JsonSerializerConfig.JSON_INDENT_OUTPUT, true);
        kSer.configure(configs, true);
        JsonSerializer<BuildRecord> vSer = new JsonSerializer<>();
        vSer.configure(configs, false);
        return new KafkaProducer<>(config, kSer, vSer);

    }


    @Override
    public void serverConfigurationReloaded() {

        String bootstrapServers = "localhost:9092";
        bootstrapServers = "kafka:29092";
        String clientId = "teamcity-plugin-server";
        String schemaRegistryUrl = "http://localhost:8085";
        schemaRegistryUrl = "http://schema-registry:8085";
        String schemaRegistryCredentials = "user:password";

        // This one is for reference where Avro is encoded as simple json, therefore no Schema Registry involved
//        this.producer = createAvroProducerJson(clientId, bootstrapServers);
        this.producer = createAvroProducerManually(clientId, bootstrapServers, schemaRegistryUrl, schemaRegistryCredentials);

        LOG.info("Kafka producer created");
    }

    public void sendEvent(RecordKey key, BuildRecord buildEventRecord) {
        final ProducerRecord<RecordKey, BuildRecord> record = new ProducerRecord<>(this.topic, key, buildEventRecord);
        Future<RecordMetadata> future = producer.send(
                record,
                (event, ex) -> {
                    if (ex != null)
                        ex.printStackTrace();
                    else
                        LOG.log(Level.INFO, String.format("[%s] Produced event to topic %s/%d[%d]", key.getTcbuildid(), event.topic(), event.partition(), event.offset()));
                });
    }

    @Override
    public void buildStarted(SRunningBuild build) {
        String tcbuildid = String.valueOf(build.getBuildId());
        LOG.log(Level.FINE, String.format("[%s] Build started", tcbuildid));
        RecordKey key = RecordKey.newBuilder().setTcbuildid(tcbuildid).build();
        BuildRecord br = BuildRecord.newBuilder()
                .setTcbuildid(tcbuildid)
                .setTimestamp(Instant.now())
                .setDescription("Build started")
                .setTag("server")
                .build();
        this.sendEvent(key, br);
    }

    @Override
    public void buildFinished(SRunningBuild build) {
        String tcbuildid = String.valueOf(build.getBuildId());
        LOG.log(Level.FINE, String.format("[%s] Build finished", tcbuildid));
        RecordKey key = RecordKey.newBuilder().setTcbuildid(tcbuildid).build();
        BuildRecord br = BuildRecord.newBuilder()
                .setTcbuildid(tcbuildid)
                .setTimestamp(Instant.now())
                .setDescription("Build finished")
                .setTag("server")
                .build();
        this.sendEvent(key, br);
    }

    @Override
    public void buildChangedStatus(@NotNull SRunningBuild build, final Status oldStatus, final Status newStatus) {
        String tcbuildid = String.valueOf(build.getBuildId());
        LOG.log(Level.FINE, String.format("[%s] Build status changed", tcbuildid));
        RecordKey key = RecordKey.newBuilder().setTcbuildid(tcbuildid).build();

        BuildRecord br = BuildRecord.newBuilder()
                .setTcbuildid(tcbuildid)
                .setTimestamp(Instant.now())
                .setDescription("Build changed status: " + newStatus.getText())
                .setTag("server")
                .build();
        this.sendEvent(key, br);
    }
}
