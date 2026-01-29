package com.example.kafka;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.context.NullContextNameStrategy;
import io.confluent.kafka.serializers.subject.TopicNameStrategy;

public class MyKafkaAvroSerializer extends KafkaAvroSerializer {
    public MyKafkaAvroSerializer() {
        this.contextNameStrategy = new NullContextNameStrategy();
        this.keySubjectNameStrategy = new TopicNameStrategy();
        this.valueSubjectNameStrategy = new TopicNameStrategy();
    }


}
