package com.amazonaws.utils;

import com.amazonaws.pojo.Customer;
import com.google.common.collect.Maps;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kinesis.source.KinesisStreamsSource;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.util.Properties;

public class KinesisStreamInitialiser {
    private static final Logger LOG = LoggerFactory.getLogger(KinesisStreamInitialiser.class);

    public static Properties getKinesisConfig(ParameterTool parameter, AppProperties properties) throws IOException {
        
        // Read region info from config
        final String region = properties.getProperty("region");

        Properties kinesisConfig = new Properties();
        kinesisConfig.setProperty("aws.region", region);
        kinesisConfig.setProperty("shard.getrecords.intervalmillis", "1000");
        kinesisConfig.setProperty("stream.initial.position", "LATEST");
        return kinesisConfig;
    }

    public static DataStream<Customer> getKinesisStream(StreamExecutionEnvironment env,
            Properties kinesisConfig, String streamNameArn) throws IOException {
        
        KinesisStreamsSource<Customer> kinesisSource = KinesisStreamsSource.<Customer>builder()
                .setStreamArn(streamNameArn)
                .setSourceConfig(Configuration.fromMap(Maps.fromProperties(kinesisConfig)))
                .setDeserializationSchema(
                        (DeserializationSchema<Customer>) new JsonDeserializationSchema<>(Customer.class))
                .build();

        return env.fromSource(
                kinesisSource,
                org.apache.flink.api.common.eventtime.WatermarkStrategy.noWatermarks(),
                "Kinesis Source",
                TypeInformation.of(Customer.class));
    }
}
