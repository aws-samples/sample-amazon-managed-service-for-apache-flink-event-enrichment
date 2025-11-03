package com.amazonaws;

import com.amazonaws.operators.PartitionPreLoadEnrichmentData;
import com.amazonaws.pojo.Customer;
import com.amazonaws.utils.AppProperties;
import com.amazonaws.utils.KinesisStreamInitialiser;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class ProcessStreamPartitionPreLoadReferenceData {
    private static final Logger LOG = LoggerFactory.getLogger(ProcessStreamPartitionPreLoadReferenceData.class);

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Read the parameters specified from the command line
        ParameterTool parameter = ParameterTool.fromArgs(args);

        // Read Kinesis stream name from config
        AppProperties properties = new AppProperties();
        final String dataStreamArn = properties.getProperty("stream.arn");
        LOG.info("Using stream {}", dataStreamArn);

        Properties kinesisConsumerConfig = KinesisStreamInitialiser.getKinesisConfig(parameter, properties);

        // Create Kinesis source
        DataStream<Customer> customerStream = KinesisStreamInitialiser.getKinesisStream(env, kinesisConsumerConfig,
                dataStreamArn);

        customerStream = customerStream
                // Remove all events that aren't CustomerEvent
                .filter(event -> Customer.class.isAssignableFrom(event.getClass()))
                .keyBy(event -> event.getRole())
                .flatMap(new PartitionPreLoadEnrichmentData());

        customerStream.print();
        LOG.info("Reading events from stream {}", parameter.get("InputDataStreamArn", dataStreamArn));

        env.execute();
    }

}
