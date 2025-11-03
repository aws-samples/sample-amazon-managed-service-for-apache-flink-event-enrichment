
# Event Enrichment with Amazon Managed Service for Apache Flink
This Apache Flink code sample application demonstrates common data enrichment patterns for Apache Flink with static reference data stored in Amazon S3.

Note: This guide shows you how to run the Apache Flink application locally on your computer. For production use, we recommend running the application on [Amazon Managed Service for Apache Flink](https://aws.amazon.com/managed-service-apache-flink/).

This code sample application is part of a blog post on [Common streaming data enrichment patterns in Amazon Kinesis Data Analytics for Apache Flink](https://aws.amazon.com/blogs/big-data/common-streaming-data-enrichment-patterns-in-amazon-kinesis-data-analytics-for-apache-flink/).

## Architecture overview

To produce sample data, use the [Kinesis Data Generator](https://github.com/awslabs/amazon-kinesis-data-generator) to generate sample data to a Kinesis stream. The Apache Flink application running on your local Java IDE will consume the data and enrich it with reference data stored in different locations, for example, CSV format files in S3.

![High level architecture to enrich events coming from Kinesis Data Streams with the static reference data stored in S3](src/main/resources/arch.svg)

## Prerequisites
* [An AWS account](https://console.aws.amazon.com/console/home?nc2=h_ct&src=header-signin)
* [Java 11 or later](https://docs.aws.amazon.com/corretto/latest/corretto-11-ug/downloads-list.html)
* [Apache Maven 3.9.6 or later](https://maven.apache.org/)
* [Apache Flink 1.20.0](https://nightlies.apache.org/flink/flink-docs-release-1.20/release-notes/flink-1.20/)

These resources must be manually created:
- Amazon Kinesis data stream 
    - Data stream name: `your-stream-name`
    - Capacity mode: `Provisioned`
    - Number of provisioned shards: 1 or more
- Amazon S3 bucket (for storing the reference data)

## Getting started

### 1. Update the configuration 

Update `src/main/resources/config.properties`:

```properties
stream.arn=your-stream-arn
s3.bucket=your-bucket-name
region=your-aws-region
```

### 2. Set up Kinesis Data Generator 

To generate sample events, set up the Kinesis Data Generator:
1. Follow the instructions at https://awslabs.github.io/amazon-kinesis-data-generator/web/help.html
2. Create the required Cognito user pool

The sample event data in Kinesis Data Generator is generated using the following template:

    {
        "id": "{{random.number(1000)}}",
        "fname":"{{name.firstName}}",
        "lname":"{{name.lastName}}",
        "role":"{{random.arrayElement(["developer","accountant","logistics","front-office","back-office"])}}"
    }

### 3. Build the application 

```bash
mvn clean package
```

This creates a fat JAR with all dependencies at `target/event-data-enrichment-1.0-SNAPSHOT.jar`.

### 4. Run the application locally

The application provides three different approaches for enriching data:

**1. Pre-load reference data in memory (recommended for small datasets)**
```bash
java -cp target/event-data-enrichment-1.0-SNAPSHOT.jar com.amazonaws.ProcessStreamPreLoadReferenceDataInMemory
```

**2. Partition-based pre-loading**
```bash
java -cp target/event-data-enrichment-1.0-SNAPSHOT.jar com.amazonaws.ProcessStreamPartitionPreLoadReferenceData
```

**3. Periodic partition-based pre-loading**
```bash
java -cp target/event-data-enrichment-1.0-SNAPSHOT.jar com.amazonaws.ProcessStreamPeriodicPartitionPreLoadReferenceData
```

## Security
See [CONTRIBUTING](CONTRIBUTING.md#security-issue-notifications) for more information.


## License
This library is licensed under the MIT-0 License. See the [LICENSE](LICENSE) file for details.


## Authors
[Felix John](https://github.com/Madabaru)


