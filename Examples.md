This section provides practical examples for configuring and using iGrafx Kafka Modules in various scenarios. 
These examples guide you through setting up data streams, configuring connectors, and utilizing custom User Defined Functions (UDFs) to enhance data processing within the LiveConnect environment. 
Each example demonstrates how to effectively integrate iGrafx Kafka Modules into your data workflows, enabling powerful transformations and real-time insights.

### Basic ksqlDB example
This initial example offers a quick look at ksqlDB's capabilities for building a pipeline within LiveConnect.
Make sure LiveConnect is running before running this example.

#### Creation of a pipeline


First, use the following command to apply modifications to a **STREAM** on data inserted prior to the creation or display of the STREAM:````sql

````sql
SET 'auto.offset.reset'='earliest';
````

Then create the first stream of the pipeline. It will receive the new messages and in this example will serve as an entry point to the pipeline : 

````sql
CREATE STREAM STEP_1 (
    message VARCHAR,
    message_value INT
) WITH (
    kafka_topic = 'topic_step_1', 
    partitions = 1, 
    value_format = 'AVRO'
);
````
Create the second stream of the pipeline. 
Here, the data to process will come from the ``STEP_1`` stream, and all the events that have a ``message_value`` greater or equal than 1 will be processed. 
The stream will apply an uppercase function to all the message parameters of the processed events.

````sql
CREATE STREAM STEP_2 AS
   SELECT UCASE(one.message) AS upper_message, message_value
   FROM STEP_1 one
   WHERE one.message_value >= 1;
````

Now, create the last stream of the pipeline. 
Data will come from the ``STEP_2`` stream and will apply a lowercase function to all the message parameters 
of the events that have a ``message_value`` greater or equal than 2.

````sql
CREATE STREAM STEP_3 AS
   SELECT LCASE(two.upper_message) AS lower_message
   FROM STEP_2 two
   WHERE two.message_value >= 2;
````

#### Adding data

The pipeline having been created, we can now add data to it.

The following events will be inserted only in the ``STEP_1`` stream, 
but will still be processed throughout the entire pipeline, 
with each stream applying its own transformations and filters.

Add the events with the following code : 

````sql
INSERT INTO STEP_1 (message, message_value) VALUES ('LiVeCoNnEcT', 1);
INSERT INTO STEP_1 (message, message_value) VALUES ('iGrafx', 2);
INSERT INTO STEP_1 (message, message_value) VALUES ('ksqlDB', 0);
````

Now, you can view the values of each stream by using the relevant query in the code below:

````sql
SELECT * FROM STEP_1 EMIT CHANGES;
SELECT * FROM STEP_2 EMIT CHANGES;
SELECT * FROM STEP_3 EMIT CHANGES;
````

You will notice that in ``STEP_1``, the data is represented in the same way as we inserted it.

In ``STEP_2``, only two events appear, the third one being inferior to one, 
is not processed. The message parameter in both events should be in uppercase
as the stream applies an uppercase function on the data it receives.

In ``STEP_3``, only one message is being processed, as it is the only one with a ``message_value`` superior or equal to 2. 
The message parameter of this event should be in lowercase, 
as the stream applies a lowercase function on the data it receives.

>Note that in ksqlDB, data is managed in real time and any new event that arrives at any time in the pipeline will also go through the entire pipeline.
> You can see this if you add a fourth event:

`````sql
INSERT INTO STEP_1 (message, message_value) VALUES ('Hi', 2);
`````
By using the same display requests as before, you will see that the new event goes through each stream, with the respective transformations.


This is a straightforward example of ksql’s capabilities, 
using SQL-like syntax to process data in real time while leveraging the advantages of distributed systems—such as data replication,
scalability, and load balancing—by running ksqlDB on top of Kafka.

### Basic iGrafx Connector example

This is an example on how to send  sending data from Kafka with the **iGrafx Connector** to the **Process360 Live Process Mining** platform.

Make sure LiveConnect is running before running this example.

First of all, create a new iGrafx project within your workgroup.

Then use the following command to apply transformations to a STREAM for data that was inserted before the STREAM's creation or display:

``` 
SET 'auto.offset.reset'='earliest';
```

Next, set up the ksqlDB STREAM that corresponds to the source topic of the connector.
The connector will receive data from the topic associated with this STREAM:
````sql
CREATE STREAM IGRAFX_AVRO (
    dataArray ARRAY<STRUCT<columnID INT, text VARCHAR, quote BOOLEAN>>
) WITH (
    kafka_topic = 'igrafx_avro',
    partitions = 1,
    value_format = 'AVRO'
);
````

And the STREAM associated with the Kafka topic that will receive the **Logging Events** of the connector :
````sql
CREATE STREAM LOGGING (
    EVENT_TYPE VARCHAR,
    IGRAFX_PROJECT VARCHAR,
    EVENT_DATE BIGINT,
    EVENT_SEQUENCE_ID VARCHAR,
    PAYLOAD VARCHAR
) WITH (
    KAFKA_TOPIC='logging_connector_test',
    PARTITIONS=1,
    REPLICAS=1,
    VALUE_FORMAT='AVRO',
    VALUE_AVRO_SCHEMA_FULL_NAME='com.igrafx.IGrafxKafkaLoggingEventsSchema'
);
````

It is now time instantiate the connector.

> In the following command, the values of the ``api.url``, ``api.authUrl``, ``workGroupId``, ``workGroupKey``, ``projectId`` properties must be changed.
> The first four values can be found on the iGrafx Mining platform, in the **OpenAPI** section of the **Workgroup settings**.

> Note that the following command will work in KsqlDB - CLI. 
> To make it work in Kafka-UI, you will have to remove the double escape character from ``csv.escape`` and ``csv.endOfLine``:
> ````aiignore
>'csv.endOfLine' = '\n',
>
>'csv.escape' = '\',
>````

Here is the command to instantiate the connector:

````sql
CREATE SINK CONNECTOR IGrafxConnectorCMLogging WITH (
'connector.class' = 'com.igrafx.kafka.sink.aggregationmain.domain.IGrafxAggregationSinkConnector',
'tasks.max' = '1',
'topics' = 'igrafx_avro',
'api.url' = '???',
'api.authUrl' = '???',
'workGroupId' = '???',
'workGroupKey' = '???',
'projectId' = '???',
'csv.encoding' = 'UTF-8',
'csv.separator' = ',',
'csv.quote' = '"',
'csv.fieldsNumber' = '9',
'csv.header' = 'true',
'csv.defaultTextValue' = 'null',
'retentionTimeInDay' = '100',
'columnMapping.create' = 'true',
'columnMapping.caseIdColumnIndex' = '0',
'columnMapping.activityColumnIndex' = '1',
'columnMapping.timeInformationList' = '{2;dd/MM/yy HH:mm},{3;dd/MM/yy HH:mm}',
'columnMapping.dimensionsInformationList' = '[{"columnIndex": 4, "name": "Country", "isCaseScope": true, "aggregation": "FIRST"},{"columnIndex": 5, "name": "Region", "isCaseScope": false},{"columnIndex": 6, "name": "City", "isCaseScope": false}]',
'columnMapping.metricsInformationList' = '[{"columnIndex": 7, "name": "Price", "unit": "Euros", "isCaseScope": true, "aggregation": "MIN"},{"columnIndex": 8, "name": "DepartmentNumber", "isCaseScope": false}]',
'csv.endOfLine' = '\\n',
'csv.escape' = '\\',
'csv.comment' = '#',
'kafkaLoggingEvents.isLogging' = 'true',
'kafkaLoggingEvents.topic' = 'logging_connector_test',
'threshold.elementNumber' = '20',
'threshold.valuePattern' = '',
'threshold.timeoutInSeconds' = 30,
'bootstrap.servers' = 'broker:29092',
'key.converter' = 'org.apache.kafka.connect.storage.StringConverter',
'value.converter' = 'io.confluent.connect.avro.AvroConverter',
'value.converter.schema.registry.url' = 'http://schema-registry:8081'
);
````
In this setup, the connector will attempt to aggregate 20 basic events as defined by the `threshold.elementNumber` property. 
However, it will send the aggregation to the iGrafx Mining Platform even if fewer events are available, after 30 seconds have passed since the last transmission, based on the `threshold.timeoutInSeconds` property.
This means that if 20 events are not accumulated within 30 seconds, it will still send the available events.

Additionally, the connector will create a **Column Mapping** for the iGrafx Project and will log file-related events in the `logging_connector_test` Kafka topic (configured by the `kafkaLoggingEvents.topic` property).

To disable these features:
- Set `columnMapping.create` to `false` if you do not want the connector to create a Column Mapping for the iGrafx Project.
- Set `kafkaLoggingEvents.isLogging` to `false` if you do not want the connector to log events in a Kafka topic.

**Important:** Currently, if the project associated with the connector already has a column mapping and `columnMapping.create` is set to `true`, the connector will enter a `FAILED` state. 
Ensure that `columnMapping.create` is set to `false` if the target project already has a column mapping.

To add process events to the `igrafx_avro` Kafka topic, use the following command (in this example, there are 51 events):

```
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'A', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:05', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:10', quote := false), STRUCT(columnId := 4, text := 'Germany', quote := false), STRUCT(columnId := 5, text := 'Region1', quote := false), STRUCT(columnId := 6, text := 'Berlin', quote := false), STRUCT(columnId := 7, text := '10', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'B', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:15', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:16', quote := false), STRUCT(columnId := 4, text := 'USA', quote := false), STRUCT(columnId := 5, text := 'Region2', quote := false), STRUCT(columnId := 6, text := 'Washington', quote := false), STRUCT(columnId := 7, text := '20', quote := false), STRUCT(columnId := 8, text := '16', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'C', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:16', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:17', quote := false), STRUCT(columnId := 4, text := 'France', quote := false), STRUCT(columnId := 5, text := 'Region3', quote := false), STRUCT(columnId := 6, text := 'Paris', quote := false), STRUCT(columnId := 7, text := '20', quote := false), STRUCT(columnId := 8, text := '56', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'D', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:26', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:27', quote := false), STRUCT(columnId := 4, text := 'Italy', quote := false), STRUCT(columnId := 5, text := 'Region4', quote := false), STRUCT(columnId := 6, text := 'Rome', quote := false), STRUCT(columnId := 7, text := '30', quote := false), STRUCT(columnId := 8, text := '47', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'E', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:29', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:31', quote := false), STRUCT(columnId := 4, text := 'Germany', quote := false), STRUCT(columnId := 5, text := 'Region5', quote := false), STRUCT(columnId := 6, text := 'Berlin', quote := false), STRUCT(columnId := 7, text := '50', quote := false), STRUCT(columnId := 8, text := '20', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'F', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:29', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:31', quote := false), STRUCT(columnId := 4, text := 'Italy', quote := false), STRUCT(columnId := 5, text := 'Region6', quote := false), STRUCT(columnId := 6, text := 'Rome', quote := false), STRUCT(columnId := 7, text := '50', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'G', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:31', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:32', quote := false), STRUCT(columnId := 4, text := 'France', quote := false), STRUCT(columnId := 5, text := 'Region7', quote := false), STRUCT(columnId := 6, text := 'Paris', quote := false), STRUCT(columnId := 7, text := '60', quote := false), STRUCT(columnId := 8, text := '40', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'H', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:32', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:33', quote := false), STRUCT(columnId := 4, text := 'Germany', quote := false), STRUCT(columnId := 5, text := 'Region8', quote := false), STRUCT(columnId := 6, text := 'Berlin', quote := false), STRUCT(columnId := 7, text := '45', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'I', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:33', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:34', quote := false), STRUCT(columnId := 4, text := 'France', quote := false), STRUCT(columnId := 5, text := 'Region9', quote := false), STRUCT(columnId := 6, text := 'Paris', quote := false), STRUCT(columnId := 7, text := '10', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'J', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:34', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:35', quote := false), STRUCT(columnId := 4, text := 'Spain', quote := false), STRUCT(columnId := 5, text := 'Region10', quote := false), STRUCT(columnId := 6, text := 'Madrid', quote := false), STRUCT(columnId := 7, text := '20', quote := false), STRUCT(columnId := 8, text := '19', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'K', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:35', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:36', quote := false), STRUCT(columnId := 4, text := 'Canada', quote := false), STRUCT(columnId := 5, text := 'Region11', quote := false), STRUCT(columnId := 6, text := 'Ottawa', quote := false), STRUCT(columnId := 7, text := '30', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'L', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:36', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:37', quote := false), STRUCT(columnId := 4, text := 'USA', quote := false), STRUCT(columnId := 5, text := 'Region12', quote := false), STRUCT(columnId := 6, text := 'Washington', quote := false), STRUCT(columnId := 7, text := '40', quote := false), STRUCT(columnId := 8, text := '16', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'M', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:37', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:38', quote := false), STRUCT(columnId := 4, text := 'USA', quote := false), STRUCT(columnId := 5, text := 'Region13', quote := false), STRUCT(columnId := 6, text := 'Washington', quote := false), STRUCT(columnId := 7, text := '50', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'N', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:38', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:39', quote := false), STRUCT(columnId := 4, text := 'Canada', quote := false), STRUCT(columnId := 5, text := 'Region14', quote := false), STRUCT(columnId := 6, text := 'Ottawa', quote := false), STRUCT(columnId := 7, text := '20', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'O', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:39', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:40', quote := false), STRUCT(columnId := 4, text := 'Italy', quote := false), STRUCT(columnId := 5, text := 'Region15', quote := false), STRUCT(columnId := 6, text := 'Rome', quote := false), STRUCT(columnId := 7, text := '30', quote := false), STRUCT(columnId := 8, text := '84', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'P', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:40', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:41', quote := false), STRUCT(columnId := 4, text := 'Canada', quote := false), STRUCT(columnId := 5, text := 'Region16', quote := false), STRUCT(columnId := 6, text := 'Ottawa', quote := false), STRUCT(columnId := 7, text := '40', quote := false), STRUCT(columnId := 8, text := '74', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'Q', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:41', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:42', quote := false), STRUCT(columnId := 4, text := 'Italy', quote := false), STRUCT(columnId := 5, text := 'Region17', quote := false), STRUCT(columnId := 6, text := 'Rome', quote := false), STRUCT(columnId := 7, text := '50', quote := false), STRUCT(columnId := 8, text := '75', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'R', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:42', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:43', quote := false), STRUCT(columnId := 4, text := 'Canada', quote := false), STRUCT(columnId := 5, text := 'Region18', quote := false), STRUCT(columnId := 6, text := 'Ottawa', quote := false), STRUCT(columnId := 7, text := '20', quote := false), STRUCT(columnId := 8, text := '60', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'S', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:43', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:44', quote := false), STRUCT(columnId := 4, text := 'Germany', quote := false), STRUCT(columnId := 5, text := 'Region19', quote := false), STRUCT(columnId := 6, text := 'Berlin', quote := false), STRUCT(columnId := 7, text := '20', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'T', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:44', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:45', quote := false), STRUCT(columnId := 4, text := 'Canada', quote := false), STRUCT(columnId := 5, text := 'Region20', quote := false), STRUCT(columnId := 6, text := 'Ottawa', quote := false), STRUCT(columnId := 7, text := '10', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'U', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:45', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:46', quote := false), STRUCT(columnId := 4, text := 'USA', quote := false), STRUCT(columnId := 5, text := 'Region21', quote := false), STRUCT(columnId := 6, text := 'Washington', quote := false), STRUCT(columnId := 7, text := '30', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'V', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:46', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:47', quote := false), STRUCT(columnId := 4, text := 'Canada', quote := false), STRUCT(columnId := 5, text := 'Region22', quote := false), STRUCT(columnId := 6, text := 'Ottawa', quote := false), STRUCT(columnId := 7, text := '40', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'W', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:47', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:48', quote := false), STRUCT(columnId := 4, text := 'Canada', quote := false), STRUCT(columnId := 5, text := 'Region23', quote := false), STRUCT(columnId := 6, text := 'Ottawa', quote := false), STRUCT(columnId := 7, text := '50', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'X', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:48', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:49', quote := false), STRUCT(columnId := 4, text := 'Germany', quote := false), STRUCT(columnId := 5, text := 'Region24', quote := false), STRUCT(columnId := 6, text := 'Berlin', quote := false), STRUCT(columnId := 7, text := '40', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'Y', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:49', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:50', quote := false), STRUCT(columnId := 4, text := 'Spain', quote := false), STRUCT(columnId := 5, text := 'Region25', quote := false), STRUCT(columnId := 6, text := 'Madrid', quote := false), STRUCT(columnId := 7, text := '20', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'Z', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:50', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:51', quote := false), STRUCT(columnId := 4, text := 'France', quote := false), STRUCT(columnId := 5, text := 'Region26', quote := false), STRUCT(columnId := 6, text := 'Paris', quote := false), STRUCT(columnId := 7, text := '10', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'A', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:05', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:10', quote := false), STRUCT(columnId := 4, text := 'France', quote := false), STRUCT(columnId := 5, text := 'Region27', quote := false), STRUCT(columnId := 6, text := 'Paris', quote := false), STRUCT(columnId := 7, text := '10', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'B', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:15', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:16', quote := false), STRUCT(columnId := 4, text := 'Spain', quote := false), STRUCT(columnId := 5, text := 'Region28', quote := false), STRUCT(columnId := 6, text := 'Madrid', quote := false), STRUCT(columnId := 7, text := '30', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'C', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:16', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:17', quote := false), STRUCT(columnId := 4, text := 'Germany', quote := false), STRUCT(columnId := 5, text := 'Region29', quote := false), STRUCT(columnId := 6, text := 'Berlin', quote := false), STRUCT(columnId := 7, text := '20', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'D', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:26', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:27', quote := false), STRUCT(columnId := 4, text := 'USA', quote := false), STRUCT(columnId := 5, text := 'Region30', quote := false), STRUCT(columnId := 6, text := 'Washington', quote := false), STRUCT(columnId := 7, text := '40', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'E', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:29', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:31', quote := false), STRUCT(columnId := 4, text := 'Italy', quote := false), STRUCT(columnId := 5, text := 'Region31', quote := false), STRUCT(columnId := 6, text := 'Rome', quote := false), STRUCT(columnId := 7, text := '10', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'F', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:29', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:31', quote := false), STRUCT(columnId := 4, text := 'France', quote := false), STRUCT(columnId := 5, text := 'Region32', quote := false), STRUCT(columnId := 6, text := 'Paris', quote := false), STRUCT(columnId := 7, text := '80', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'G', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:31', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:32', quote := false), STRUCT(columnId := 4, text := 'Spain', quote := false), STRUCT(columnId := 5, text := 'Region33', quote := false), STRUCT(columnId := 6, text := 'Madrid', quote := false), STRUCT(columnId := 7, text := '40', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'H', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:32', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:33', quote := false), STRUCT(columnId := 4, text := 'USA', quote := false), STRUCT(columnId := 5, text := 'Region34', quote := false), STRUCT(columnId := 6, text := 'Washington', quote := false), STRUCT(columnId := 7, text := '30', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'I', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:33', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:34', quote := false), STRUCT(columnId := 4, text := 'Italy', quote := false), STRUCT(columnId := 5, text := 'Region35', quote := false), STRUCT(columnId := 6, text := 'Rome', quote := false), STRUCT(columnId := 7, text := '40', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'J', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:34', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:35', quote := false), STRUCT(columnId := 4, text := 'Germany', quote := false), STRUCT(columnId := 5, text := 'Region36', quote := false), STRUCT(columnId := 6, text := 'Berlin', quote := false), STRUCT(columnId := 7, text := '20', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'K', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:35', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:36', quote := false), STRUCT(columnId := 4, text := 'France', quote := false), STRUCT(columnId := 5, text := 'Region37', quote := false), STRUCT(columnId := 6, text := 'Paris', quote := false), STRUCT(columnId := 7, text := '20', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'L', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:36', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:37', quote := false), STRUCT(columnId := 4, text := 'Canada', quote := false), STRUCT(columnId := 5, text := 'Region38', quote := false), STRUCT(columnId := 6, text := 'Ottawa', quote := false), STRUCT(columnId := 7, text := '40', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'M', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:37', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:38', quote := false), STRUCT(columnId := 4, text := 'Spain', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Madrid', quote := false), STRUCT(columnId := 7, text := '40', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'N', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:38', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:39', quote := false), STRUCT(columnId := 4, text := 'Spain', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Madrid', quote := false), STRUCT(columnId := 7, text := '60', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'O', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:39', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:40', quote := false), STRUCT(columnId := 4, text := 'USA', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Washington', quote := false), STRUCT(columnId := 7, text := '70', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'P', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:40', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:41', quote := false), STRUCT(columnId := 4, text := 'Spain', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Madrid', quote := false), STRUCT(columnId := 7, text := '10', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'Q', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:41', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:42', quote := false), STRUCT(columnId := 4, text := 'Spain', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Madrid', quote := false), STRUCT(columnId := 7, text := '30', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'R', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:42', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:43', quote := false), STRUCT(columnId := 4, text := 'France', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Paris', quote := false), STRUCT(columnId := 7, text := '20', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'S', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:43', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:44', quote := false), STRUCT(columnId := 4, text := 'Italy', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Rome', quote := false), STRUCT(columnId := 7, text := '30', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'T', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:44', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:45', quote := false), STRUCT(columnId := 4, text := 'France', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Paris', quote := false), STRUCT(columnId := 7, text := '40', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'U', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:45', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:46', quote := false), STRUCT(columnId := 4, text := 'Spain', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Madrid', quote := false), STRUCT(columnId := 7, text := '50', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'V', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:46', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:47', quote := false), STRUCT(columnId := 4, text := 'Germany', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Berlin', quote := false), STRUCT(columnId := 7, text := '10', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'X', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:47', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:49', quote := false), STRUCT(columnId := 4, text := 'Germany', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Berlin', quote := false), STRUCT(columnId := 7, text := '30', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'Y', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:49', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:50', quote := false), STRUCT(columnId := 4, text := 'Spain', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Madrid', quote := false), STRUCT(columnId := 7, text := '10', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
INSERT INTO IGRAFX_AVRO (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '5', quote := false), STRUCT(columnId := 1, text := 'Z', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:50', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:51', quote := false), STRUCT(columnId := 4, text := 'France', quote := false), STRUCT(columnId := 5, text := 'Region39', quote := false), STRUCT(columnId := 6, text := 'Paris', quote := false), STRUCT(columnId := 7, text := '50', quote := false), STRUCT(columnId := 8, text := '10', quote := false)]);
````
The connector will process this data and create three CSV files to send to the iGrafx Mining Platform. It will generate two files with 20 events each and, 30 seconds later, a final file containing 11 events. These files should then be added to the project on the platform.

You can check the Logging Events sent by the connector with the command :
````
SELECT * FROM LOGGING EMIT CHANGES;
````

Finally, you can drop the connector with the command :

````
DROP CONNECTOR IGrafxConnectorCMLogging;
````

### Full data pipeline example

In this example, we will create a full data pipeline to run on Liveconnect.

The original data comes from two sources provided as **2 separate CSV files**, which have a common column.

The illustrated use case comes from the IT ticketing domain, where ServiceNow manages end-user tickets and Jira tracks the related technical issues submitted to developers or technical staff.

#### Data Pipeline Overview
![data_pipeline](imgs/datapipeline_schema.png)

#### Source Files

The 2 source files can be found under the path ``/examples``.

The `jira_0_stream.csv` file should be placed in the `sources/input/jira` folder of the **Liveconnect** module, 
while the `snow_0_stream.csv` file should go in the `sources/input/snow` folder of the same module.

#### Connectors and UDF Installation

Two different connectors will be required for this test: one is a custom iGrafx connector used to send data from Kafka to a process mining platform, and the other is used to fetch data from CSV files into Kafka.

Liveconnect requires the JARs of both connectors and the JAR containing the custom UDFs to use them.

#### Connector for Process Mining Platform
You can install the first connector by following the steps outlined in the [iGrafx connector](#igrafx-aggregation-main-aggregation-and-igrafx-sink-connector) section of this document.

#### Connector for CSV Files
The second connector can be retrieved from the [Confluent Hub](https://www.confluent.io/hub/), where a variety of connectors for common data sources are available.

The connector is named `SpoolDirCsvSourceConnector`. You can download it by clicking the Download button on [this page](https://www.confluent.io/hub/jcustenborder/kafka-connect-spooldir), which will provide a ZIP archive containing the connector, among other files.

After downloading, extract the contents of the archive and place them in the `docker-compose/connect-plugins` folder of the Liveconnect project.

#### Custom UDFs
You can install the custom UDFs by following the steps described in the [iGrafx UDFs](#igrafx-udfs) section of this document.


### 1. Source Connectors
Launch Liveconnect with the connectors JARs and the Jira/Snow files placed in the appropriate folders. Once it is running, enter the following requests using ksql (either via the ksql CLI or a graphical UI).

**Important:** The two connectors created below must have at least one file to load into Kafka upon creation. Otherwise, the connector creation will return an error.

 Creation of the Connector for the Jira File:

```
CREATE SOURCE CONNECTOR jira_k WITH (
 'connector.class' = 'com.github.jcustenborder.kafka.connect.spooldir.SpoolDirCsvSourceConnector',
 'key.converter' = 'io.confluent.connect.avro.AvroConverter',
 'key.converter.schema.registry.url' = 'http://schema-registry:8081',
 'tasks.max'= '1',
 'topic'= 'jira_k',
 'cleanup.policy'= 'MOVE',
 'input.path'= '/data/jira',
 'finished.path'= '/data/processed',
 'error.path'= '/data/error',
 'input.file.pattern'= '^jira_._stream\.csv$',
 'halt.on.error'= 'false',
 'file.buffer.size.bytes'= '1000000',
 'schema.generation.enabled'= 'true',
 'schema.generation.key.fields'= 'Number',
 'schema.generation.key.name'= 'jira_key',
 'schema.generation.value.name'= 'jira_value',
 'csv.keep.carriage.return'= 'false',
 'csv.null.field.indicator'= 'BOTH',
 'csv.first.row.as.header'= 'true',
 'csv.case.sensitive.field.names'= 'true'
);
```
This connector reads all files matching the `^jira_._stream\.csv$` pattern located in the `/data/jira` folder. After processing a file, it is moved to either the `/data/processed` folder or the `/data/error` folder, depending on the success of the operation. The data from the processed files is stored in the `jira_k` Kafka topic. In this example, the connector loads data from the `jira_0_stream.csv` file into the corresponding Kafka topic.

Creation of the Connector for the Snow File:

```
CREATE SOURCE CONNECTOR snow_k WITH (
 'connector.class' = 'com.github.jcustenborder.kafka.connect.spooldir.SpoolDirCsvSourceConnector',
 'key.converter' = 'io.confluent.connect.avro.AvroConverter',
 'key.converter.schema.registry.url' = 'http://schema-registry:8081',
 'tasks.max'= '1',
 'topic'= 'snow_k',
 'cleanup.policy'= 'MOVE',
 'input.path'= '/data/snow',
 'finished.path'= '/data/processed',
 'error.path'= '/data/error',
 'input.file.pattern'= '^snow_._stream\.csv$',
 'halt.on.error'= 'false',
 'file.buffer.size.bytes'= '1000000',
 'schema.generation.enabled'= 'true',
 'schema.generation.key.fields'= 'Number',
 'schema.generation.key.name'= 'snow_key',
 'schema.generation.value.name'= 'snow_value',
 'csv.keep.carriage.return'= 'false',
 'csv.null.field.indicator'= 'BOTH',
 'csv.first.row.as.header'= 'true',
 'csv.case.sensitive.field.names'= 'true'
);
```
This connector reads all files matching the `^snow_._stream\.csv$` pattern located in the `/data/snow` folder. After processing a file, it is moved to either the `/data/processed` folder or the `/data/error` folder, depending on the success of the operation. The data from the processed files is stored in the `snow_k` Kafka topic. In this example, the connector loads data from the `snow_0_stream.csv` file into the corresponding Kafka topic.

### 2. Streams and Data Transformation
Let us create the necessary Streams on top of Kafka topics.

To do that, we create a ksqlDB stream on top of the Kafka topic that has been created by the Jira Connector:
```
CREATE STREAM JIRA_00
 WITH (
 KAFKA_TOPIC='jira_k',
 PARTITIONS=1,
 REPLICAS=1,
 VALUE_FORMAT='AVRO'
 );
 
SELECT * FROM JIRA_00 EMIT CHANGES;
```
And another ksqlDB stream on top of the Kafka topic created by the Snow Connector:
```
CREATE STREAM SNOW_00
 WITH (
 KAFKA_TOPIC='snow_k',
 PARTITIONS=1,
 REPLICAS=1,
 VALUE_FORMAT='AVRO'
 );
 
SELECT * FROM SNOW_00 EMIT CHANGES;
```
Now we remove the unwanted columns and transform the dates.

First we remove the unwanted Jira columns, and transform the dates:
```
CREATE STREAM JIRA_01 AS
SELECT
    JIRA_KEY,
    JIRA_ID,
    IMPACT AS JIRA_IMPACT,
    TIMESTAMPTOSTRING(STRINGTOTIMESTAMP(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(CREATION, 'september', '09'), 'january', '01'), 'february', '02'), 'mars', '03'), 'april', '04'), 'may', '05'), 'june', '06'), 'july', '07'), 'august', '08'), 'october', '10'), 'november', '11'), 'december', '12') ,'d M y H:m'), 'dd-MM-yyyy HH:mm:ss' ) AS JIRA_CREATION,
    TIMESTAMPTOSTRING(STRINGTOTIMESTAMP(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(UPDATED, 'september', '09'), 'january', '01'), 'february', '02'), 'mars', '03'), 'april', '04'), 'may', '05'), 'june', '06'), 'july', '07'), 'august', '08'), 'october', '10'), 'november', '11'), 'december', '12') ,'d M y H:m'), 'dd-MM-yyyy HH:mm:ss' ) AS JIRA_UPDATED,
    TIMESTAMPTOSTRING(STRINGTOTIMESTAMP(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(RESOLVED, 'september', '09'), 'january', '01'), 'february', '02'), 'mars', '03'), 'april', '04'), 'may', '05'), 'june', '06'), 'july', '07'), 'august', '08'), 'october', '10'), 'november', '11'), 'december', '12') ,'d M y H:m'), 'dd-MM-yyyy HH:mm:ss' ) AS JIRA_RESOLVED,
    NUMBER AS JIRA_NUMBER
FROM JIRA_00
EMIT CHANGES;
 
SELECT * FROM JIRA_01 EMIT CHANGES;
```

Now we remove the unwanted Snow columns, and transform the dates:
```
CREATE STREAM SNOW_01 AS
SELECT
    NUMBER AS SNOW_NUMBER,
    PRIORITY AS SNOW_PRIORITY,
    TICKET_STATUS AS SNOW_TICKET_STATUS,
    UPDATED AS SNOW_UPDATED,
    DATE_LAST_MODIF AS SNOW_DATE_LAST_MODIF,
    DATE_END_HOUR AS SNOW_DATE_END_HOUR,
    DATE_HAPPENING_HOUR AS SNOW_DATE_HAPPENING_HOUR
FROM SNOW_00
EMIT CHANGES;
 
SELECT * FROM SNOW_01 EMIT CHANGES;
```
The dates in both the ``JIRA_01`` and ``SNOW_01`` are now coherent as they have the same format.

We must now do a **JOIN** between the Jira and Snow streams.

A **left join** is then performed on the `JIRA_NUMBER` and `SNOW_NUMBER` columns of the `JIRA_01` and `SNOW_01` streams.

Because of the left join, events with a `JIRA_NUMBER` value that do not match any `SNOW_NUMBER` value are discarded, while events with a `SNOW_NUMBER` value that do not correspond to any `JIRA_NUMBER` still appear but have null values for the Jira fields.

In ksqlDB, a `WITHIN` clause is required when joining two streams. Events from the two streams will only match if their `NUMBER` values are equal and if they occur within the same time interval (600 minutes in this case, based on the records' timestamps).

For more information on joining collections in ksqlDB, see the [ksqlDB documentation on joins](https://docs.confluent.io/platform/current/ksqldb/developer-guide/joins/join-streams-and-tables.html).

```
CREATE STREAM SNOW_JIRA_00 AS
SELECT
    snow.SNOW_NUMBER,
    SNOW_PRIORITY,
    SNOW_TICKET_STATUS,
    SNOW_UPDATED,
    SNOW_DATE_LAST_MODIF,
    SNOW_DATE_END_HOUR,
    SNOW_DATE_HAPPENING_HOUR,
    jira.JIRA_KEY,
    JIRA_ID,
    JIRA_IMPACT,
    JIRA_CREATION,
    JIRA_UPDATED,
    JIRA_RESOLVED,
    jira.JIRA_NUMBER
FROM SNOW_01 snow
LEFT JOIN JIRA_01 jira WITHIN 600 MINUTES ON snow.SNOW_NUMBER = jira.JIRA_NUMBER
EMIT CHANGES;
 
SELECT * FROM SNOW_JIRA_00 EMIT CHANGES;
```
Now it's time to apply a **transposition** function to the data. This function is implemented as a User Defined Function (UDF) and was specifically created to support iGrafx's data processing needs. You can get more information about this function by running the following command:
````
DESCRIBE FUNCTION igrafx_transposition;
````

The next two streams, `TRANSPOSE1_JIRA` and `TRANSPOSE1_SNOW`, are not yet invoking the UDF but are instead preparing the data for it. The UDF expects the following format for its parameter:

`STRUCT<TASK VARCHAR(STRING), TIME VARCHAR(STRING)>`

Here, we create the `TRANSPOSE1_JIRA` and `TRANSPOSE1_SNOW` streams:

```
CREATE STREAM TRANSPOSE1_JIRA AS
SELECT
    SNOW_NUMBER,
    ARRAY[
        STRUCT(task := 'jira_Creation', time := JIRA_CREATION),
        STRUCT(task := 'jira_Updated', time := JIRA_UPDATED),
        STRUCT(task := 'jira_Resolved', time := JIRA_RESOLVED)
    ] AS steps,
    SNOW_PRIORITY,
    SNOW_TICKET_STATUS,
    SNOW_UPDATED,
    SNOW_DATE_LAST_MODIF,
    SNOW_DATE_END_HOUR,
    SNOW_DATE_HAPPENING_HOUR,
    JIRA_KEY,
    JIRA_ID,
    JIRA_IMPACT
FROM SNOW_JIRA_00
EMIT CHANGES;
 
SELECT * FROM TRANSPOSE1_JIRA EMIT CHANGES;
```

```
CREATE STREAM TRANSPOSE1_SNOW AS
SELECT
    SNOW_NUMBER,
    ARRAY[
        STRUCT(task := 'Snow_Updated', time := SNOW_UPDATED),
        STRUCT(task := 'Snow_Date_last_modif', time := SNOW_DATE_LAST_MODIF),
        STRUCT(task := 'Snow_Date_end_hour', time := SNOW_DATE_END_HOUR),
        STRUCT(task := 'Snow_Date_happening_hour', time := SNOW_DATE_HAPPENING_HOUR)
    ] AS steps,
    SNOW_PRIORITY,
    SNOW_TICKET_STATUS,
    SNOW_UPDATED,
    SNOW_DATE_LAST_MODIF,
    SNOW_DATE_END_HOUR,
    SNOW_DATE_HAPPENING_HOUR
FROM SNOW_01
EMIT CHANGES;
 
SELECT * FROM TRANSPOSE1_SNOW EMIT CHANGES;
```
Note that in this case, the `TRANSPOSE1_JIRA` stream prepares the dates for Jira events that have a corresponding `NUMBER` in the Snow data, while the `TRANSPOSE1_SNOW` stream prepares the dates for every Snow event.

We can now call the UDF for the Jira dates:
````
CREATE STREAM TRANSPOSE2_JIRA AS
SELECT
    SNOW_NUMBER,
    igrafx_transposition(steps) AS steps,
    SNOW_PRIORITY,
    SNOW_TICKET_STATUS
FROM TRANSPOSE1_JIRA
EMIT CHANGES;
 
SELECT * FROM TRANSPOSE2_JIRA EMIT CHANGES;
````
And the UDF for the Snow dates:

```
CREATE STREAM TRANSPOSE2_SNOW AS
SELECT
    SNOW_NUMBER,
    igrafx_transposition(steps) AS steps,
    SNOW_PRIORITY,
    SNOW_TICKET_STATUS
FROM TRANSPOSE1_SNOW
EMIT CHANGES;
 
SELECT * FROM TRANSPOSE2_SNOW EMIT CHANGES;
```
Since the UDF returns data in a single column with the format `STRUCT<TASK VARCHAR(STRING), TIME VARCHAR(STRING)>`, we now extract the `TASK` and `TIME` fields into separate columns for both Jira and Snow data.

```
CREATE STREAM SNOW_JIRA_01 AS
SELECT
    SNOW_NUMBER,
    steps->TASK ,
    steps->TIME,
    SNOW_PRIORITY AS PRIORITY,
    SNOW_TICKET_STATUS AS TICKET_STATUS
FROM TRANSPOSE2_JIRA
EMIT CHANGES;
 
SELECT * FROM SNOW_JIRA_01 EMIT CHANGES;
```

```

CREATE STREAM SNOW_JIRA_02 AS
SELECT
    SNOW_NUMBER,
    steps->TASK ,
    steps->TIME,
    SNOW_PRIORITY AS PRIORITY,
    SNOW_TICKET_STATUS AS TICKET_STATUS
FROM TRANSPOSE2_SNOW
PARTITION BY SNOW_NUMBER
EMIT CHANGES;
 
SELECT * FROM SNOW_JIRA_02 EMIT CHANGES;
```
Now, Jira and Snow data can be merged together, with both of them adding information about their related dates.

````
CREATE STREAM SNOW_JIRA_UNION_00 (
    SNOW_NUMBER VARCHAR KEY,
    TASK VARCHAR,
    TIME VARCHAR,
    PRIORITY VARCHAR,
    TICKET_STATUS VARCHAR
) WITH (
    kafka_topic='SNOW_JIRA_UNION_00',
    partitions=1,
    value_format='avro'
);
 
insert INTO SNOW_JIRA_UNION_00 SELECT * FROM SNOW_JIRA_02 EMIT CHANGES;
 
insert INTO SNOW_JIRA_UNION_00 SELECT * FROM SNOW_JIRA_01 EMIT CHANGES;
 
SELECT * FROM SNOW_JIRA_UNION_00 EMIT CHANGES;
`````

### 3. Sending data to the iGrafx Mining platform

The last stream is used to prepare the data for the connector in the correct format.

````
CREATE STREAM IGRAFX_00
WITH (kafka_topic = 'igrafx_00', partitions = 1, value_format = 'AVRO')
AS
SELECT
    SNOW_NUMBER,
    ARRAY[
        STRUCT(columnId := 0, text := SNOW_NUMBER, quote := false),
        STRUCT(columnId := 1, text := TASK , quote := false),
        STRUCT(columnId := 2, text := TIME , quote := false),
        STRUCT(columnId := 3, text := PRIORITY, quote := false),
        STRUCT(columnId := 4, text := TICKET_STATUS, quote := false)
    ] AS dataArray
FROM SNOW_JIRA_UNION_00
EMIT CHANGES;
 
SELECT * FROM IGRAFX_00 EMIT CHANGES;
`````
> In the following command, the values of the ``api.url``, ``api.authUrl``, ``workGroupId``, ``workGroupKey``, ``projectId`` properties must be changed.
> The first four values can be found on the iGrafx Mining platform, in the **OpenAPI** section of the **Workgroup settings**.

> Note that the following command will work in KsqlDB - CLI.
> To make it work in Kafka-UI, you will have to remove the double escape character from ``csv.escape`` and ``csv.endOfLine``:
> ````aiignore
>'csv.endOfLine' = '\n',
>
>'csv.escape' = '\',
>````
We can now create the final element of the pipeline with the following command:
````
CREATE SINK CONNECTOR IGrafxConnectorCM WITH (
 'connector.class' = 'com.igrafx.kafka.sink.aggregationmain.domain.IGrafxAggregationSinkConnector',
 'tasks.max' = '1',
 'topics' = 'igrafx_00',
 'api.url' = '???',
 'api.authUrl' = '???',
 'workGroupId' = '???',
 'workGroupKey' = '???',
 'projectId' = '???',
 'csv.encoding' = 'UTF-8',
 'csv.separator' = ';',
 'csv.quote' = '"',
 'csv.fieldsNumber' = '5',
 'csv.header' = 'true',
 'csv.defaultTextValue' = '',
 'retentionTimeInDay' = '100',
 'columnMapping.create' = 'true',
 'columnMapping.caseIdColumnIndex' = '0',
 'columnMapping.activityColumnIndex' = '1',
 'columnMapping.timeInformationList' = '{2;dd-MM-yyyy HH:mm:ss}',
 'columnMapping.dimensionsInformationList' = '[{"columnIndex": 3, "name": "PRIORITY", "isCaseScope": true, "aggregation": "FIRST"},{"columnIndex": 4, "name": "TICKET_STATUS", "isCaseScope": true, "aggregation": "FIRST"}]',
 'csv.endOfLine' = '\\n',
 'csv.escape' = '\\',
 'csv.comment' = '#',
 'threshold.elementNumber' = '6575',
 'threshold.timeoutInSeconds' = 20,
 'bootstrap.servers' = 'broker:29092',
 'key.converter' = 'org.apache.kafka.connect.storage.StringConverter',
 'value.converter' = 'io.confluent.connect.avro.AvroConverter',
 'value.converter.schema.registry.url' = 'http://schema-registry:8081'
);
````
As there are less than 6575 events, the timeout threshold will be used, and the data will be sent to the Process Mining Platform after 20 seconds. 


### Aggregation Connector Examples
For the following 2 examples the **``threshold.valuePattern``** property is not set, so the aggregation is only made according to the **``threshold.elementNumber``** and **``threshold.timeoutInSeconds``** properties.

#### Example 1
First, start by using the following command to apply modifications of a STREAM on data inserted before the creation or display of the STREAM :

``` 
SET 'auto.offset.reset'='earliest';
```

In this first example, we will simply aggregate messages with a single column of type :

``` 
line VARCHAR
```

Therefore, the first command to write in ksqlDB creates the STREAM that will feed the aggregation connector with data :

``` 
CREATE STREAM INPUT_DATA (
	line VARCHAR
) WITH (
	KAFKA_TOPIC='aggregation_input', 
	PARTITIONS=1, 
	REPLICAS=1, 
	VALUE_FORMAT='AVRO'
);
```

We then add a STREAM over the output topic to manipulate the aggregated data
Remember to use : **aggregationColumnName** ``ARRAY<STRUCT<...[INPUT_DATA columns]...>>`` :

``` 
CREATE STREAM OUTPUT_DATA (
	LINEAG ARRAY<STRUCT<LINE VARCHAR>>
) WITH (
	KAFKA_TOPIC='aggregation_output', 
	PARTITIONS=1, 
	REPLICAS=1, 
	VALUE_FORMAT='AVRO'
);
```

We can then create the connector with the correct **``aggregationColumnName``** :

``` 
CREATE SINK CONNECTOR AggregationConnectorTest WITH (
    'connector.class' = 'com.igrafx.kafka.sink.aggregation.adapters.AggregationSinkConnector', 
    'tasks.max' = '1',
    'topics' = 'aggregation_input',
    'topicOut' = 'aggregation_output',
    'aggregationColumnName' = 'LINEAG',
    'threshold.elementNumber' = '6',
    'threshold.timeoutInSeconds' = '30',
    'bootstrap.servers' = 'broker:29092',
    'key.converter' = 'org.apache.kafka.connect.storage.StringConverter',
    'value.converter' = 'io.confluent.connect.avro.AvroConverter',
    'value.converter.schema.registry.url' = 'http://schema-registry:8081'
);
```

And insert new data to aggregate :

``` 
INSERT INTO INPUT_DATA (line) VALUES ('2020-06-16T04;1;appli1;Start');
INSERT INTO INPUT_DATA (line) VALUES ('2020-06-16T04;1;appli1;event1');
INSERT INTO INPUT_DATA (line) VALUES ('2020-06-16T04;1;appli1;End');
INSERT INTO INPUT_DATA (line) VALUES ('2020-06-16T04;2;appli2;Start');
INSERT INTO INPUT_DATA (line) VALUES ('2020-06-16T04;2;appli2;event2');
INSERT INTO INPUT_DATA (line) VALUES ('2020-06-16T04;2;appli2;End');
INSERT INTO INPUT_DATA (line) VALUES ('2020-06-16T04;3;appli3;Start');
```

The *``OUTPUT_DATA``* STREAM contains the results of the aggregation, results which we can display via :

``` 
SELECT * FROM OUTPUT_DATA EMIT CHANGES;
```

To then break down the generated ``STRUCT`` and only manipulate an ``ARRAY<VARCHAR>``, we can use the following command 
> This is only possible with the versions 0.17.0 or higher of ksqlDB :

``` 
CREATE STREAM CORRECT_DATA AS SELECT transform(LINEAG, s => s->LINE) AS LINEAG FROM OUTPUT_DATA EMIT CHANGES;
```

Furthermore, we can display its results with :

``` 
SELECT * FROM CORRECT_DATA EMIT CHANGES;
```

With this example, the data in the **``INPUT_DATA``** STREAM corresponds to :

|             LINE              |                                                                                        
|:-----------------------------:|
| 2020-06-16T04;1;appli1;Start  | 
| 2020-06-16T04;1;appli1;event1 |
|  2020-06-16T04;1;appli1;End   |
| 2020-06-16T04;2;appli2;Start  |
| 2020-06-16T04;2;appli2;event2 |
|  2020-06-16T04;2;appli2;End   |
| 2020-06-16T04;3;appli3;Start  | 

After the aggregation, the result in the **OUTPUT_DATA** STREAM should be as follows 
>The second row only appears after 30 seconds, which corresponds to the **threshold.timeoutInSeconds** property :

|                                                                                                            LINEAG                                                                                                            |                                                                                        
|:----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------:|
| [{LINE=2020-06-16T04;1;appli1;Start}, {LINE=2020-06-16T04;1;appli1;event1}, {LINE=2020-06-16T04;1;appli1;End}, {LINE=2020-06-16T04;2;appli2;Start}, {LINE=2020-06-16T04;2;appli2;event2}, {LINE=2020-06-16T04;2;appli2;End}] | 
|                                                                                            [{LINE=2020-06-16T04;3;appli3;Start}]                                                                                             |

And the result in the **``CORRECT_DATA``** STREAM should be :

|                                                                                       LINEAG                                                                                       |                                                                                        
|:----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------:|
| [2020-06-16T04;1;appli1;Start, 2020-06-16T04;1;appli1;event1, 2020-06-16T04;1;appli1;End, 2020-06-16T04;2;appli2;Start, 2020-06-16T04;2;appli2;event2, 2020-06-16T04;2;appli2;End] | 
|                                                                           [2020-06-16T04;3;appli3;Start]                                                                           |

Here, the first row corresponds to the aggregation of the first 6 lines of **``INPUT_DATA``** as the **``threshold.elementNumber``** property of the connector was equal to 6, 
and the second row corresponds to the aggregation of the last line of **``INPUT_DATA``** as the **``threshold.timeoutInSeconds``** property of the connector is equal to 30 and in the 30 seconds that followed the flush of the first result, only "``2020-06-16T04;3;appli3;Start``" was received by the connector.

When the testing is done, you can delete the connector with :

``` 
DROP CONNECTOR AGGREGATIONCONNECTORTEST;
```
#### Example 2

First, start by using the following command to apply modifications of a STREAM on data inserted before the creation or display of the STREAM :

``` 
SET 'auto.offset.reset'='earliest';
```

In this second example, we will aggregate messages with a single column of type in order to show how the aggregation works on a more complex type, 
but the principles are the same as the latter example:

``` 
dataArray ARRAY<STRUCT<columnID INT, text VARCHAR, quote BOOLEAN>>
```

The first command to write in ksqlDB creates the STREAM that will feed the aggregation connector with data :

``` 
CREATE STREAM INPUT_DATA2 (
	dataArray ARRAY<STRUCT<columnID INT, text VARCHAR, quote BOOLEAN>>
) WITH (
	KAFKA_TOPIC='aggregation_input2', 
	PARTITIONS=1, 
	REPLICAS=1, 
	VALUE_FORMAT='AVRO'
);
```

We then add a STREAM over the output topic to manipulate the aggregated data. 
Remember to use : **aggregationColumnName** ``ARRAY<STRUCT<...[INPUT_DATA columns]...>>`` :

``` 
CREATE STREAM OUTPUT_DATA2 (
	LINEAG ARRAY<STRUCT<DATAARRAY ARRAY<STRUCT<columnID INT, text VARCHAR, quote BOOLEAN>>>>
) WITH (
	KAFKA_TOPIC='aggregation_output2', 
	PARTITIONS=1, 
	REPLICAS=1, 
	VALUE_FORMAT='AVRO'
);
```

We can then create the connector with the correct **aggregationColumnName**:

``` 
CREATE SINK CONNECTOR AggregationConnectorTest2 WITH (
    'connector.class' = 'com.igrafx.kafka.sink.aggregation.adapters.AggregationSinkConnector', 
    'tasks.max' = '1',
    'topics' = 'aggregation_input2',
    'topicOut' = 'aggregation_output2',
    'aggregationColumnName' = 'LINEAG',
    'threshold.elementNumber' = '3',
    'threshold.timeoutInSeconds' = '30',
    'bootstrap.servers' = 'broker:29092',
    'key.converter' = 'org.apache.kafka.connect.storage.StringConverter',
    'value.converter' = 'io.confluent.connect.avro.AvroConverter',
    'value.converter.schema.registry.url' = 'http://schema-registry:8081'
);
```

And insert new data to aggregate :

``` 
INSERT INTO INPUT_DATA2 (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'A', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:05', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:10', quote := false)]);
INSERT INTO INPUT_DATA2 (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'B', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:15', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:16', quote := false)]);
INSERT INTO INPUT_DATA2 (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'C', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:16', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:17', quote := false)]);
INSERT INTO INPUT_DATA2 (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'D', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:26', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:27', quote := false)]);
INSERT INTO INPUT_DATA2 (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'E', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:29', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:31', quote := false)]);
INSERT INTO INPUT_DATA2 (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'F', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:29', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:31', quote := false)]);
INSERT INTO INPUT_DATA2 (dataArray) VALUES (ARRAY[STRUCT(columnId := 0, text := '3', quote := false), STRUCT(columnId := 1, text := 'G', quote := true), STRUCT(columnId := 2, text := '10/10/10 08:31', quote := false), STRUCT(columnId := 3, text := '10/10/10 08:32', quote := false)]);
```

The *``OUTPUT_DATA2``* STREAM contains the results of the aggregation, results we can display via :

``` 
SELECT * FROM OUTPUT_DATA2 EMIT CHANGES;
```

To then break down the generated ``STRUCT`` and only manipulate an ``ARRAY<ARRAY<STRUCT<columnID INT, text VARCHAR, quote BOOLEAN>>>``, 
we can use the following command 
> It is only possible with the versions 0.17.0 or higher of ksqlDB :

``` 
CREATE STREAM CORRECT_DATA2 AS SELECT transform(LINEAG, s => s->DATAARRAY) AS LINEAG FROM OUTPUT_DATA2 EMIT CHANGES;
```

Now, we can display its result with :

``` 
SELECT * FROM CORRECT_DATA2 EMIT CHANGES;
```

With this example, the data in the **``INPUT_DATA2``** STREAM corresponds to :

|                                                                               DATAARRAY                                                                               |                                                                                        
|:---------------------------------------------------------------------------------------------------------------------------------------------------------------------:|
| [{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=A, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:05, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:10, QUOTE=false}] | 
| [{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=B, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:15, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:16, QUOTE=false}] |
| [{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=C, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:16, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:17, QUOTE=false}] |
| [{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=D, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:26, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:27, QUOTE=false}] |
| [{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=E, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:29, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:31, QUOTE=false}] |
| [{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=F, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:29, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:31, QUOTE=false}] |
| [{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=G, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:31, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:32, QUOTE=false}] | 

After the aggregation, the result in the **``OUTPUT_DATA2``** STREAM should be as follows.
The third row only appears after 30 seconds, which corresponds to the **``threshold.timeoutInSeconds``** property :

|                                                                                                                                                                                                                                                                          LINEAG                                                                                                                                                                                                                                                                           |                                                                                        
|:---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------:|
| [{DATAARRAY=[{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=A, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:05, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:10, QUOTE=false}]}, {DATAARRAY=[{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=B, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:15, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:16, QUOTE=false}]}, {DATAARRAY=[{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=C, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:16, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:17, QUOTE=false}]}] |
| [{DATAARRAY=[{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=D, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:26, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:27, QUOTE=false}]}, {DATAARRAY=[{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=E, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:29, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:31, QUOTE=false}]}, {DATAARRAY=[{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=F, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:29, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:31, QUOTE=false}]}] |
|                                                                                                                                                                                    [{DATAARRAY=[{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=G, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:31, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:32, QUOTE=false}]}]                                                                                                                                                                                    |

Finally, the result in the **``CORRECT_DATA2``** STREAM should be :

|                                                                                                                                                                                                                                                        LINEAG                                                                                                                                                                                                                                                         |                                                                                        
|:---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------:|
| [[{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=A, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:05, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:10, QUOTE=false}], [{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=B, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:15, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:16, QUOTE=false}], [{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=C, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:16, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:17, QUOTE=false}]] | 
| [[{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=D, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:26, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:27, QUOTE=false}], [{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=E, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:29, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:31, QUOTE=false}], [{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=F, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:29, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:31, QUOTE=false}]] |
|                                                                                                                                                                        [[{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=G, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:31, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:32, QUOTE=false}]]                                                                                                                                                                        |

Here, the first two rows correspond to the aggregation of the first 6 lines of **``INPUT_DATA2``** as the **``threshold.elementNumber``** property of the connector was equal to 3 (so it makes 2 rows with 3 lines in each aggregation), and the third row corresponds to the aggregation of only the last line of **INPUT_DATA2** as the **threshold.timeoutInSeconds** property of the connector is equal to 30 and in the 30 seconds that followed the flush of the first result, only "[{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=G, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:31, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:32, QUOTE=false}]" was received by the connector

Here, the first two rows correspond to the aggregation of the first six lines of **`INPUT_DATA2`** because the **`threshold.elementNumber`** property of the connector was set to 3. This results in two rows with three lines in each aggregation. The third row corresponds to the aggregation of only the last line of **`INPUT_DATA2`**, as the **`threshold.timeoutInSeconds`** property of the connector is set to 30. Within the 30 seconds following the flush of the first result, only `"[{COLUMNID=0, TEXT=3, QUOTE=false}, {COLUMNID=1, TEXT=G, QUOTE=true}, {COLUMNID=2, TEXT=10/10/10 08:31, QUOTE=false}, {COLUMNID=3, TEXT=10/10/10 08:32, QUOTE=false}]"` was received by the connector.


When the testing is done, you can delete the connector with :

``` 
DROP CONNECTOR AGGREGATIONCONNECTORTEST2;
```

### Grouped Tasks Example with the AggregationMain Connector
While defining the Column Mapping (when **``columnMapping.create``** equals **true**), 
we can also optionally define, with the **``columnMapping.groupedTasksColumns``** property, 
a set of columns to use for grouping events that have the same value (in the defined columns) together. 
The events are grouped within their case, and grouped tasks aggregations need to be defined for the dimensions and metrics.

The idea of this functionality is to regroup several similar events into only one event.


Let's take the following events as an example :

| **CaseId** | **Activity** | **StartDate**  |  **EndDate**   | **Country** | **City** | **Price** |
|:-----------|:------------:|:--------------:|:--------------:|:-----------:|:--------:|:---------:|
| 1          |      A       | 10/10/10 08:38 | 11/10/10 08:38 |   France    |  Paris   |    10     |    
| 1          |      B       | 10/10/10 09:40 | 11/10/10 09:40 |   Germany   |  Berlin  |    20     |
| 1          |      A       | 10/10/10 10:42 | 11/10/10 10:42 |   France    | Toulouse |    30     |
| 1          |      C       | 10/10/10 11:50 | 11/10/10 11:50 |   Germany   |  Munich  |    10     |
| 1          |      C       | 10/10/10 12:50 | 11/10/10 12:50 |   Germany   | Hamburg  |    20     |
| 2          |      A       | 10/10/10 08:20 | 11/10/10 08:20 |   France    |  Rennes  |     5     |
| 2          |      B       | 10/10/10 09:30 | 11/10/10 09:30 |   Germany   |  Berlin  |    10     |
| 2          |      A       | 10/10/10 10:40 | 11/10/10 10:40 |   France    | Bordeaux |    25     |
| 2          |      A       | 10/10/10 11:50 | 11/10/10 11:50 |     USA     | New York |    10     |

And let's say that the column mapping properties of the connector look like this :

```
columnMapping.create = "true",
columnMapping.caseIdColumnIndex = "0",
columnMapping.activityColumnIndex = "1",
columnMapping.timeInformationList = "{2;dd/MM/yy HH:mm},{3;dd/MM/yy HH:mm}",
columnMapping.dimensionsInformationList = "[{"columnIndex": 4, "name": "Country", "isCaseScope": false, "groupedTasksAggregation": "FIRST"},{"columnIndex": 5, "name": "City", "isCaseScope": false, "groupedTasksAggregation": "FIRST"}]",
columnMapping.metricsInformationList = "[{"columnIndex": 6, "name": "Price", "unit": "Euros", "isCaseScope": true, "aggregation": "MIN", "groupedTasksAggregation": "AVG"}]",
columnMapping.groupedTasksColumns = "[1, 4]"
```

Here the columns to use for grouping are the ones matching the indexes 1 and 4 which are respectively the Activity and Country columns. 
They are defined through the **``columnMapping.groupedTasksColumns``** property.

When **``columnMapping.groupedTasksColumns``** is defined, we also need to define the **``groupedTasksAggregation``** argument for each dimension/metric. 

With this example, here are the grouped tasks aggregations defined for the dimension and metric columns:
* **FIRST** for the **Country** dimension column
* **FIRST** for the **City** dimension column
* **AVG** for the **Price** metric column

For the dimension columns the valid grouped tasks aggregation values are 
- **FIRST**
- **LAST**  

For the metric columns the valid grouped tasks aggregation values are 
- **FIRST**
- **LAST**
- **MIN**
- **MAX**
- **SUM**
- **AVG**
- **MEDIAN**

Consequently, within a case, all the events that have the same values for the **Activity** and **Country** columns will be grouped together, 
and the new values for the dimension and metric columns are computed according to their related *`groupedTasksAggregation`*.

If the timestamp columns are not defined in the columns to use for grouping (here columns 2 and 3 are not defined in the **`columnMapping.groupedTasksColumns`** property), 
we don't have to define an aggregation as for the dimension or metrics:
* The lowest timestamp of all the events of a group will be used as the new start timestamp of the new single event.
* The highest timestamp of all the events of a group will be used as the new end timestamp of the new single event.

After the creation of the connector, a Mining project that has the column mapping defined above will receive those events and will regroup some of them in the following way:

**For CaseId 1**:
* The first and third events of this case have the same values for their **Activity (A)** and **Country (France)** columns. Consequently, they are grouped together to only make one event of activity A and of country France.
* The second event is not grouped, as no other event in this case has an Activity named B and a Country named Germany.
* The fourth and fifth events of this case  have the same values for their **Activity (C)** and **Country (Germany)** columns. Consequently, they are grouped together to only make one event of activity C and of country Germany.

**For CaseId 2**:
* The first and third events of this case have the same values for their **Activity (A)** and **Country (France)** columns. Consequently, they are grouped together to only make one event of activity A and of country France.
* The second event is not grouped, as no other event in this case has an Activity named B and a Country named Germany.
* The fourth event is not grouped, it has the same **Activity (A)** as the first and third events, but its **Country (USA)** is different.

After grouping the similar events together, it gives us this list of events:

| **CaseId** | **Activity** | **StartDate**  |  **EndDate**   | **Country** | **City** | **Price** |
|:-----------|:------------:|:--------------:|:--------------:|:-----------:|:--------:|:---------:|
| 1          |      A       | 10/10/10 08:38 | 11/10/10 10:42 |   France    |  Paris   |    20     |    
| 1          |      B       | 10/10/10 09:40 | 11/10/10 09:40 |   Germany   |  Berlin  |    20     |
| 1          |      C       | 10/10/10 11:50 | 11/10/10 12:50 |   Germany   |  Munich  |    15     |
| 2          |      A       | 10/10/10 08:20 | 11/10/10 10:40 |   France    |  Rennes  |    15     |
| 2          |      B       | 10/10/10 09:30 | 11/10/10 09:30 |   Germany   |  Berlin  |    10     |
| 2          |      A       | 10/10/10 11:50 | 11/10/10 11:50 |     USA     | New York |    10     |

**For CaseId 1**:
* The **first** event of this case in the new list of events was created by grouping the first and third events of this case in the initial list of events (before grouping).
  * CaseId was **1** for the two events that were grouped, so it stays at **1** for the new single event.
  * Activity was **A** for the two events that were grouped, so it stays at **A** for the new single event.
  * StartDate was **10/10/10 08:38** for the first event that was grouped, and **10/10/10 10:42** for the second one. The lowest timestamp (**10/10/10 08:38**) is used as the start timestamp of the new single event.
  * EndDate was **11/10/10 08:38** for the first event that was grouped, and **11/10/10 10:42** for the second one. The highest timestamp (**11/10/10 10:42**) is used as the end timestamp of the new single event.
  * Country was **France** for the two events that were grouped, so it stays at **France** for the new single event.
  * City was **Paris** for the first event that was grouped, and **Toulouse** for the second one. In the column mapping, **FIRST** was defined as the *groupedTasksAggregation* for this dimension, consequently, as **Paris** is the first value to come, it is the one used for the new single event.
  * Price was **10** for the first event that was grouped, and **30** for the second one. In the column mapping, **AVG** was defined as the *groupedTasksAggregation* for this metric, consequently, **20** is the value of this metric for the new single event (20 being the result of the average of 10 and 30).


* The **second** event of this case in the new list of events is identical to the second event of this case in the initial list of events (before grouping), as we couldn't group it with other events.


* The **third** event of this case in the new list of events was created by grouping the fourth and fifth events of this case in the initial list of events (before grouping).
  * CaseId was **1** for the two events that were grouped, so it stays at **1** for the new single event.
  * Activity was **C** for the two events that were grouped, so it stays at **C** for the new single event.
  * StartDate was **10/10/10 11:50** for the first event that was grouped, and **10/10/10 12:50** for the second one. The lowest timestamp (**10/10/10 11:50**) is used as the start timestamp of the new single event.
  * EndDate was **11/10/10 11:50** for the first event that was grouped, and **11/10/10 12:50** for the second one. The highest timestamp (**11/10/10 12:50**) is used as the end timestamp of the new single event.
  * Country was **Germany** for the two events that were grouped, so it stays at **Germany** for the new single event.
  * City was **Munich** for the first event that was grouped, and **Hamburg** for the second one. In the column mapping, **FIRST** was defined as the *groupedTasksAggregation* for this dimension, consequently, as **Munich** is the first value to come, it is the one used for the new single event.
  * Price was **10** for the first event that was grouped, and **20** for the second one. In the column mapping, **AVG** was defined as the *groupedTasksAggregation* for this metric, consequently, **15** is the value of this metric for the new single event (15 being the result of the average of 10 and 20).

**For CaseId 2**:
* The **first** event of this case in the new list of events was created by grouping the first and third events of this case in the initial list of events (before grouping).
  * CaseId was **2** for the two events that were grouped, so it stays at **2** for the new single event.
  * Activity was **A** for the two events that were grouped, so it stays at **A** for the new single event.
  * StartDate was **10/10/10 08:20** for the first event that was grouped, and **10/10/10 10:40** for the second one. The lowest timestamp (**10/10/10 08:20**) is used as the start timestamp of the new single event.
  * EndDate was **11/10/10 08:20** for the first event that was grouped, and **11/10/10 10:40** for the second one. The highest timestamp (**11/10/10 10:40**) is used as the end timestamp of the new single event.
  * Country was **France** for the two events that were grouped, so it stays at **France** for the new single event.
  * City was **Rennes** for the first event that was grouped, and **Bordeaux** for the second one. In the column mapping, **FIRST** was defined as the *groupedTasksAggregation* for this dimension, consequently, as **Rennes** is the first value to come, it is the one used for the new single event.
  * Price was **5** for the first event that was grouped, and **25** for the second one. In the column mapping, **AVG** was defined as the *groupedTasksAggregation* for this metric, consequently, **15** is the value of this metric for the new single event (15 being the result of the average of 5 and 25).
* The **second** event of this case in the new list of events is identical to the second event of this case in the initial list of events (before grouping), as we couldn't group it with other events.
* The **third** event of this case in the new list of events is identical to the fourth event of this case in the initial list of events (before grouping), as we couldn't group it with other events.

This new list of events is then used as the data in the Mining project.

As a side note, if for the same initial list of events we don't want to group any events together, the column mapping should be:

```
columnMapping.create = "true",
columnMapping.caseIdColumnIndex = "0",
columnMapping.activityColumnIndex = "1",
columnMapping.timeInformationList = "{2;dd/MM/yy HH:mm},{3;dd/MM/yy HH:mm}",
columnMapping.dimensionsInformationList = "[{"columnIndex": 4, "name": "Country", "isCaseScope": false},{"columnIndex": 5, "name": "City", "isCaseScope": false}]",
columnMapping.metricsInformationList = "[{"columnIndex": 6, "name": "Price", "unit": "Euros", "isCaseScope": true, "aggregation": "MIN"}]"
```

**Remarks regarding the Column Mapping for grouped tasks**

* An error will appear at the creation of the connector if the **`columnMapping.groupedTasksColumns`** property is defined but doesn't contain at least one column index of a time or dimension or metric column.
* An error will appear at the creation of the connector if the **`columnMapping.groupedTasksColumns`** property is defined but not the **groupedTasksAggregation** argument of **all** the dimensions and/or metrics.
* An error will appear at the creation of the connector if the **`columnMapping.groupedTasksColumns`** property is not defined but at least one dimension/metric defined its **groupedTasksAggregation** argument.

* If the **`columnMapping.groupedTasksColumns`** property is defined without the column index of the activity column, the connector will automatically add it to the set of grouped tasks columns indexes that is sent to the Mining.
* If the **`columnMapping.groupedTasksColumns`** property is defined with the column index of the caseId column, the connector will automatically remove it from the set of grouped tasks columns indexes that is sent to the Mining.

### Example using the Case Events UDF

Start by using the following command to apply modifications of a STREAM on data inserted before the creation or display of the STREAM :

``` 
SET 'auto.offset.reset'='earliest';
```

First we need to create the initial STREAM storing the **caseId** for which we want to get information :

```
CREATE STREAM s1 (
  caseId VARCHAR
  ) WITH (
  kafka_topic = 's1',
  partitions = 1,
  value_format = 'avro'
  );
```

Then we need to create the STREAM that is going to call to the UDF.
Here the UDF parameters are given as an example and can be modified, except for the **caseId**, as it must match that of the **caseId column** of the previous STREAM.

``` 
CREATE STREAM s2 AS SELECT 
    caseId, 
    igrafx_case_events(caseId, '8968a61c-1fb5-4721-9a8b-d09198eef06b', 'druid_system', <Authentication>', 'https://mining-api.dev2.igrafxcloud.com', '8082') AS informations 
    FROM s1 EMIT CHANGES;
```

Moreover, we then need to insert a **caseID** for which we want to get information. 
In order to retrieve information for a given **caseId**, the **caseId** needs to exist in the iGrafx project.

``` 
INSERT INTO s1 (caseId) VALUES ('3');
```

Finally, we can display the final result.

```` 
SELECT caseId, informations FROM s2 EMIT CHANGES;
````

### Example using the Sessions UDF
Start by using the following command to apply modifications of a STREAM on data inserted before the creation or display of the STREAM :

``` 
SET 'auto.offset.reset'='earliest';
```

Let us consider the following collection of rows :

| timeStamp     | userID | targetApp |  eventType  |
|---------------|:------:|:---------:|:-----------:|
| 2020-06-16T04 |   1    |  appli1   |    Start    | 
| 2020-06-16T04 |   1    |  appli1   |   event1    | 
| 2020-06-16T04 |   1    |  appli1   |   event2    |
| 2020-06-16T04 |   2    |  appli1   |    Start    | 
| 2020-06-16T04 |   2    |  appli1   |   event4    | 
| 2020-06-16T04 |   2    |  appli2   |    Start    | 
| 2020-06-16T04 |   2    |  appli3   |   event5    | 
| 2020-06-16T04 |   1    |  appli1   |   event3    | 
| 2020-06-16T04 |   1    |  appli1   | ignoreEvent | 
| 2020-06-16T04 |   1    |  appli1   |     End     | 
| 2020-06-16T04 |   1    |  appli2   | aloneEvent1 | 
| 2020-06-16T04 |   1    |  appli2   | aloneEvent2 | 
| 2020-06-16T04 |   2    |  appli2   |   event6    | 
| 2020-06-16T04 |   2    |  appli2   |     End     |
| 2020-06-16T04 |   2    |  appli2   |   event7    | 
| 2020-06-16T04 |   2    |  appli3   |     End     |


The first STREAM to create in ksqlDB is the following, where each row is present in the **lines** array:

``` 
CREATE STREAM s1 (
	lines ARRAY<VARCHAR>
) WITH (
	kafka_topic = 's1',
	partitions = 1,
	value_format = 'avro'
);
```

It is then possible to insert data :

``` 
INSERT INTO s1 (lines) VALUES (ARRAY[
    '2020-06-16T04;1;appli1;Start', 
    '2020-06-16T04;1;appli1;event1', 
    '2020-06-16T04;1;appli1;event2', 
    '2020-06-16T04;2;appli1;Start', 
    '2020-06-16T04;2;appli1;event4', 
    '2020-06-16T04;2;appli2;Start', 
    '2020-06-16T04;2;appli3;event5',
    '2020-06-16T04;1;appli1;event3', 
    '2020-06-16T04;1;appli1;ignoreEvent', 
    '2020-06-16T04;1;appli1;End', 
    '2020-06-16T04;1;appli2;aloneEvent1', 
    '2020-06-16T04;1;appli2;aloneEvent2',  
    '2020-06-16T04;2;appli2;event6', 
    '2020-06-16T04;2;appli2;End' , 
    '2020-06-16T04;2;appli2;event7', 
    '2020-06-16T04;2;appli3;End']);
```

Now, everything is ready to call the UDF.

In this example, the rows verifying :

* **ignorePattern** = `.\*;.\*;.*;ignoreEvent` are **ignored**
* **startSessionPattern** = `.\*;.\*;.*;Start` matches to the **start of a new session**
* **endSessionPattern** = `.\*;.\*;.*;End` matches to the **end of the current session**

Furthermore, the rows follow the format **`timeStamp;userID;targetApp;eventType`**.

The group pattern used in the examples is :

* **`groupSessionPattern`** = `.\*;(.\*);.\*;.*`, meaning that rows are divided into groups according to the value of the `userID` column.

Moreover, the pattern used to create the `sessionId` of a session starting row is :

* **`sessionIdPattern`** = `.\*;(.\*);(.\*);.*` meaning that for a session starting row the `sessionId` will be calculated according to the values of the `userID` and `targetApp` columns.

Thus, in function of the **`isSessionIdHash`** value, the following `sessionId1`,`sessionId2`,`sessionId3`,`sessionId4` 
will correspond either to the concatenation of the `userId` and `targetApp` columns, 
or to the hashed value of the concatenation of the `userId` and `targetApp` columns 
(these specific columns because they are described by **`sessionIdPattern`** = `.*;(.*);(.*);.*`)

Numerous combinations for the **`igrafx_sessions`** functions are possible :

* **`isIgnoreIfNoStart = true`** and **`isIgnoreIfNoEnd = true`**

``` 
CREATE STREAM s2 AS SELECT 
    igrafx_sessions(lines, '.*;.*;.*;ignoreEvent', '.*;(.*);.*;.*', '.*;.*;.*;Start', '.*;.*;.*;End', '.*;(.*);(.*);.*', true, true, true) AS sessions 
    FROM s1 EMIT CHANGES;
    
CREATE STREAM s3 AS SELECT 
    sessions->session_id AS session_id, 
    sessions->line AS session_line 
    FROM s2 EMIT CHANGES;
    
SELECT session_id, session_line FROM s3 EMIT CHANGES;
```

The result is then :

| session_id |         session_line          |
|------------|:-----------------------------:|
| sessionId1 | 2020-06-16T04;1;appli1;Start  | 
| sessionId1 | 2020-06-16T04;1;appli1;event1 | 
| sessionId1 | 2020-06-16T04;1;appli1;event2 | 
| sessionId1 | 2020-06-16T04;1;appli1;event3 |
| sessionId1 |  2020-06-16T04;1;appli1;End   |
| sessionId2 | 2020-06-16T04;2;appli2;Start  | 
| sessionId2 | 2020-06-16T04;2;appli3;event5 | 
| sessionId2 | 2020-06-16T04;2;appli2;event6 | 
| sessionId2 |  2020-06-16T04;2;appli2;End   |

* **`isIgnoreIfNoStart = false`** and **`isIgnoreIfNoEnd = true`**

``` 
CREATE STREAM s4 AS SELECT 
    igrafx_sessions(lines, '.*;.*;.*;ignoreEvent', '.*;(.*);.*;.*', '.*;.*;.*;Start', '.*;.*;.*;End', '.*;(.*);(.*);.*', true, false, true) AS sessions 
    FROM s1 EMIT CHANGES;
    
CREATE STREAM s5 AS SELECT 
    sessions->session_id AS session_id, 
    sessions->line AS session_line 
    FROM s4 EMIT CHANGES;
    
SELECT session_id, session_line FROM s5 EMIT CHANGES;
```

The result is then :

| session_id |         session_line          |
|------------|:-----------------------------:|
| sessionId1 | 2020-06-16T04;1;appli1;Start  | 
| sessionId1 | 2020-06-16T04;1;appli1;event1 | 
| sessionId1 | 2020-06-16T04;1;appli1;event2 | 
| sessionId1 | 2020-06-16T04;1;appli1;event3 |
| sessionId1 |  2020-06-16T04;1;appli1;End   |
| sessionId2 | 2020-06-16T04;2;appli2;Start  | 
| sessionId2 | 2020-06-16T04;2;appli3;event5 | 
| sessionId2 | 2020-06-16T04;2;appli2;event6 | 
| sessionId2 |  2020-06-16T04;2;appli2;End   |
| sessionId2 | 2020-06-16T04;2;appli2;event7 | 
| sessionId2 |  2020-06-16T04;2;appli3;End   |

* **`isIgnoreIfNoStart = true`** and **`isIgnoreIfNoEnd = false`**

``` 
CREATE STREAM s6 AS SELECT 
    igrafx_sessions(lines, '.*;.*;.*;ignoreEvent', '.*;(.*);.*;.*', '.*;.*;.*;Start', '.*;.*;.*;End', '.*;(.*);(.*);.*', true, true, false) AS sessions 
    FROM s1 EMIT CHANGES;
    
CREATE STREAM s7 AS SELECT 
    sessions->session_id AS session_id, 
    sessions->line AS session_line 
    FROM s6 EMIT CHANGES;
    
SELECT session_id, session_line FROM s7 EMIT CHANGES;
```

The result is then :

| session_id |         session_line          |
|------------|:-----------------------------:|
| sessionId1 | 2020-06-16T04;1;appli1;Start  | 
| sessionId1 | 2020-06-16T04;1;appli1;event1 | 
| sessionId1 | 2020-06-16T04;1;appli1;event2 | 
| sessionId1 | 2020-06-16T04;1;appli1;event3 |
| sessionId1 |  2020-06-16T04;1;appli1;End   |
| sessionId2 | 2020-06-16T04;2;appli1;Start  | 
| sessionId2 | 2020-06-16T04;2;appli1;event4 | 
| sessionId3 | 2020-06-16T04;2;appli2;Start  | 
| sessionId3 | 2020-06-16T04;2;appli3;event5 | 
| sessionId3 | 2020-06-16T04;2;appli2;event6 | 
| sessionId3 |  2020-06-16T04;2;appli2;End   |

* **`isIgnoreIfNoStart = false`** and **`isIgnoreIfNoEnd = false`**

``` 
CREATE STREAM s8 AS SELECT 
    igrafx_sessions(lines, '.*;.*;.*;ignoreEvent', '.*;(.*);.*;.*', '.*;.*;.*;Start', '.*;.*;.*;End', '.*;(.*);(.*);.*', true, false, false) AS sessions 
    FROM s1 EMIT CHANGES;
    
CREATE STREAM s9 AS SELECT 
    sessions->session_id AS session_id, 
    sessions->line AS session_line 
    FROM s8 EMIT CHANGES;
    
SELECT session_id, session_line FROM s9 EMIT CHANGES;
```
The result is then :

| session_id |            session_line            |
|------------|:----------------------------------:|
| sessionId1 |    2020-06-16T04;1;appli1;Start    | 
| sessionId1 |   2020-06-16T04;1;appli1;event1    | 
| sessionId1 |   2020-06-16T04;1;appli1;event2    | 
| sessionId1 |   2020-06-16T04;1;appli1;event3    |
| sessionId1 |     2020-06-16T04;1;appli1;End     |
| sessionId2 | 2020-06-16T04;1;appli2;aloneEvent1 |
| sessionId2 | 2020-06-16T04;1;appli2;aloneEvent2 |
| sessionId3 |    2020-06-16T04;2;appli1;Start    | 
| sessionId3 |   2020-06-16T04;2;appli1;event4    | 
| sessionId4 |    2020-06-16T04;2;appli2;Start    | 
| sessionId4 |   2020-06-16T04;2;appli3;event5    | 
| sessionId4 |   2020-06-16T04;2;appli2;event6    | 
| sessionId4 |     2020-06-16T04;2;appli2;End     |
| sessionId4 |   2020-06-16T04;2;appli2;event7    | 
| sessionId4 |     2020-06-16T04;2;appli3;End     |


In the case where **`startSessionPattern`** and **`endSessionPattern`** are both verified by the same row.
The row is then considered as the start of a new session and end the previous session. 
The new session is then kept independently of the **`isIgnoreIfNoEnd`** value.

### Examples using the Transpositions UDFs 

#### Variation 1

Consider the following data as input :

| Case   |   Step 1   |   Step 2   |   Step 3   |   Step 4   |     Step 5 |
|--------|:----------:|:----------:|:----------:|:----------:|-----------:|
| case 1 | 12/01/2020 | 14/01/2020 | 15/01/2020 | 16/01/2020 | 17/01/2020 |
| case 2 | 14/02/2020 | 15/02/2020 | 18/02/2020 |            | 18/02/2020 |
| case 3 | 17/03/2020 |            | 24/03/2020 |            |            |

We expect the following output :

| Case   |  Task  | Timestamp  |
|--------|:------:|:----------:|
| case 1 | Step 1 | 12/01/2020 |
| case 1 | Step 2 | 14/01/2020 |
| case 1 | Step 3 | 15/01/2020 |
| case 1 | Step 4 | 16/01/2020 |
| case 1 | Step 5 | 17/01/2020 |
| case 2 | Step 1 | 14/02/2020 |
| case 2 | Step 2 | 15/02/2020 |
| case 2 | Step 3 | 18/02/2020 |
| case 2 | Step 5 | 18/02/2020 |
| case 3 | Step 1 | 17/03/2020 |
| case 3 | Step 3 | 24/03/2020 |


Nevertheless, the UDF doesn’t allow us to directly transition from the first table to the second one, so we need to use intermediate ksqlDB streams.

The UDF takes as input a **Java List** of type **`STRUCT<TASK VARCHAR(STRING), TIME VARCHAR(STRING)>`**, 
where the list represents a single row and each element in the list corresponds to one column in that row. 
For example, the first element of the list (which corresponds to the first row of the example) might be: **`STRUCT<Step 1, 12/01/2020>`**.

Here, the output type is identical to the input type because it is of type **Tabular**. This instructs ksqlDB to create a row for each element in the output list. The first variation simply removes elements with an empty or null **TIME** field from the input list.

To test this variation directly in ksqlDB, launch ksqlDB. Then, use the following commands:

- Create the initial stream representing rows with columns, where each row follows the format: `Case | Step 1 | Step 2 | Step 3 | Step 4 | Step 5`

```
CREATE STREAM s1 (
	case VARCHAR,
	step1 VARCHAR,
	step2 VARCHAR,
	step3 VARCHAR,
	step4 VARCHAR,
	step5 VARCHAR
) WITH (
        kafka_topic = 's1',
	partitions = 1,
	value_format = 'avro'
);
```

- Next, create the stream that prepares the call to the UDF. Here, an **`ARRAY<STRUCT(...), STRUCT(...), ...>`** corresponds to the UDF **input** parameter, 
with **ARRAY** being the ksqlDB type that maps to **Java's `List`**.

```
CREATE STREAM s2 AS SELECT 
    case, 
    ARRAY[STRUCT(task := 'Step 1', time := step1), 
          STRUCT(task := 'Step 2', time := step2), 
          STRUCT(task := 'Step 3', time := step3), 
          STRUCT(task := 'Step 4', time := step4), 
          STRUCT(task := 'Step 5', time := step5)] AS steps
    FROM s1 EMIT CHANGES;
```

- Now create the STREAM that is going to call **the igrafx_transposition UDF**

```
CREATE STREAM s3 AS SELECT 
    case, 
    igrafx_transposition(steps) AS steps 
    FROM s2 EMIT CHANGES;
```

With the previous example, the `s3` STREAM contains the following data :

| case   |           steps            |
|--------|:--------------------------:|
| case 1 | STRUCT<Step 1, 12/01/2020> | 
| case 1 | STRUCT<Step 2, 14/01/2020> | 
| case 1 | STRUCT<Step 3, 15/01/2020> | 
| case 1 | STRUCT<Step 4, 16/01/2020> | 
| case 1 | STRUCT<Step 5, 17/01/2020> | 
| case 2 | STRUCT<Step 1, 14/02/2020> | 
| case 2 | STRUCT<Step 2, 15/02/2020> | 
| case 2 | STRUCT<Step 3, 18/02/2020> | 
| case 2 | STRUCT<Step 5, 18/02/2020> | 
| case 3 | STRUCT<Step 1, 17/03/2020> | 
| case 3 | STRUCT<Step 3, 24/03/2020> | 

Furthermore, we create the final STREAM which deconstructs the `STRUCT` from **`s3`** into two different columns:

``` 
CREATE STREAM s4 AS SELECT 
    case, 
    steps->task AS activity, 
    steps->time AS timestamp 
    FROM s3 EMIT CHANGES;
```

Once all the STREAMS have been created, it is possible to add the data, and here each `INSERT` represents a row:

```
INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 1', '12/01/2020', '14/01/2020', '15/01/2020', '16/01/2020', '17/01/2020');
INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 2', '14/02/2020', '15/02/2020', '18/02/2020', '', '18/02/2020');
INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 3', '17/03/2020', '', '24/03/2020', '', '');

INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 4', '17/03/2020', '25/03/2020', '', '16/03/2020', '24/03/2020');
INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 5', '', '', '', '16/03/2020', '');
INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 6', '', '', '', '', '');

INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 7', '17/03/2020', '17/03/2020', '17/03/2020', '17/03/2020', '17/03/2020');
INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('cas e8', '17/03/2020', '16/03/2020', '17/03/2020', '18/03/2020', '17/03/2020');
```

Finally, we can display the final result in ksqlDB with :

```
SELECT case, activity, timestamp FROM s4 EMIT CHANGES;
```
#### Variation 2
Let us consider this case as input :

|  Case  |   Step 1   |   Step 2   |   Step 3   |   Step 4   | Step 5     |
|--------|:----------:|:----------:|:----------:|:----------:|-----------:|
| case 1 | 17/03/2020 | 16/03/2020 | 17/03/2020 | 18/03/2020 | 17/03/2020 |

We get this output if **`isStartInformation = true`** and **`isTaskNameAscending = true`** :

| Case   | Activity |   Start    |    End     |
|--------|:--------:|:----------:|:----------:|
| case 1 |  Step 2  | 16/03/2020 | 17/03/2020 |
| case 1 |  Step 1  | 17/03/2020 | 17/03/2020 |
| case 1 |  Step 3  | 17/03/2020 | 17/03/2020 |
| case 1 |  Step 5  | 17/03/2020 | 18/03/2020 |
| case 1 |  Step 4  | 18/03/2020 | 18/03/2020 |

Otherwise, we get this output if **`isStartInformation = true`** and **`isTaskNameAscending = false`** :

| Case   | Activity |   Start    |    End     |
|--------|:--------:|:----------:|:----------:|
| case 1 |  Step 2  | 16/03/2020 | 17/03/2020 |
| case 1 |  Step 5  | 17/03/2020 | 17/03/2020 |
| case 1 |  Step 3  | 17/03/2020 | 17/03/2020 |
| case 1 |  Step 1  | 17/03/2020 | 18/03/2020 |
| case 1 |  Step 4  | 18/03/2020 | 18/03/2020 |

We get the following output if **`isStartInformation = false`** and **`isTaskNameAscending = true`** :

| Case   | Activity |   Start    |    End     |
|--------|:--------:|:----------:|:----------:|
| case 1 |  Step 2  | 16/03/2020 | 16/03/2020 |
| case 1 |  Step 1  | 16/03/2020 | 17/03/2020 |
| case 1 |  Step 3  | 17/03/2020 | 17/03/2020 |
| case 1 |  Step 5  | 17/03/2020 | 17/03/2020 |
| case 1 |  Step 4  | 17/03/2020 | 18/03/2020 |

We get the following output if **`isStartInformation = false`** and **`isTaskNameAscending = false`** :

| Case   | Activity |   Start    |    End     |
|--------|:--------:|:----------:|:----------:|
| case 1 |  Step 2  | 16/03/2020 | 16/03/2020 |
| case 1 |  Step 5  | 16/03/2020 | 17/03/2020 |
| case 1 |  Step 3  | 17/03/2020 | 17/03/2020 |
| case 1 |  Step 1  | 17/03/2020 | 17/03/2020 |
| case 1 |  Step 4  | 17/03/2020 | 18/03/2020 |

To test this variation directly in ksqlDB, we first need to launch ksqlDB, then, write the following commands :

The first two STREAMS are the same as the ones in the first variation.

- Create the initial stream representing rows with columns, where each row follows the format: `Case | Step 1 | Step 2 | Step 3 | Step 4 | Step 5`

```
CREATE STREAM s1 (
	case VARCHAR,
	step1 VARCHAR,
	step2 VARCHAR,
	step3 VARCHAR,
	step4 VARCHAR,
	step5 VARCHAR
) WITH (
        kafka_topic = 's1',
	partitions = 1,
	value_format = 'avro'
);
```

- Next, create the stream that prepares the call to the UDF. Here, an **`ARRAY<STRUCT(...), STRUCT(...), ...>`** corresponds to the UDF **input** parameter,
  with **ARRAY** being the ksqlDB type that maps to **Java's `List`**.
```
CREATE STREAM s2 AS SELECT 
    case, 
    ARRAY[STRUCT(task := 'Step 1', time := step1), 
          STRUCT(task := 'Step 2', time := step2), 
          STRUCT(task := 'Step 3', time := step3), 
          STRUCT(task := 'Step 4', time := step4), 
          STRUCT(task := 'Step 5', time := step5)] AS steps
    FROM s1 EMIT CHANGES;
```

- Now we create the STREAM that is going to call **the iGrafx transposition UDF function**.

```
CREATE STREAM s3 AS SELECT 
    case, 
    igrafx_transposition(steps, "dd/MM/yyyy", true, true) AS steps 
    FROM s2 EMIT CHANGES;
```
or
```
CREATE STREAM s3 AS SELECT 
    case, 
    igrafx_transposition(steps, "dd/MM/yyyy", true, false) AS steps 
    FROM s2 EMIT CHANGES;
```
or
```
CREATE STREAM s3 AS SELECT 
    case, 
    igrafx_transposition(steps, "dd/MM/yyyy", false, true) AS steps 
    FROM s2 EMIT CHANGES;
```
or
```
CREATE STREAM s3 AS SELECT 
    case, 
    igrafx_transposition(steps, "dd/MM/yyyy", false, false) AS steps 
    FROM s2 EMIT CHANGES;
```

- Now we create the final STREAM which deconstructs the `STRUCT` from **`s3`** into 4 different columns:

``` 
CREATE STREAM s4 AS SELECT 
    case, 
    steps->task AS activity, 
    steps->start AS start_date,
    steps->stop AS end_date 
    FROM s3 EMIT CHANGES;
```

Once all the STREAMS have been created, we can add the data. 
Here each `INSERT` represents to a row.

```
INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 1', '12/01/2020', '14/01/2020', '15/01/2020', '16/01/2020', '17/01/2020');
INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 2', '14/02/2020', '15/02/2020', '18/02/2020', '', '18/02/2020');
INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 3', '17/03/2020', '', '24/03/2020', '', '');

INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 4', '17/03/2020', '25/03/2020', '', '16/03/2020', '24/03/2020');
INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 5', '', '', '', '16/03/2020', '');
INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 6', '', '', '', '', '');

INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 7', '17/03/2020', '17/03/2020', '17/03/2020', '17/03/2020', '17/03/2020');
INSERT INTO s1 (case, step1, step2, step3, step4, step5) VALUES ('case 8', '17/03/2020', '16/03/2020', '17/03/2020', '18/03/2020', '17/03/2020');
```

Finally, we can display the final result with :

```
SELECT cas, activite, debut, fin FROM s4 EMIT CHANGES;
```
#### 3rd UDF example
Let us consider that the initial row corresponds to :

| Case   |   Step 1   |   Step 2   |   Step 3   |   Step 4   |   Step 5   | Total Price |
|--------|:----------:|:----------:|:----------:|:----------:|:----------:|-------------|
| case 1 | 12/01/2020 | 14/01/2020 | 15/01/2020 | 16/01/2020 | 17/01/2020 | 240         |

An information is given about the **Total Price** related to the process. 
In case of use of the UDF (for instance with the first variation), 
if the created STREAMS keep the information of the **Total Price** column, 
then the **Total Price** is present for each of the created rows:

```
CREATE STREAM s1 (
	case VARCHAR,
	step1 VARCHAR,
	step2 VARCHAR,
	step3 VARCHAR,
	step4 VARCHAR,
	step5 VARCHAR,
	price INTEGER
) WITH (
        kafka_topic = 's1',
	partitions = 1,
	value_format = 'avro'
);
```

```
CREATE STREAM s2 AS SELECT 
    case, 
    ARRAY[STRUCT(task := 'Step 1', time := step1), 
          STRUCT(task := 'Step 2', time := step2), 
          STRUCT(task := 'Step 3', time := step3), 
          STRUCT(task := 'Step 4', time := step4), 
          STRUCT(task := 'Step 5', time := step5)] AS steps,
    price
    FROM s1 EMIT CHANGES;
```

```
CREATE STREAM s3 AS SELECT 
    case, 
    igrafx_transposition(steps) AS steps,
    price
    FROM s2 EMIT CHANGES;
```

``` 
CREATE STREAM s4 AS SELECT 
    case, 
    steps->task AS activity, 
    steps->time AS timestamp,
    price
    FROM s3 EMIT CHANGES;
```

The result for the current example is:

| Case   | Activity | Timestamp  | Price |
|--------|:--------:|:----------:|:-----:|
| case 1 |  Step 1  | 12/01/2020 |  240  |
| case 1 |  Step 2  | 14/01/2020 |  240  |
| case 1 |  Step 3  | 15/01/2020 |  240  |
| case 1 |  Step 4  | 16/01/2020 |  240  |
| case 1 |  Step 5  | 17/01/2020 |  240  |

This can be problematic if, for instance, we then want to sum all the values in the **Price** column to determine the total price
, because the result wouldn't take the real value for the total price of each process.

Here, the calculated value would be **5x240**, whereas the real total price of the process is 240.
