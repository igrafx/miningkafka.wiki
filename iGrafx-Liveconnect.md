## iGrafx Liveconnect:

This module provides a Kafka infrastructure setup located in the `docker-compose/` subdirectory. It includes essential components for managing and interacting with Kafka and optional tools for extended functionality:

- **Broker and Zookeeper**: Core components for managing Kafka topics and messages.
- **Schema Registry**: Service for registering schemas on Kafka topics.
- **Kafka Connect (Connect)**: Supports Kafka Connect connectors for data integration.
- **ksqlDB and CLI**: Enables stream processing and querying of Kafka topics.
- **Kafka UI (or Confluent Control Center)**: A graphical interface for monitoring and managing Kafka cluster functionalities.
- **SFTP Server** *(optional)*
- **PostgreSQL Database** *(optional)*: For auxiliary processing.

### Requirements

To use the LiveConnect module, you must have Docker and Docker Compose installed on your system. Follow these links for installation instructions:

- [Install Docker](https://docs.docker.com/get-docker/)
- [Install Docker Compose](https://docs.docker.com/compose/install/)

### Launching Liveconnect

The containers within this infrastructure communicate through the internal Docker network, `kafka-network`.

**To launch **LiveConnect** (Dockerized Kafka infrastructure):**
```
cd docker-compose/
make liveconnect
```

**To stop the LiveConnect infrastructure:**
```
cd docker-compose/
make liveconnect-down
```
### Installing New Connectors

To add a Kafka connector, place it in the `docker-compose/connect-plugins/` directory, as referenced by the `CONNECT_PLUGIN_PATH` variable in the `docker-compose.yml`.

You can easily find and install a new connector using the [Confluent Hub Client](https://docs.confluent.io/home/connect/confluent-hub/client.html).
When doing so, make sure you download the latest version of the connector.

To do so, you must *manually* copy a directory with the required JAR files and configurations into the designated connectors directory (`connect-plugins` in our setup).
After adding a new connector, restart the `liveconnect` Docker container with the ``make liveconnect`` command.

There are numerous Kafka connectors, including many from the [Camel Kafka ecosystem](https://camel.apache.org/camel-kafka-connector/latest/).
You may look for them in the [Maven repository](https://mvnrepository.com/) and directly download a **jar** or a **targz** as per your preference.
You then have to place the **JAR** in the `docker-compose/connect-plugins/` directory.

### Recommended Connectors

Below are the installation commands for the recommended connectors:

- **[File System Source Connector](https://www.confluent.io/hub/jcustenborder/kafka-connect-spooldir)**: For loading files in formats such as CSV, JSON, etc.


- **[JDBC Connector (Source and Sink)](https://www.confluent.io/hub/confluentinc/kafka-connect-jdbc)**: For connecting to JDBC-compatible databases.


- **[iGrafx Sink Connector](#igrafx-aggregation-main-aggregation-and-igrafx-sink-connector)**: For sending data from Kafka topics to an iGrafx project.

  You have two options to install the iGrafx Sink connector:
  1. **Build the Connector Jar**: Follow the instructions in the [iGrafx Connectors section](#compilation-and-deployment-on-liveconnect) to build the connector JAR.
  2. **Retrieve the Connector Jar from the pipeline**.

> Note that you may also download the iGrafx UDFs by following [similar commands](#igrafx-udfs).


### Configuration for a Specific Kafka Topic

The `igrafx-liveconnect` template can be deployed on a separate VM from the main application.

However, to ensure proper communication, the Kafka registry and broker associated with the topic must be accessible to the `api` container of the target application. This requires opening the registry and Kafka broker ports on the VM host where they are installed and confirming that the host is reachable from the `api` service.

To set up a workgroup with LiveConnect:

- **Set the Workgroup ID:** Define the workgroup ID in the `.env` file under `WORKGROUP_ID`.
- **Configure Kafka Connection in Database:** In the `WORKGROUPS` table in PostgreSQL, update the `KAFKA_BROKER` and `KAFKA_REGISTRY` columns with the appropriate URLs. For example:
  - `KAFKA_BROKER`: `http://kafka-broker:29092`
  - `KAFKA_REGISTRY`: `http://schema-registry:8081`

### Example Configuration for Cross-VM Communication

If the VMs are on the same private network and ports have been opened on the LiveConnect VM, you can configure the `WORKGROUPS` table as follows:

- **Kafka Broker URL:** Set `KAFKA_BROKER` to `http://192.168.1.128:19092`
- **Kafka Registry URL:** Set `KAFKA_REGISTRY` to `http://192.168.1.128:8081`

Once configured, the workgroup administrator can activate the Kafka topic, allowing the topic to receive updates on all cases in a project during project updates.


### Data-Transform Database

A PostgreSQL database is available to perform data transformations that are not yet supported in ksqlDB. This setup allows you to add additional columns or perform advanced processing on data before it's ingested back into Kafka.

The following example demonstrates how to use an intermediate PostgreSQL database to generate an additional column `cnt`, which numbers events within each case (identified here by the `INCIDENT` column).

#### Step 1: Create a Table with Auto-Increment Index `id`

The auto-increment `id` index allows the ksqlDB connector to continuously retrieve the latest data. If available, other fields (such as timestamp or unique event identifier) can also serve this purpose.

> **Note:** This table can be set up to create automatically on initial launch (see `conf/pg-initdb.d/`).

Example command to create the table in your local PostgreSQL instance (accessible on the default port, with connection details in the `.env` file):

```sql
CREATE TABLE public."JDBC_TABLE" (
  id SERIAL PRIMARY KEY NOT NULL
);
```
#### Step 2: Feed the Table from a Kafka Topic Using a JDBC Sink Connector
The following JDBC sink connector populates the PostgreSQL ``JDBC_TABLE`` table from the ``JDBC_TABLE`` Kafka topic:

``` 
CREATE SINK CONNECTOR JDBC_SINK_01 WITH (
  'connector.class'          = 'io.confluent.connect.jdbc.JdbcSinkConnector',
  'key.converter'             = 'org.apache.kafka.connect.storage.StringConverter',
  'topics'                         = 'JDBC_TABLE',
  'table.name.format'     = 'JDBC_TABLE',
  'connection.url'           = 'jdbc:postgresql://data-transform:5432/transform?verifyServerCertificate=false',
  'connection.user'          = 'datamanager',
  'connection.password'      = '1r8P!eXx',
  'auto.evolve'              = 'true'
);
```

#### Step 3: Read Data from the Table Using a JDBC Source Connector
The following JDBC source connector reads data from the PostgreSQL table and includes a generated ``cnt`` column that assigns sequential numbers to events within each ``INCIDENT`` case.
The ``query`` parameter in the connector specifies this transformation:
``` 
CREATE SOURCE CONNECTOR JDBCSOURCEConnector1 WITH (
    'connector.class' = 'io.confluent.connect.jdbc.JdbcSourceConnector',
    'tasks.max' = '1',
  'connection.url'           = 'jdbc:postgresql://data-transform:5432/transform?verifyServerCertificate=false',
  'connection.user'          = 'datamanager',
  'connection.password'      = '1r8P!eXx',
    'mode' = 'incrementing',
    'incrementing.column.name' = 'id',
    'numeric.mapping' = 'best_fit',
    'topic.prefix' = 'jdbc_cnt_case_lines',
    'query' = 'SELECT * , ROW_NUMBER() OVER(PARTITION BY INCIDENT ORDER BY id ASC) as cnt from JDBC_TABLE'
);
```

### SFTP Server Configuration

An SFTP server may be necessary to allow users to regularly upload CSV files for data updates.
A pre-configured SFTP server is included in the `docker-compose` setup, using the [corilus/sftp container](https://hub.docker.com/r/corilus/sftp).

Furthermore, the `docker-compose.yml` file provides options to configure:
- **SFTP User and Password:** Define the username and password for accessing the SFTP server.
- **File Directory and UID:** Specify the local directory where uploaded files will be stored, along with the user ID (UID) for permissions.
- **Local Port:** Set the port on which the SFTP server will be accessible.

Ensure that any directories or files uploaded via the SFTP server match the directory mounts used by the `connect` service in `docker-compose.yml`. This alignment is particularly important if changes or additional users are added, to maintain seamless file access between the `connect` and `sftp` containers.

### Connecting to the SFTP Server

To connect to the SFTP server using the default user `foo`, you can use an SFTP client such as **FileZilla** or **WinSCP**. Connect to `localhost` on the port specified in the `docker-compose` file (default is `2222`).

- **Username:** `foo`
- **Password:** Use the password defined in `docker-compose.yml`
- **Directory:** Upload files to the directory specified in `docker-compose.yml`

You can connect via command line:

```bash
sftp -P 2222 foo@<host-ip>
```
