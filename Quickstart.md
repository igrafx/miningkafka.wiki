This Quickstart guide covers setting up iGrafx Kafka Modules, 
from cloning the repository to managing data streams and transformations. 
It includes instructions for configuring **LiveConnect**, 
using the **ksqlDB CLI** and **Kafka UI** to manage topics and connectors, 
setting up **iGrafx Connectors** for streaming data, and implementing **User Defined Functions (UDFs)** for custom data transformations. 
Each component can be run locally, giving you flexibility for testing and development.


To use the iGrafx Kafka Modules, first, clone the repository:

```
git clone https://github.com/igrafx/miningkafka.git
```
Then, make sure you have Docker and Docker Compose installed on your system. 
Follow these links for installation instructions:
- [Docker](https://docs.docker.com/get-started/get-docker/)
- [Docker Compose](https://docs.docker.com/compose/install/)

### iGrafx Liveconnect: Quickstart

To launch **LiveConnect** run the following command:
```
cd igrafx-liveconnect/docker-compose/
make liveconnect
````

To stop **LiveConnect** run the following command:
```
make liveconnect-down
```
Furthermore, if you want to remove all the streams, tables or connectors and delete the data you inserted during your tests, 
you can delete the ``/data`` folder that is in the ``/docker-compose`` directory.


### ksqlDB CLI and Kafka UI: Quickstart
With liveconnect running, you can now connect to the **ksqlDB CLI** that will allow you to send the desired commands.

Type the following command from /docker-compose in a terminal to connect to the CLI:
````bash
docker-compose exec ksqldb-cli ksql http://ksqldb-server:8088
````
Once in the CLI, you can send ksql commands, and you can quit it by typing ``exit``.

Moreover, Kafka UI is a user interface you can use to get information about your kafka cluster, 
the topics, the ksql pipelines you created and more.

You can then access it at http://localhost:9021/.

The credentials for Kafka UI are set in the ``docker-compose.yml`` file, within the ``JAVA_OPTS`` variable.
``-Dspring.security.user.name`` is the username and ``-Dspring.security.user.password`` is the password.

### iGrafx Connectors: Quickstart
If you want to use the iGrafx Connectors to send data from Kafka to the Process360 Live, 
you must  go to the ``igrafx-connectors`` directory as follows:

```bash
cd igrafx-connectors/
```
Then, you can build the desired JAR file using the following command:

```
sbt aggregationMain/assembly
````
Once the **JAR** is created, you can find it in the ``/igrafx-connectors/artifacts`` repository. 
Copy the latest **JAR** and paste it in the ``/docker-compose/connect-plugins/`` directory of the iGrafx Liveconnect module.

Now, by relaunching Liveconnect with the ``make liveconnect`` command, you will now be able to use the connector in ksql.

Furthermore, if you wish to check the status of the connectors you created, use the following command in the **ksqlDB CLI**:

````sql
SHOW CONNECTORS;
````
Finally, if one connector has a ``FAILED`` state, you can check the logs in ``Kafka-connect`` by using the following command from the ``/docker-compose`` directory in the Liveconnect module :
````bash
docker-compose logs -f connect
````

### iGrafx UDFs: Quickstart
UDFs (User Defined Functions) are useful for applying custom transformations to each value in a specific column of a stream.

You can create custom UDFs and integrate them into LiveConnect, making them available for use in data pipelines to enhance processing and transformation capabilities.

If you want to use the iGrafx UDFs, you must first go to the ``igrafx-udfs`` directory as follows:

```bash
cd igrafx-udfs/
```
Then, you can build the desired JAR file containing all the UDFsusing the following command:

```bash
sbt assembly
```
Once the **JAR** is created, you can find it in the ``/igrafx-udfs/target/scala-2.13`` repository. 
Copy the latest **JAR** and paste it in the ``/docker-compose/extensions/`` directory of the iGrafx Liveconnect module. 
If this directory doesn't exist, you can create it.

Now, by relaunching Liveconnect with the ``make liveconnect`` command, you will now be able to use the UDFs in ksql.

Moreover, you can display a list of available UDFs using the following command in the **ksqlDB CLI**:


````sql
SHOW FUNCTIONS;
````
You can also check the documentation of a given UDF by using the following command:

````sql
DESCRIBE FUNCTION <UDF_NAME>;
````
Where <UDF_NAME> is the name of the UDF you want to check the documentation of.
