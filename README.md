# Real-Time Data Processing Pipeline

This project implements a real-time data processing pipeline using Kafka and Spark to analyze live Wikipedia edits.

## Architecture
- **Data Ingestion:** A Python producer fetches live data from the Wikimedia EventStream and pushes it to a Kafka topic.
- **Real-Time Processing:** A Spark Streaming job consumes the data from Kafka, performs windowed aggregations, and prints the results to the console.
- **Infrastructure:** The entire pipeline is orchestrated using Docker Compose.

## How to Run
1. Ensure Docker Desktop is running.
2. Run `docker-compose up` to start the services.
3. In a new terminal, run the producer: `cd data_producer && python producer.py`
4. In a third terminal, submit the Spark job: `docker exec spark-master spark-submit ...`