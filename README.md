# Weather-Streaming-report

🌦️ Weather Streaming to Azure Event Hub

This project demonstrates how to stream real-time weather data from WeatherAPI
 into Azure Event Hub using PySpark Structured Streaming in Databricks.

The pipeline fetches current weather, 3-day forecast, and alerts for a given location, flattens the JSON response, and streams the structured data into Event Hub for downstream analytics or real-time dashboards.

🚀 Features

Retrieves:

Current weather conditions 🌤️

3-day forecast 📅

Weather alerts ⚠️

Flattens and normalizes nested JSON data

Streams enriched weather data to Azure Event Hub

Uses PySpark Structured Streaming (rate source for testing)

Handles Event Hub producer lifecycle within each batch

📂 Project Structure
Weather-Streaming-report/
│-- weather_streaming.py   # Main streaming pipeline code
│-- README.md              # Documentation

🔑 Requirements

Databricks workspace

Azure Event Hub (with connection string)

WeatherAPI key

Secrets stored in Databricks:

eventhub-connection-string

weatherAPiKey

⚙️ Setup
1. Install Required Libraries

In your Databricks cluster, install:

azure-eventhub

requests

%pip install azure-eventhub requests

2. Store Secrets in Databricks
dbutils.secrets.put(scope="key-scope", key="eventhub-connection-string", string_value="YOUR_EVENTHUB_CONNECTION")
dbutils.secrets.put(scope="key-scope", key="weatherAPiKey", string_value="YOUR_WEATHERAPI_KEY")

3. Configure Event Hub

Create an Event Hub namespace and Event Hub instance in Azure.

Copy the connection string with Send permission.

4. Run the Streaming Job

Execute the script in a Databricks notebook or job:

streaming_df = spark.readStream.format("rate").option("rowsPerSecond", 1).load()

query = streaming_df.writeStream.foreachBatch(
    lambda df, id: process_batch(df, id, eventhub_connection_str, weather_api_key, eventhub_name)
).start()

query.awaitTermination()

📊 Output Data Schema

The pipeline sends structured JSON like:

{
  "name": "Chennai",
  "region": "Tamil Nadu",
  "country": "India",
  "lat": 13.08,
  "lon": 80.27,
  "localtime": "2025-09-30 12:00",
  "condition_text": "Partly cloudy",
  "wind_mph": 5.6,
  "humidity": 78,
  "forecast": [
    {"date": "2025-09-30", "maxtemp_c": 32.5, "mintemp_c": 26.0, "condition": "Sunny"}
  ],
  "alerts": [
    {"headline": "Heat Alert", "severity": "Moderate", "description": "High temperatures", "instruction": "Stay hydrated"}
  ]
}

📌 Notes

For testing, the rate source generates 1 row/second. Replace with real streaming sources as needed.

Each batch sends flattened JSON payloads to Event Hub.

Ensure your Azure subscription has enough quota (free trial accounts have reduced Event Hub throughput units).
