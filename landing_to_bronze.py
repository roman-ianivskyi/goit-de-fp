import requests
from pyspark.sql import SparkSession

TABLES = ["athlete_bio", "athlete_event_results"]

def download_data(local_file_path):
    url = "https://ftp.goit.study/neoversity/"
    downloading_url = url + local_file_path + ".csv"
    print(f"Downloading from {downloading_url}")
    response = requests.get(downloading_url)

    # Check if the request was successful (status code 200)
    if response.status_code == 200:
        # Open the local file in write-binary mode and write the content of the response to it
        with open(local_file_path + ".csv", 'wb') as file:
            file.write(response.content)
        print(f"File downloaded successfully and saved as {local_file_path}")
    else:
        exit(f"Failed to download the file. Status code: {response.status_code}")


def process_landing_to_bronze() -> None:
    spark = (
        SparkSession.builder
        .appName("LandingToBronze")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        for table in TABLES:
            download_data(table)

            csv_path = f"{table}.csv"
            bronze_path = f"bronze/{table}"

            df = (
                spark.read
                .option("header", "true")
                .option("inferSchema", "true")
                .option("quote", '"')
                .option("escape", '"')
                .csv(csv_path)
            )

            df.write.mode("overwrite").parquet(bronze_path)
            print(f"Saved {df.count()} rows to {bronze_path}")
            df.show(5, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    process_landing_to_bronze()