# Real Estate Price Analysis in Albania (2015–2025)
## Introduction

This project analyzes real estate listings published on MerrJep, one of the largest classified marketplaces in Albania, by collecting historical listings, processing and cleaning the data using a modern lakehouse pipeline in Databricks and Apache Spark, and evaluating the evolution of real estate prices across Albanian cities. The data is ingested through a structured pipeline that progresses from Bronze → Silver layers, enabling a comparison of historical prices (starting from 2015) with current listings.  
Below is a snapshot of the project’s output visualized in Power BI:
![1](images/1.png)


The final goal is to produce insights on how real estate prices have evolved in Albania over the past decade.

### Table of Contents

1. [Data Source and Web Scraping](#1-data-source-and-web-scraping)
2. [Python Scraping Script](#2-python-scraping-script)
3. [Data Storage Strategy](#3-data-storage-strategy)
4. [Bronze Layer – Raw Data Ingestion](#4-bronze-layer--raw-data-ingestion)
5. [Silver Layer – Data Transformation Pipeline](#5-silver-layer--data-transformation-pipeline)
6. [Data Cleaning and Outlier Handling](#6-data-cleaning-and-outlier-handling)
7. [Analytical Objective](#7-analytical-objective)
8. [Project Limitations and Observations](#8-project-limitations-and-observations)

### 1. Data Source and Web Scraping

The dataset used in this project was collected by scraping public listing pages from MerrJep. Before starting the scraping process, I verified that the website allows automated access by reviewing its 
- **robots.txt file**
- **sitemap.xml**

These files define which parts of the website can be crawled. Once confirmed, I proceeded to extract listing URLs directly from the website sitemap, which contains links to individual real estate listings published over the past 10 years.

### 2. Python Scraping Script

The scraping process was implemented using Python with the following libraries:
- requests
- BeautifulSoup
- xml.etree.ElementTree
- json
- regex
- datetime

The full script can be found in this repository:  
scripts/merrjep_scraper.py

The script performs the following steps:  
#### 2.1 Reads the Sitemap Index from https://www.merrjep.al/sitemap.xml. 
This file contains links to multiple sitemap files that store thousands of listing URLs.

#### 2.2 Extracts Listing URLs. 
From each sitemap file, the script extracts URLs that match real estate categories such as apartments, houses, villas, commercial properties. Only URLs ending with numeric listing IDs are kept, for example: https://www.merrjep.al/apartament/123456

#### 2.3 Scrapes Listing Data. 
Each listing page is parsed using BeautifulSoup, extracting fields such as:
- listing_id
- price
- currency
- city
- address
- number of rooms
- condition
- area in square meters
- listing type
- seller type
- publication date

These values correspond to the fields currently visible in the MerrJep UI. Because the website structure evolved over time, some fields did not exist in older listings, therefore in those cases the script returns null values.

#### 2.4 Extracts the Listing ID. 
The listing ID is extracted directly from the URL.   
For example: https://www.merrjep.al/apartament/123456   
Listing ID → 123456

#### 2.5 Saves the Data as Raw JSON. 
All scraped listings are stored as raw JSON files.    
Example output:      
merrjep_listings_20240625_153015.json    
This dataset represents the raw data layer of the pipeline.

### 3. Data Storage Strategy

The project uses a lakehouse architecture implemented in Databricks. Raw scraped files are stored in a schema called iron, where three volumes were created to organize the data. One of these volumes, raw_json, is used to store the raw scraped files generated during the data collection process. The files are stored in the following path: /Volumes/workspace/iron/raw_files/raw_json/real_estate/. Ideally, the pipeline would ingest data directly from Azure Data Lake Storage Gen2; however, this feature is limited in the free version of Databricks. As a result, the raw JSON files are uploaded directly into the Databricks volume before being processed by the pipeline.

### 4. Bronze Layer – Raw Data Ingestion

The Bronze layer represents the raw ingestion stage of the pipeline. Raw JSON files are ingested using Databricks Auto Loader, which enables incremental ingestion of files as they arrive in the storage location. The ingestion process is implemented as a streaming pipeline using spark.readStream with the cloudFiles format, allowing the system to automatically detect and load newly added files. A predefined schema is applied to enforce a consistent structure across all incoming JSON records, including fields such as listing_id, price, currency, city, address, rooms, condition, area_m2, listing_type, seller_type, and published_date.

The ingestion pipeline incorporates several important characteristics, including streaming ingestion, schema enforcement, idempotent processing, checkpointing, and incremental batch processing. Checkpointing ensures that previously ingested files are not reprocessed, allows the pipeline to recover from potential failures, and guarantees idempotent behavior during ingestion. In this project, five batches of scraped data were uploaded, and all raw records are stored in Delta format within the Bronze layer of the lakehouse architecture implemented in Databricks.

### 5. Silver Layer – Data Transformation Pipeline
The full script can be found in this repository:  
scripts/etl.py

![2](images/2.png)

The Silver layer is responsible for data cleaning, normalization, and feature engineering. This stage of the pipeline was implemented using Delta Live Tables within Databricks, where multiple transformations are applied sequentially to improve data quality and prepare the dataset for analytical use.

#### 5.1 Data Quality Validation

Records with missing listing_id values are automatically removed to ensure each record can be uniquely identified:
```python
@dlt.view(name="original_table")
@dlt.expect_all_or_drop({"rule": "listing_id IS NOT NULL"})
def original_table():
    df = (spark.readStream
        .format("delta")
        .load("/Volumes/workspace/bronze/bronze_volume/real_estate/merrjep/query/")
    )
    return df
```
Listings that have both price and area missing are filtered out, and rental listings are removed since the project focuses only on property sales:
```python
df = (
    df.filter(~(col("price").isNull() & col("area_m2").isNull()))
      .filter(~(col("listing_type").isin("Jepet me qera", "Kërkohet me qera")))
)
```
#### 5.2 Currency Normalization

Some listings are published in Albanian Lek (LEK) instead of Euro (EUR). These values are converted to EUR:
```python
df = df.withColumn(
    "price", 
    when(col("currency") == "LEK", col("price") * 0.010).otherwise(col("price"))
).withColumn(
    "currency",
    when(col("currency") == "LEK", lit("EUR")).otherwise(col("currency"))
)
```
#### 5.3 Cleaning Room and Area Values

Room counts may contain decimals or commas, e.g., "3,5 rooms". These are cleaned and rounded:
```python
df = df.withColumn("rooms", ceil(regexp_replace(col("rooms"), ",", ".").cast(DoubleType())).cast(IntegerType()))
```
Area values often include textual units, e.g., "120 m2". These are cleaned and converted to numeric:
```python
df = df.withColumn("area_m2", regexp_replace(col("area_m2"), " m2", "").cast(DoubleType()))
```
#### 5.4 Date Standardization

Published dates are written using Albanian month abbreviations:
```python
month_map = {
    'jan': '01', 'shk': '02', 'mar': '03', 'pri': '04', 'maj': '05',
    'qer': '06', 'korr': '07', 'gush': '08', 'sht': '09', 'tet': '10',
    'nën': '11', 'dhj': '12'
}

expr_col = trim(col("published_date"))
for alb, num in month_map.items():
    expr_col = regexp_replace(expr_col, alb, num)

df = df.withColumn("published_date", to_date(expr_col, "MM dd yyyy"))
```
#### 5.5 Outlier Detection

To remove unrealistic listings, interquartile range (IQR) bounds are applied on price, area, and price per square meter:
```python
bounds = df.select(
    percentile_approx("price", [0.25, 0.75]).alias("p_quant"),
    percentile_approx("area_m2", [0.25, 0.75]).alias("a_quant")
).select(
    (lit(20000)).alias("p_low"),
    (col("p_quant")[1] + 5.0 * (col("p_quant")[1] - col("p_quant")[0])).alias("p_high"),
    (col("a_quant")[0] - 0.15 * (col("a_quant")[1] - col("a_quant")[0])).alias("a_low"),
    (col("a_quant")[1] + 5.0 * (col("a_quant")[1] - col("a_quant")[0])).alias("a_high")
)

df = df.crossJoin(broadcast(bounds)) \
       .filter((col("price").between(col("p_low"), col("p_high"))) & 
               (col("area_m2").between(col("a_low"), col("a_high")))) \
       .drop("p_low", "p_high", "a_low", "a_high")
```
#### 5.6 Missing Value Estimation
Listings with price but missing area, or area but missing price, have missing values estimated using the average price per square meter for the city:
```python
price_sqm = df.groupBy("city").agg(ceil(avg("price")/avg("area_m2")).alias("price_per_sqm"))

df = df.join(price_sqm, on="city", how="left") \
       .withColumn("price", when(col("price").isNull(), ceil(col("price_per_sqm") * col("area_m2"))).otherwise(col("price"))) \
       .withColumn("area_m2", when(col("area_m2").isNull(), ceil(col("price") / col("price_per_sqm"))).otherwise(col("area_m2")))
```
Finally, the pipeline performs missing value estimation for incomplete listings. In cases where a listing contains price but no area, or area but no price, the missing value is estimated using the average price per square meter for the corresponding city, allowing the dataset to retain otherwise useful records while maintaining reasonable accuracy for analytical purposes.
![3](images/3.png)

### 6. Data Cleaning and Outlier Handling

A major challenge in this project was the presence of troll or unrealistic listings on the MerrJep platform. Examples included extremely high or low prices, fake listings, and incorrect area values. Because the goal of the project was to accurately estimate real price trends, these outliers had to be carefully identified and removed. As a result, a significant portion of records was filtered out to ensure that the remaining dataset was reliable and suitable for meaningful analysis. Outlier handling was performed using both statistical methods and domain specific rules, which helped maintain the integrity of the final results.

### 7. Analytical Objective

After the data was cleaned and transformed, the dataset was used to calculate key real estate metrics, including the average price per square meter, average price per city, and the evolution of prices over time. The final analysis compares historical listings from 2015 with current listings in the present year, enabling a comprehensive estimation of 10 year changes in real estate prices across major Albanian cities. These insights provide a clear picture of long term trends and help identify areas with significant price growth or stability.

### 8. Project Limitations and Observations

Web Scraping Complexity: The scraping process itself was relatively straightforward. No external frameworks were required, as the entire extraction pipeline was implemented in pure Python. The website’s structure, including its sitemap, made it easy to collect listing URLs efficiently.

Data Quality Issues: The biggest challenge of the project was maintaining data quality. The MerrJep platform contains many unrealistic or troll listings, including extreme outliers, fake listings, and incorrect area or price values. These anomalies had to be carefully filtered using both statistical methods and domain knowledge, to ensure that the final dataset was reliable for meaningful analysis.

Predictive Modeling Limitations: While a natural extension of this project would be to build a price prediction model, the dataset contains fewer than 1000 reliable records across the country. This is not sufficient for creating an accurate forecasting model. Although it would be technically possible to build a predictive model, the results would likely lack reliability due to the limited and noisy data.

Final Note

Thank you for taking the time to read through this project. The primary goal was to demonstrate end to end data engineering skills, including building a modern lakehouse pipeline and handling real world data quality challenges, while also providing actionable insights into real estate price trends in Albania over the past decade. I hope this project provides a clear view of both the technical implementation and the analytical outcomes, and that you enjoyed reading it.