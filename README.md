# NYC Yellow Taxi: big data pipeline with PySpark

An end-to-end PySpark pipeline on about 9.5 million NYC Yellow Taxi trips (January to March 2024): cleaning, analysis, partitioned parquet storage, fare prediction with Spark MLlib, cross-validated tuning, zone enrichment with a broadcast join, and analysis with Spark SQL (joins and window functions).

**Tech:** PySpark 4.0.5 on Google Colab, Spark SQL (temp views, joins, CASE WHEN, window functions), Spark MLlib Pipelines (StringIndexer, OneHotEncoder, VectorAssembler, regressors), CrossValidator, RegressionEvaluator, pandas and matplotlib.

## Data

[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page): Yellow Taxi trip records for January, February and March 2024 (three parquet files), plus the TLC Taxi Zone Lookup Table.

The data is not included in this repository. Download it from the TLC page.

## Pipeline

1. **Setup:** mount Google Drive, install PySpark, start a SparkSession, and load the three monthly parquet files (9,554,778 rows, 19 columns).
2. **Cleaning and features:** keep trips with fare > 0, distance > 0, drop-off after pickup, pickup between Jan 1 and Mar 31 2024, duration up to 180 minutes and distance up to 100 miles. Add `trip_duration_min`, `pickup_hour` and `pickup_weekday`. 9,204,689 rows remain (350,089 removed).
3. **Analysis and storage:** cache the cleaned DataFrame, look at trips by hour, weekday and pickup zone, and average fare and tip by hour. Write the cleaned data back as parquet partitioned by `pickup_month` (7 files, 211.7 MB).
4. **First model:** Spark ML Pipeline (StringIndexer, VectorAssembler, GBTRegressor) predicting `fare_amount` from trip distance, trip duration, pickup hour, weekday, pickup zone and drop-off zone. Time-based split: train on a 20% sample of January and February (1,154,539 trips), test on all of March (3,437,626 trips). Baseline: average fare per mile x distance.
5. **Model comparison and tuning:** Linear Regression (one-hot encoded hour, weekday and zones), Random Forest and GBT on the same split. Tune GBT with 3-fold CrossValidator over maxDepth [5, 8] and maxIter [30, 60], then retrain the best settings on the full training sample. Also train an "upfront fare" model without trip duration, using only what is known before the trip starts.
6. **Enrichment and charts:** broadcast-join the 265-zone TLC lookup table to get zone and borough names, and save five charts.
7. **Spark SQL analysis:** register the cleaned trips and the zone lookup as temp views (`trips`, `zones`) and answer four questions with `spark.sql()`: top 10 pickup zones (JOIN), trips and average fare by hour (GROUP BY), weekday vs weekend (CASE WHEN), and the top 3 zones in each borough (`RANK() OVER (PARTITION BY borough ORDER BY trips DESC)`).

## Results

Fare prediction on March, a month the models never saw (errors in USD):

| Model | R² | RMSE | MAE |
|---|---|---|---|
| GBT tuned (depth 5, 60 iters) | 0.933 | 4.42 | 1.38 |
| GBT (depth 6, 30 iters) | 0.932 | 4.45 | 1.45 |
| Random Forest (30 trees, depth 10) | 0.931 | 4.46 | 1.40 |
| Linear Regression | 0.913 | 5.03 | 1.96 |
| Upfront GBT (no trip duration) | 0.912 | 5.07 | 2.37 |
| Baseline (fare per mile x distance) | 0.623 | 10.45 | 5.88 |

- Cross-validation picked maxDepth 5 and maxIter 60 (average RMSE 4.40). Depth 8 did worse (4.76 and 4.81), a sign of overfitting.
- The tuned GBT cuts the baseline RMSE by more than half (10.45 to 4.42).
- The upfront model, without trip duration, still reaches R² 0.912.
- Trip distance is by far the strongest feature, followed by trip duration and drop-off zone.

Demand patterns:

- Busiest pickup hour is 6 PM; busiest day is Thursday, quietest is Monday.
- The highest average tip is at 5 AM ($3.83, with an average fare of $27.02).
- About 90% of pickups are in Manhattan.
- Top pickup zones: Midtown Center, Upper East Side South, JFK Airport, Upper East Side North, Midtown East, Times Sq/Theatre District, Penn Station/Madison Sq West, Lincoln Square East, LaGuardia Airport, Upper West Side South.

Spark SQL (Step 7):

| Day type | Trips | Avg fare (USD) | Avg distance (miles) |
|---|---|---|---|
| Weekday | 6,603,816 | 18.84 | 3.29 |
| Weekend | 2,600,873 | 18.38 | 3.31 |

- Weekdays carry 72% of trips, but fares and distances are almost the same on weekends.
- Trips peak at 6 PM (666,564) and are lowest at 4 AM (52,759); the average fare is highest at 5 AM ($27.02).
- Top zone in each borough (window function): Midtown Center (Manhattan, 441,788), JFK Airport (Queens, 408,109), Downtown Brooklyn/MetroTech (Brooklyn, 5,343), Mott Haven/Port Morris (Bronx, 1,780), Newark Airport (EWR, 182), Arrochar/Fort Wadsworth (Staten Island, 63). `RANK()` gives ties the same rank, so Staten Island has two zones at rank 2.

The full model table is in [results/model_results.csv](results/model_results.csv).

## Charts

![Trips by pickup hour](plots/1_trips_by_hour.png)

![Trips by pickup weekday](plots/2_trips_by_weekday.png)

![Top 10 pickup zones](plots/3_top_pickup_zones.png)

![Actual vs predicted fare](plots/4_actual_vs_predicted.png)

![Feature importance](plots/5_feature_importance.png)

## How to run

1. Download the January, February and March 2024 Yellow Taxi parquet files from the [TLC page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
2. Put them in a Google Drive folder named `Project` (so the path is `MyDrive/Project/yellow_tripdata_2024-0*.parquet`).
3. Open `nyc_taxi_pyspark_pipeline.ipynb` in Google Colab and run all cells. The notebook installs PySpark, downloads the zone lookup table, and writes the cleaned data, models and charts back to `MyDrive/Project/`.

## Repository contents

```
nyc_taxi_pyspark_pipeline.ipynb   full pipeline with outputs
plots/                            the five charts
results/model_results.csv         model comparison on March
requirements.txt
```
