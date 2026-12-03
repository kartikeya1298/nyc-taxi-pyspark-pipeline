# NYC Yellow Taxi: big data pipeline with PySpark

An end-to-end PySpark pipeline on about 9.5 million NYC Yellow Taxi trips (January to March 2024): cleaning, analysis, partitioned parquet storage, fare prediction with Spark MLlib, cross-validated tuning, and zone enrichment with a broadcast join.

**Tech:** PySpark 4.0.5 on Google Colab, Spark SQL functions, Spark MLlib Pipelines (StringIndexer, OneHotEncoder, VectorAssembler, regressors), CrossValidator, RegressionEvaluator, pandas and matplotlib.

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

The full table is in [results/model_results.csv](results/model_results.csv).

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
