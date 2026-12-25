# Canonical Schema Specification (`Silver Layer`)

This document defines the unified **23-column Canonical Schema** used in the **Silver Layer** of the `nyc-mobility-lakehouse` pipeline. It harmonizes trip records from **Yellow Taxi**, **Green Taxi**, and **High-Volume For-Hire Vehicles (FHVHV — Uber/Lyft)** into a single schema to enable cross-service analytics, fee burden tracking, driver economics, and automated data quality auditing.

## Schema Mapping Table

| Canonical Column | Data Type | Yellow Taxi | Green Taxi | fhvhv (Uber/Lyft) | Business & DE Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1. Identification & Source** | | | | | |
| `service_group` | `STRING` | `'traditional'` | `'traditional'` | `'rideshare'` | Primary competition segment (*BQ1*). |
| `service_type` | `STRING` | `'yellow'` | `'green'` | `'fhvhv'` | Used for physical partitioning (`partitionBy`). |
| `vendor_id` | `STRING` | `VendorID` | `VendorID` | `hvfhs_license_num` | Provider/platform ID (e.g., Uber=`HV0003`, Lyft=`HV0005`) for anomaly auditing (*Group 3*). |
| **2. Time & Space** | | | | | |
| `pickup_datetime` | `TIMESTAMP` | `tpep_pickup_datetime` | `lpep_pickup_datetime` | `pickup_datetime` | Pickup timestamp (used to join with Weather & Holiday APIs). |
| `dropoff_datetime` | `TIMESTAMP` | `tpep_dropoff_datetime` | `lpep_dropoff_datetime` | `dropoff_datetime` | Dropoff timestamp. |
| `trip_duration_minutes` | `DOUBLE` | *(Derived)* | *(Derived)* | `trip_time / 60.0` | `(dropoff - pickup) / 60` — used to compute `revenue_per_minute` (*Group 1*). |
| `pu_location_id` | `INT` | `PULocationID` | `PULocationID` | `PULocationID` | Pickup taxi zone ID (joined with `taxi_zone_lookup.csv`). |
| `do_location_id` | `INT` | `DOLocationID` | `DOLocationID` | `DOLocationID` | Dropoff taxi zone ID. |
| `trip_distance_miles` | `DOUBLE` | `trip_distance` | `trip_distance` | `trip_miles` | Trip distance in miles. |
| `passenger_count` | `INT` | `passenger_count` | `passenger_count` | `NULL` | Not provided by fhvhv → populated as `NULL`. |
| **3. Financials, Fees & Payment** | | | | | |
| `fare_amount` | `DOUBLE` | `fare_amount` | `fare_amount` | `base_passenger_fare` | Base fare before surcharges, tolls, and tips. |
| `tip_amount` | `DOUBLE` | `tip_amount` | `tip_amount` | `tips` | Customer tip *(Note: Taxi records tips for card payments only)*. |
| `tolls_amount` | `DOUBLE` | `tolls_amount` | `tolls_amount` | `tolls` | Bridge/tunnel tolls (*BQ2*). |
| `congestion_surcharge` | `DOUBLE` | `congestion_surcharge` | `congestion_surcharge` | `congestion_surcharge` | Congestion pricing surcharge (*BQ2*). |
| `cbd_congestion_fee` | `DOUBLE` | `cbd_congestion_fee` | `cbd_congestion_fee` | `cbd_congestion_fee` | CBD area Congestion Fee (*BQ2*). |
| `airport_fee` | `DOUBLE` | `Airport_fee` | `0.0` | `airport_fee` | Airport pickup/dropoff fee (Green defaults to `0.0`), in PySpark use F.col("Airport_fee") alias("airport_fee") |
| `total_amount` | `DOUBLE` | `total_amount` | `total_amount` | *(Derived)* | For fhvhv: `base_passenger_fare + tolls + bcf + sales_tax + congestion_surcharge + airport_fee + tips + cbd_congestion_fee`. |
| `driver_pay` | `DOUBLE` | `NULL` | `NULL` | `driver_pay` | Net driver payout — used to compute **Take Rate** for fhvhv (*Group 1*). |
| `payment_type` | `STRING` | `payment_type` | `payment_type` | `'card_app'` | Taxi code mapping (`1`→`'card'`, `2`→`'cash'`, else→`'other'`); fhvhv defaults to `'card_app'` (*Group 3*). |
| **4. Analytics Flags & DE Governance** | | | | | |
| `year` | `INT` | *(From pickup)* | *(From pickup)* | *(From pickup)* | Physical partition key (`partitionBy`). |
| `month` | `INT` | *(From pickup)* | *(From pickup)* | *(From pickup)* | Physical partition key (`partitionBy`). |
| `pickup_hour_key` | `TIMESTAMP` | *(Truncated to hour)* | *(Truncated to hour)* | *(Truncated to hour)* | Join key for **Open-Meteo Weather API** (e.g., `2025-01-15 14:00:00`). |
| `ingested_at` | `TIMESTAMP` | `current_timestamp()` | `current_timestamp()` | `current_timestamp()` | Audit column recording pipeline execution time. |

---