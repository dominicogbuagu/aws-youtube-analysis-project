# 📊 YouTube Data Engineering Pipeline (AWS)

A serverless AWS data engineering pipeline that ingests raw YouTube
statistics data, transforms it, and stores optimized, partitioned
parquet datasets for analytics.

## 🚀 Technologies Used

-   AWS Lambda
-   AWS Glue
-   Amazon S3
-   AWS Glue Data Catalog
-   PySpark
-   awswrangler
-   Parquet
-   Python 3

------------------------------------------------------------------------

## 🏗️ Architecture Overview

<img src="architecture.jpeg">

Raw JSON files land in S3 →\
Lambda processes & converts to parquet →\
Glue job transforms & partitions →\
Final dataset stored in S3 (analytics-ready)

Raw Data (S3) ↓ AWS Lambda (JSON → Parquet) ↓ Cleansed Layer (S3) ↓ AWS
Glue Job (Transformations) ↓ Partitioned Parquet Dataset (S3) ↓ Glue
Data Catalog

------------------------------------------------------------------------

## 📁 Project Structure

. ├── lambda/ │ └── lambda_function.py │ ├── glue/ │ └──
youtube_glue_job.py │ └── README.md

------------------------------------------------------------------------

## 🧠 Data Schema

  Column                   Type
  ------------------------ ---------
  video_id                 string
  trending_date            string
  title                    string
  channel_title            string
  category_id              long
  publish_time             string
  tags                     string
  views                    long
  likes                    long
  dislikes                 long
  comment_count            long
  thumbnail_link           string
  comments_disabled        boolean
  ratings_disabled         boolean
  video_error_or_removed   boolean
  description              string
  region                   string

------------------------------------------------------------------------

## ⚡ Performance Optimizations

-   Predicate pushdown reduces scanned data
-   Parquet improves query speed
-   Partitioning by region enhances Athena performance
-   Coalesce reduces small file problem

------------------------------------------------------------------------

## 🔐 Required IAM Permissions

-   S3 Read/Write access
-   AWS Glue access
-   CloudWatch Logs access

------------------------------------------------------------------------

## 📊 Example Athena Query

``` sql
SELECT region, SUM(views) AS total_views
FROM raw_statistics
GROUP BY region
ORDER BY total_views DESC;
```

------------------------------------------------------------------------

## 🎯 Future Improvements

-   CI/CD integration
-   Data quality validation
-   Incremental processing
-   Monitoring & alerting
-   Infrastructure as Code (Terraform)

------------------------------------------------------------------------

## 📜 License

MIT License

------------------------------------------------------------------------

## 👨‍💻 Author

Dominic Ogbuagu

