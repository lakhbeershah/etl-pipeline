# ETL Pipeline Architecture

This document describes the complete architecture for an ETL pipeline that processes CSV files from S3, filters data for Canada, converts to Parquet format, and loads into Redshift.

## Architecture Diagram

```mermaid
graph TD
    A[CSV Files in S3 Input Bucket] --> B[AWS Glue Job Triggered]
    B --> C{Filter by Country = Canada}
    C --> D[Process & Convert to Parquet]
    D --> E[Store in S3 Processed Folder]
    E --> F[AWS Lambda Triggered]
    F --> G[Copy Data to Redshift]
    H[CloudFormation Templates] --> I[AWS Infrastructure]
```

## Components

### 1. S3 Bucket Structure

```
s3://your-bucket-name/
├── input/                 # Raw CSV files uploaded here
├── processed/             # Parquet files after Glue processing
└── scripts/               # Glue job scripts
```

### 2. AWS Glue Job

The Glue job uses PySpark to:
1. Read CSV files from the input S3 folder
2. Filter records where country = 'Canada'
3. Convert the data to Parquet format
4. Write the processed data to the S3 processed folder

### 3. Lambda Function

The Lambda function is triggered by S3 events when Parquet files are added to the processed folder. It then copies the data from the Parquet files to Redshift using the COPY command.

### 4. Redshift Cluster

The Redshift cluster serves as the data warehouse for storing the processed data. It is optimized for analytical queries and integrates well with AWS services.

## Data Flow

1. **Data Ingestion**: CSV files are uploaded to the S3 input bucket
2. **Data Processing**: AWS Glue job processes files and filters for Canada records
3. **Data Conversion**: Filtered data is converted to Parquet format
4. **Data Storage**: Processed Parquet files are stored in S3 processed folder
5. **Data Loading**: Lambda function copies Parquet files to Redshift

## Security Considerations

- All resources are deployed within a VPC
- IAM roles follow principle of least privilege
- Redshift cluster is not publicly accessible
- S3 bucket policies restrict access to authorized services only

## Scalability

- AWS Glue automatically scales based on data volume
- Lambda functions automatically scale with S3 events
- Redshift can be scaled by changing node types or adding nodes