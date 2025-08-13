# ETL Pipeline with AWS Glue, S3, and Redshift

This repository contains a complete ETL pipeline solution using AWS services. The pipeline processes CSV files from S3, filters data for Canada, converts to Parquet format, and loads into Redshift.

## Overview

The pipeline automatically processes CSV files uploaded to an S3 bucket, filters the data for records where country equals "Canada", converts the filtered data to Parquet format for efficient storage, and then loads the processed data into an Amazon Redshift data warehouse.

## Architecture

```mermaid
graph TD
    A[CSV Files in S3 Input Bucket] --> B[AWS Glue Job Triggered]
    B --> C{Filter by Country = Canada}
    C --> D[Process & Convert to Parquet]
    D --> E[Store in S3 Processed Folder]
    E --> F[AWS Lambda Triggered]
    F --> G[Copy Data to Redshift]
```

## Components

1. **S3 Input Bucket**: Stores raw CSV files
2. **AWS Glue Job**: Processes CSV files, filters for Canada, and converts to Parquet
3. **S3 Processed Bucket**: Stores processed Parquet files
4. **Lambda Function**: Triggered when Parquet files are added to S3, copies data to Redshift
5. **Redshift Cluster**: Data warehouse for storing processed data

## Repository Structure

```
.
├── cloudformation-etl-pipeline.yaml  # CloudFormation template for all resources
├── scripts/                          # Glue job scripts
│   └── glue_etl_script.py            # Glue job script
├── lambda/                           # Lambda function code
│   └── redshift_copy.py              # Lambda function code
├── docs/                             # Documentation
│   ├── README.md                     # Detailed documentation
│   ├── architecture.md               # Architecture details
│   ├── deployment.md                 # Deployment guide
│   └── usage.md                      # Usage instructions
├── samples/                          # Sample data files
├── deploy/                           # Deployment scripts
└── README.md                         # This file
```

## Quick Start

1. Clone this repository
2. Deploy using CloudFormation template
3. Upload CSV files to S3 input folder
4. Processed data automatically loads to Redshift

## Documentation

For detailed documentation, please see:
- [Architecture Details](docs/architecture.md)
- [Deployment Guide](docs/deployment.md)
- [Usage Instructions](docs/usage.md)

## Prerequisites

- AWS Account
- AWS CLI configured
- Appropriate IAM permissions

## Cost Considerations

- S3 storage costs for input and processed files
- Glue job execution costs
- Redshift cluster running costs
- Lambda function invocation costs

## Security

- All resources are deployed within a VPC
- IAM roles follow principle of least privilege
- Redshift cluster is not publicly accessible
- S3 bucket policies restrict access to authorized services only