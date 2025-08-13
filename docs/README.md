# ETL Pipeline with AWS Glue, S3, and Redshift

This repository contains a complete ETL pipeline solution using AWS services. The pipeline processes CSV files from S3, filters data for Canada, converts to Parquet format, and loads into Redshift.

## Architecture Overview

The pipeline consists of the following components:

1. **S3 Input Bucket**: Stores raw CSV files
2. **AWS Glue Job**: Processes CSV files, filters for Canada, and converts to Parquet
3. **S3 Processed Bucket**: Stores processed Parquet files
4. **Lambda Function**: Triggered when Parquet files are added to S3, copies data to Redshift
5. **Redshift Cluster**: Data warehouse for storing processed data

## Prerequisites

- AWS Account
- AWS CLI configured
- Appropriate IAM permissions

## Project Structure

```
.
├── cloudformation-etl-pipeline.yaml  # CloudFormation template for all resources
├── scripts/                          # Glue job scripts
│   └── glue_etl_script.py            # Glue job script
├── lambda/                           # Lambda function code
│   └── redshift_copy.py              # Lambda function code
├── docs/                             # Documentation
│   ├── architecture.md               # Detailed architecture documentation
│   ├── deployment.md                 # Deployment guide
│   └── usage.md                      # Usage instructions
├── samples/                          # Sample data files
│   └── sample-data.csv               # Sample CSV file
├── deploy/                           # Deployment scripts
│   └── deploy.sh                     # Deployment script
└── README.md                         # This file
```

## Quick Start

1. Clone this repository:
   ```bash
   git clone https://github.com/your-username/etl-pipeline.git
   cd etl-pipeline
   ```

2. Deploy the CloudFormation stack:
   ```bash
   aws cloudformation create-stack \
     --stack-name etl-pipeline \
     --template-body file://cloudformation-etl-pipeline.yaml \
     --parameters ParameterKey=RedshiftMasterUserPassword,ParameterValue=YourPassword123 \
     --capabilities CAPABILITY_IAM
   ```

3. Wait for the stack to complete creation:
   ```bash
   aws cloudformation wait stack-create-complete --stack-name etl-pipeline
   ```

4. Upload the Glue script to S3:
   ```bash
   aws s3 cp scripts/glue_etl_script.py s3://your-bucket-name/scripts/
   ```

## Usage

1. Upload CSV files to the `input/` folder in the S3 bucket
2. The Glue job will automatically process files and store Parquet output in `processed/` folder
3. The Lambda function will automatically copy processed data to Redshift

## Configuration

### Glue Job Parameters

- `input_path`: S3 path for input CSV files
- `output_path`: S3 path for output Parquet files

### Lambda Environment Variables

- `REDSHIFT_CLUSTER_ID`: Redshift cluster identifier
- `REDSHIFT_DATABASE`: Redshift database name
- `REDSHIFT_USER`: Redshift username
- `REDSHIFT_TABLE`: Target table in Redshift
- `REDSHIFT_IAM_ROLE`: IAM role for Redshift COPY command

## Troubleshooting

### Common Issues

- Glue job failures
- Lambda function errors
- Redshift COPY command issues

### Debugging Steps

1. Check CloudFormation stack events:
   ```bash
   aws cloudformation describe-stack-events --stack-name etl-pipeline
   ```

2. Check resource statuses:
   ```bash
   aws cloudformation describe-stack-resources --stack-name etl-pipeline
   ```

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

## Cleanup

To remove all resources:

```bash
aws cloudformation delete-stack --stack-name etl-pipeline
aws cloudformation wait stack-delete-complete --stack-name etl-pipeline