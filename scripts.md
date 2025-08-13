# Script Documentation

This document describes the scripts that are part of the ETL pipeline solution.

## Glue ETL Script

File: `scripts/glue_etl_script.py`

This script is used by the AWS Glue job to process CSV files, filter for Canada, and convert to Parquet format.

### Functionality

1. Reads CSV files from the S3 input folder
2. Filters records where country = 'Canada'
3. Converts the data to Parquet format
4. Writes the processed data to the S3 processed folder

### Code

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# Get job parameters
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'input_path', 'output_path'])
input_path = args['input_path']
output_path = args['output_path']

# Initialize contexts
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Read CSV data
datasource = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [input_path]},
    format="csv",
    format_options={"withHeader": True}
)

# Filter for Canada
filtered_data = Filter.apply(frame=datasource, f=lambda x: x["country"] == "Canada")

# Convert to Parquet and write to S3
sink = glueContext.write_dynamic_frame.from_options(
    frame=filtered_data,
    connection_type="s3",
    connection_options={"path": output_path},
    format="parquet"
)

job.commit()
```

## Lambda Function Script

File: `lambda/redshift_copy.py`

This script is used by the AWS Lambda function to copy processed Parquet files from S3 to Redshift.

### Functionality

1. Triggered when Parquet files are added to the S3 processed folder
2. Constructs and executes a COPY command to load data into Redshift
3. Uses IAM role for secure access to S3 and Redshift

### Code

```python
import json
import boto3
import os

def lambda_handler(event, context):
    # Get S3 bucket and object details from the event
    bucket = event['Records'][0]['s3']['bucket']['name']
    key = event['Records'][0]['s3']['object']['key']
    
    # Check if the file is a Parquet file in the processed folder
    if key.startswith('processed/') and key.endswith('.parquet'):
        # Get Redshift credentials from environment variables
        redshift_cluster_id = os.environ['REDSHIFT_CLUSTER_ID']
        redshift_database = os.environ['REDSHIFT_DATABASE']
        redshift_user = os.environ['REDSHIFT_USER']
        redshift_table = os.environ['REDSHIFT_TABLE']
        
        # Create Redshift Data API client
        client = boto3.client('redshift-data')
        
        # Construct the COPY command
        s3_path = f"s3://{bucket}/{key}"
        copy_query = f"""
        COPY {redshift_table}
        FROM '{s3_path}'
        IAM_ROLE '{os.environ['REDSHIFT_IAM_ROLE']}'
        FORMAT AS PARQUET;
        """
        
        # Execute the COPY command
        try:
            response = client.execute_statement(
                ClusterIdentifier=redshift_cluster_id,
                Database=redshift_database,
                DbUser=redshift_user,
                Sql=copy_query
            )
            
            return {
                'statusCode': 200,
                'body': json.dumps(f'Successfully triggered COPY command for {s3_path}')
            }
        except Exception as e:
            return {
                'statusCode': 500,
                'body': json.dumps(f'Error executing COPY command: {str(e)}')
            }
    else:
        return {
            'statusCode': 200,
            'body': json.dumps('File is not a processed Parquet file, skipping')
        }
```

## Deployment Scripts

### CloudFormation Deployment

The main deployment is done through the CloudFormation template `cloudformation-etl-pipeline.yaml`. After deploying the template, you need to upload the Glue script to the S3 bucket:

```bash
aws s3 cp scripts/glue_etl_script.py s3://your-bucket-name/scripts/glue_etl_script.py
```

### Redshift Table Creation

Before the pipeline can process data, you need to create the target table in Redshift:

```sql
CREATE TABLE processed_data (
    id INTEGER,
    name VARCHAR(255),
    country VARCHAR(100),
    -- Add other columns as needed based on your CSV structure
);