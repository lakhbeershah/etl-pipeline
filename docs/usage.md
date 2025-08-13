# Usage Guide

This guide explains how to use the ETL pipeline once it's deployed.

## Uploading Data

To process data through the pipeline, simply upload CSV files to the `input/` folder in the S3 bucket:

```bash
aws s3 cp your-data.csv s3://your-bucket-name/input/
```

The pipeline will automatically process the file when it's uploaded.

## Monitoring Processing

You can monitor the processing through CloudWatch:

### Glue Job Monitoring

Check the Glue job status and logs:

```bash
aws glue get-job-runs --job-name your-glue-job-name
```

Logs are available in CloudWatch at: `/aws-glue/jobs/logs-v2/`

### Lambda Function Monitoring

Check the Lambda function logs in CloudWatch at: `/aws/lambda/your-function-name`

## Checking Processed Data

Processed Parquet files are stored in the `processed/` folder in the S3 bucket. You can list them with:

```bash
aws s3 ls s3://your-bucket-name/processed/
```

## Querying Redshift

Once data is loaded into Redshift, you can query it using any SQL client:

```sql
SELECT * FROM processed_data LIMIT 10;
```

## Handling Errors

If processing fails, check the following:

1. **Check CloudWatch Logs**: Look for error messages in Glue and Lambda logs
2. **Verify File Format**: Ensure CSV files match expected format
3. **Check Redshift Table**: Ensure table schema matches data structure

## Sample Data Format

The pipeline expects CSV files with a header row. At minimum, there should be a `country` column:

```csv
id,name,country,other_field
1,John Doe,Canada,other_value
2,Jane Smith,USA,other_value
```

Only rows where `country` equals "Canada" will be processed.

## Performance Optimization

To optimize performance:

1. **Batch Uploads**: Upload multiple files together to reduce processing overhead
2. **File Size**: Use files that are large enough to justify processing but not so large they timeout
3. **Schedule Processing**: For regular data, consider scheduling uploads at off-peak hours

## Data Retention

By default, files are retained in both input and processed folders. Consider setting up S3 lifecycle policies to manage storage costs:

```json
{
  "Rules": [
    {
      "ID": "DeleteOldInputFiles",
      "Status": "Enabled",
      "Prefix": "input/",
      "Expiration": {
        "Days": 30
      }
    }
  ]
}
```

## Troubleshooting Common Issues

### Glue Job Fails

1. Check if CSV format matches expectations
2. Verify IAM permissions for S3 access
3. Ensure sufficient Glue workers for data volume

### Lambda Function Fails

1. Check Redshift cluster status
2. Verify IAM role permissions
3. Confirm Redshift table schema matches data

### Data Not Loading to Redshift

1. Check if Parquet files are being created in processed folder
2. Verify Lambda function is being triggered
3. Confirm Redshift COPY command syntax