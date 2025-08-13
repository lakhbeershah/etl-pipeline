# Deployment Guide

This guide provides detailed instructions for deploying the ETL pipeline using AWS CloudFormation.

## Prerequisites

Before deploying the ETL pipeline, ensure you have:

1. An AWS account with appropriate permissions
2. AWS CLI installed and configured
3. Basic understanding of AWS services (S3, Glue, Lambda, Redshift)

## Deployment Steps

### 1. Clone the Repository

```bash
git clone https://github.com/your-username/etl-pipeline.git
cd etl-pipeline
```

### 2. Review CloudFormation Template

The `cloudformation-etl-pipeline.yaml` file contains all resources needed for the ETL pipeline:

- S3 bucket for storing input/output files
- Glue job for processing CSV files
- Lambda function for copying data to Redshift
- Redshift cluster for data storage
- IAM roles and policies for secure access

### 3. Deploy the Stack

Deploy the CloudFormation stack with the following command:

```bash
aws cloudformation create-stack \
  --stack-name etl-pipeline \
  --template-body file://cloudformation-etl-pipeline.yaml \
  --parameters ParameterKey=RedshiftMasterUserPassword,ParameterValue=YourPassword123 \
  --capabilities CAPABILITY_IAM
```

### 4. Monitor Deployment

Check the deployment status:

```bash
aws cloudformation describe-stacks --stack-name etl-pipeline
```

Wait for the stack to complete creation:

```bash
aws cloudformation wait stack-create-complete --stack-name etl-pipeline
```

### 5. Upload Glue Script

After deployment, upload the Glue script to the S3 bucket:

```bash
aws s3 cp scripts/glue_etl_script.py s3://your-bucket-name/scripts/glue_etl_script.py
```

### 6. Configure Redshift Table

Create the target table in Redshift:

```sql
CREATE TABLE processed_data (
    id INTEGER,
    name VARCHAR(255),
    country VARCHAR(100),
    -- Add other columns as needed
);
```

## Post-Deployment Configuration

### 1. Test the Pipeline

Upload a sample CSV file to the `input/` folder in the S3 bucket to test the pipeline:

```bash
aws s3 cp samples/sample-data.csv s3://your-bucket-name/input/
```

### 2. Monitor Processing

Check CloudWatch logs for the Glue job and Lambda function to monitor processing:

- Glue job logs: `/aws-glue/jobs/logs-v2/`
- Lambda function logs: `/aws/lambda/your-function-name`

## Updating the Pipeline

To update the pipeline with changes:

```bash
aws cloudformation update-stack \
  --stack-name etl-pipeline \
  --template-body file://cloudformation-etl-pipeline.yaml \
  --parameters ParameterKey=RedshiftMasterUserPassword,ParameterValue=YourPassword123 \
  --capabilities CAPABILITY_IAM
```

## Troubleshooting

### Common Issues

1. **Glue Job Fails**: Check CloudWatch logs for error messages
2. **Lambda Function Fails**: Verify IAM permissions and Redshift connectivity
3. **Redshift COPY Fails**: Check S3 file path and IAM role permissions

### Debugging Steps

1. Check CloudFormation stack events:
   ```bash
   aws cloudformation describe-stack-events --stack-name etl-pipeline
   ```

2. Check resource statuses:
   ```bash
   aws cloudformation describe-stack-resources --stack-name etl-pipeline
   ```

## Cost Management

Monitor your AWS costs through:

1. AWS Cost Explorer
2. Billing alerts
3. Resource cleanup

To reduce costs:
- Use smaller Redshift node types for development
- Set up S3 lifecycle policies for input/processed files
- Schedule Glue jobs to run only when needed

## Security Best Practices

1. Regularly rotate passwords and access keys
2. Use IAM roles instead of hard-coded credentials
3. Enable CloudTrail logging for audit trails
4. Restrict S3 bucket access with bucket policies
5. Use VPC endpoints for private connectivity

## Cleanup

To remove all resources when no longer needed:

```bash
aws cloudformation delete-stack --stack-name etl-pipeline
aws cloudformation wait stack-delete-complete --stack-name etl-pipeline