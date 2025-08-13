#!/bin/bash

# Deployment script for ETL Pipeline
# This script deploys the CloudFormation template and uploads necessary files

# Check if AWS CLI is installed
if ! command -v aws &> /dev/null
then
    echo "AWS CLI is not installed. Please install it first."
    exit 1
fi

# Check if stack name is provided
if [ -z "$1" ]
then
    STACK_NAME="etl-pipeline"
else
    STACK_NAME=$1
fi

echo "Deploying ETL Pipeline with stack name: $STACK_NAME"

# Deploy CloudFormation stack
echo "Deploying CloudFormation stack..."
aws cloudformation create-stack \
  --stack-name $STACK_NAME \
  --template-body file://../cloudformation-etl-pipeline.yaml \
  --parameters ParameterKey=RedshiftMasterUserPassword,ParameterValue=YourPassword123 \
  --capabilities CAPABILITY_IAM

if [ $? -ne 0 ]
then
    echo "Failed to deploy CloudFormation stack"
    exit 1
fi

echo "CloudFormation stack deployment initiated successfully"

# Wait for stack creation to complete
echo "Waiting for stack creation to complete..."
aws cloudformation wait stack-create-complete --stack-name $STACK_NAME

if [ $? -ne 0 ]
then
    echo "Stack creation failed or timed out"
    exit 1
fi

echo "Stack creation completed successfully"

# Get the S3 bucket name from the stack outputs
BUCKET_NAME=$(aws cloudformation describe-stacks --stack-name $STACK_NAME --query 'Stacks[0].Outputs[?OutputKey==`ETLBucketName`].OutputValue' --output text)

if [ -z "$BUCKET_NAME" ]
then
    echo "Failed to get S3 bucket name from stack outputs"
    exit 1
fi

echo "S3 Bucket Name: $BUCKET_NAME"

# Upload Glue script to S3
echo "Uploading Glue script to S3..."
aws s3 cp ../scripts/glue_etl_script.py s3://$BUCKET_NAME/scripts/

if [ $? -ne 0 ]
then
    echo "Failed to upload Glue script to S3"
    exit 1
fi

echo "Glue script uploaded successfully"

# Create Redshift table
echo "Creating Redshift table..."
# Note: This step requires manual execution in Redshift or using the Redshift Data API
echo "Please create the following table in your Redshift cluster:"
echo "CREATE TABLE processed_data ("
echo "    id INTEGER,"
echo "    name VARCHAR(255),"
echo "    country VARCHAR(100),"
echo "    department VARCHAR(100),"
echo "    salary INTEGER"
echo ");"

echo "Deployment completed successfully!"
echo "Next steps:"
echo "1. Create the Redshift table as shown above"
echo "2. Upload a CSV file to s3://$BUCKET_NAME/input/ to test the pipeline"