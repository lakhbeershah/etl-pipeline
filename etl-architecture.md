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

### 3. Lambda Function

The Lambda function is triggered by S3 events when Parquet files are added to the processed folder. It then copies the data from the Parquet files to Redshift using the COPY command.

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
        redshift_password = os.environ['REDSHIFT_PASSWORD']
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

### 4. CloudFormation Template

```yaml
AWSTemplateFormatVersion: '2010-09-09'
Description: 'Complete ETL Pipeline with S3, Glue, Lambda, and Redshift'

Parameters:
  RedshiftDatabaseName:
    Description: 'The name of the Redshift database to create'
    Type: String
    Default: 'etldatabase'
  
  RedshiftClusterType:
    Description: 'The type of Redshift cluster to create'
    Type: String
    Default: 'single-node'
    AllowedValues: ['single-node', 'multi-node']
  
  RedshiftNodeType:
    Description: 'The type of node to use for the Redshift cluster'
    Type: String
    Default: 'dc2.large'
    AllowedValues: ['dc2.large', 'dc2.8xlarge', 'ra3.xlplus', 'ra3.4xlarge', 'ra3.16xlarge']
  
  RedshiftMasterUsername:
    Description: 'The master user name for the Redshift database'
    Type: String
    Default: 'admin'
  
  RedshiftMasterUserPassword:
    Description: 'The master user password for the Redshift database'
    Type: String
    NoEcho: true

Resources:
  # S3 Bucket for ETL pipeline
  ETLBucket:
    Type: 'AWS::S3::Bucket'
    Properties:
      BucketName: !Sub '${AWS::StackName}-etl-bucket-${AWS::AccountId}'
      
  # S3 Bucket Policy for Glue and Lambda access
  ETLBucketPolicy:
    Type: 'AWS::S3::BucketPolicy'
    Properties:
      Bucket: !Ref ETLBucket
      PolicyDocument:
        Statement:
          - Sid: AllowGlueAndLambdaAccess
            Effect: Allow
            Principal:
              Service:
                - 'glue.amazonaws.com'
                - 'lambda.amazonaws.com'
            Action:
              - 's3:GetObject'
              - 's3:PutObject'
              - 's3:DeleteObject'
            Resource: !Sub '${ETLBucket}/*'
          - Sid: AllowGlueAndLambdaListBucket
            Effect: Allow
            Principal:
              Service:
                - 'glue.amazonaws.com'
                - 'lambda.amazonaws.com'
            Action:
              - 's3:ListBucket'
            Resource: !Sub '${ETLBucket}'

  # IAM Role for Glue
  GlueServiceRole:
    Type: 'AWS::IAM::Role'
    Properties:
      AssumeRolePolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal:
              Service: 'glue.amazonaws.com'
            Action: 'sts:AssumeRole'
      ManagedPolicyArns:
        - 'arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole'
      Policies:
        - PolicyName: 'GlueS3Access'
          PolicyDocument:
            Version: '2012-10-17'
            Statement:
              - Effect: Allow
                Action:
                  - 's3:GetObject'
                  - 's3:PutObject'
                Resource: !Sub '${ETLBucket}/*'

  # Glue Job for ETL processing
  ETLGlueJob:
    Type: 'AWS::Glue::Job'
    Properties:
      Name: !Sub '${AWS::StackName}-etl-job'
      Role: !GetAtt GlueServiceRole.Arn
      Command:
        Name: 'glueetl'
        ScriptLocation: !Sub 's3://${ETLBucket}/scripts/glue_etl_script.py'
        PythonVersion: '3'
      DefaultArguments:
        '--job-language': 'python'
        '--input_path': !Sub 's3://${ETLBucket}/input/'
        '--output_path': !Sub 's3://${ETLBucket}/processed/'
        '--enable-metrics': ''
        '--enable-continuous-cloudwatch-log': 'true'
      GlueVersion: '3.0'
      WorkerType: 'G.1X'
      NumberOfWorkers: 10

  # IAM Role for Lambda
  LambdaExecutionRole:
    Type: 'AWS::IAM::Role'
    Properties:
      AssumeRolePolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal:
              Service: 'lambda.amazonaws.com'
            Action: 'sts:AssumeRole'
      ManagedPolicyArns:
        - 'arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole'
      Policies:
        - PolicyName: 'LambdaS3AndRedshiftAccess'
          PolicyDocument:
            Version: '2012-10-17'
            Statement:
              - Effect: Allow
                Action:
                  - 's3:GetObject'
                  - 's3:ListBucket'
                Resource:
                  - !Sub '${ETLBucket}'
                  - !Sub '${ETLBucket}/*'
              - Effect: Allow
                Action:
                  - 'redshift-data:ExecuteStatement'
                  - 'redshift:GetClusterCredentials'
                Resource: '*'

  # Lambda Function for Redshift COPY
  RedshiftCopyLambda:
    Type: 'AWS::Lambda::Function'
    Properties:
      FunctionName: !Sub '${AWS::StackName}-redshift-copy'
      Handler: 'index.lambda_handler'
      Role: !GetAtt LambdaExecutionRole.Arn
      Runtime: 'python3.9'
      Environment:
        Variables:
          REDSHIFT_CLUSTER_ID: !Ref RedshiftCluster
          REDSHIFT_DATABASE: !Ref RedshiftDatabaseName
          REDSHIFT_USER: !Ref RedshiftMasterUsername
          REDSHIFT_TABLE: 'processed_data'
          REDSHIFT_IAM_ROLE: !GetAtt RedshiftCopyRole.Arn
      Code:
        ZipFile: |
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
      Timeout: 300

  # S3 Event Trigger for Lambda
  S3EventTrigger:
    Type: 'AWS::Lambda::Permission'
    Properties:
      FunctionName: !Ref RedshiftCopyLambda
      Action: 'lambda:InvokeFunction'
      Principal: 's3.amazonaws.com'
      SourceArn: !Sub 'arn:aws:s3:::${ETLBucket}'

  # IAM Role for Redshift COPY
  RedshiftCopyRole:
    Type: 'AWS::IAM::Role'
    Properties:
      AssumeRolePolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal:
              Service: 'redshift.amazonaws.com'
            Action: 'sts:AssumeRole'
      Policies:
        - PolicyName: 'RedshiftS3Access'
          PolicyDocument:
            Version: '2012-10-17'
            Statement:
              - Effect: Allow
                Action:
                  - 's3:GetObject'
                  - 's3:GetBucketLocation'
                Resource:
                  - !Sub '${ETLBucket}/*'

  # Redshift Cluster
  RedshiftCluster:
    Type: 'AWS::Redshift::Cluster'
    Properties:
      ClusterType: !Ref RedshiftClusterType
      NodeType: !Ref RedshiftNodeType
      DBName: !Ref RedshiftDatabaseName
      MasterUsername: !Ref RedshiftMasterUsername
      MasterUserPassword: !Ref RedshiftMasterUserPassword
      Port: 5439
      PubliclyAccessible: false
      ClusterSubnetGroupName: !Ref RedshiftClusterSubnetGroup
      VpcSecurityGroupIds:
        - !Ref RedshiftSecurityGroup

  # Redshift Cluster Subnet Group
  RedshiftClusterSubnetGroup:
    Type: 'AWS::Redshift::ClusterSubnetGroup'
    Properties:
      Description: 'Cluster subnet group'
      SubnetIds:
        - !Ref PublicSubnet1
        - !Ref PublicSubnet2

  # Redshift Security Group
  RedshiftSecurityGroup:
    Type: 'AWS::EC2::SecurityGroup'
    Properties:
      GroupDescription: 'Security group for Redshift cluster'
      VpcId: !Ref VPC

  # VPC
  VPC:
    Type: 'AWS::EC2::VPC'
    Properties:
      CidrBlock: '10.0.0.0/16'
      EnableDnsHostnames: true
      EnableDnsSupport: true

  # Public Subnets
  PublicSubnet1:
    Type: 'AWS::EC2::Subnet'
    Properties:
      VpcId: !Ref VPC
      CidrBlock: '10.0.1.0/24'
      AvailabilityZone: !Select [0, !GetAZs '']

  PublicSubnet2:
    Type: 'AWS::EC2::Subnet'
    Properties:
      VpcId: !Ref VPC
      CidrBlock: '10.0.2.0/24'
      AvailabilityZone: !Select [1, !GetAZs '']

Outputs:
  ETLBucketName:
    Description: 'Name of the ETL S3 bucket'
    Value: !Ref ETLBucket
    Export:
      Name: !Sub '${AWS::StackName}-ETLBucketName'
  
  GlueJobName:
    Description: 'Name of the Glue job'
    Value: !Ref ETLGlueJob
    Export:
      Name: !Sub '${AWS::StackName}-GlueJobName'
  
  RedshiftClusterEndpoint:
    Description: 'Endpoint for the Redshift cluster'
    Value: !Join ['', [!GetAtt RedshiftCluster.Endpoint.Address, ':', !GetAtt RedshiftCluster.Endpoint.Port]]
    Export:
      Name: !Sub '${AWS::StackName}-RedshiftEndpoint'
  
  RedshiftClusterName:
    Description: 'Name of the Redshift cluster'
    Value: !Ref RedshiftCluster
    Export:
      Name: !Sub '${AWS::StackName}-RedshiftClusterName'