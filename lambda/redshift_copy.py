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