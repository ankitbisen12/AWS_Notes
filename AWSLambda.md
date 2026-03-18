# AWS Lambda for Data Engineering

## Table of Contents
1. [Introduction](#introduction)
2. [Core Concepts](#core-concepts)
3. [Data Engineering Use Cases](#data-engineering-use-cases)
4. [Lambda Functions](#lambda-functions)
5. [Event-Driven Architecture](#event-driven-architecture)
6. [Integration with AWS Services](#integration-with-aws-services)
7. [Performance Optimization](#performance-optimization)
8. [Security Best Practices](#security-best-practices)
9. [Monitoring and Debugging](#monitoring-and-debugging)
10. [Code Examples](#code-examples)
11. [Common Patterns](#common-patterns)
12. [Troubleshooting](#troubleshooting)

## Introduction

AWS Lambda is a serverless compute service that runs code in response to events and automatically manages the underlying compute resources. In data engineering, Lambda excels at event-driven data processing, real-time transformations, and orchestrating data pipelines.

### Why Lambda for Data Engineering?
- **Event-driven**: Respond to data changes in real-time
- **Cost-effective**: Pay only for compute time consumed
- **Scalable**: Automatic scaling from 0 to thousands of requests
- **Integration**: Native integration with AWS data services
- **Serverless**: No infrastructure management

## Core Concepts

### Lambda Function
- Independent unit of code
- Triggered by events
- Stateless by design
```python
def lambda_handler(event, context):
    return {
        'statusCode': 200,
        'body': 'Hello from Lambda!'
    }
```

### Triggers
- S3 events (object create/delete)
- DynamoDB streams
- Kinesis data streams
- CloudWatch events
- API Gateway requests

![Lambda Architecture](https://docs.aws.amazon.com/images/lambda/latest/dg/images/lambda-architecture.png)

### Execution Context
- Temporary runtime environment
- Reused across invocations
- Includes AWS credentials and logging

## Data Engineering Use Cases

### 1. Real-time Data Processing
```python
def process_stream_data(event, context):
    """Process Kinesis stream data"""
    for record in event['Records']:
        payload = json.loads(base64.b64decode(record['kinesis']['data']))
        # Transform and store data
        transformed = transform_data(payload)
        store_to_s3(transformed)
```

### 2. File Processing Pipeline
```python
def s3_file_processor(event, context):
    """Process files uploaded to S3"""
    for record in event['Records']:
        bucket = record['s3']['bucket']['name']
        key = record['s3']['object']['key']
        
        if key.endswith('.csv'):
            process_csv(bucket, key)
        elif key.endswith('.json'):
            process_json(bucket, key)
```

### 3. Data Validation
```python
def validate_data_quality(event, context):
    """Validate incoming data quality"""
    data = extract_data_from_event(event)
    
    if not meets_quality_standards(data):
        send_alert(f"Data quality issue detected: {data}")
        move_to_quarantine(data)
    
    return {"status": "validated"}
```

### 4. Orchestration
```python
def orchestrate_pipeline(event, context):
    """Coordinate multi-step data pipeline"""
    steps = [
        "extract_data",
        "transform_data", 
        "validate_data",
        "load_to_warehouse"
    ]
    
    for step in steps:
        invoke_lambda(step, event)
```

## Lambda Functions

### Function Structure
```python
import json
import boto3
import logging

logger = logging.getLogger()
logger.setLevel(logging.INFO)

def lambda_handler(event, context):
    """
    Main Lambda handler function
    event: Event data that triggers the function
    context: Runtime information
    """
    try:
        # Process event
        result = process_event(event)
        
        # Log success
        logger.info(f"Successfully processed event: {result}")
        
        return {
            'statusCode': 200,
            'body': json.dumps(result)
        }
        
    except Exception as e:
        logger.error(f"Error processing event: {str(e)}")
        raise
```

### Configuration
```yaml
# serverless.yml example
service: data-processing

functions:
  processStream:
    handler: handler.process_stream_data
    runtime: python3.9
    memorySize: 512
    timeout: 300
    environment:
      S3_BUCKET: ${ssm:/data/bucket}
      DB_TABLE: ${ssm:/data/table}
    events:
      - stream:
          type: kinesis
          arn: arn:aws:kinesis:us-east-1:123456789012:stream/data-stream
```

## Event-Driven Architecture

### S3 Event Processing
```python
def lambda_handler(event, context):
    """Handle S3 events for data processing"""
    
    for record in event['Records']:
        # Extract event details
        bucket = record['s3']['bucket']['name']
        key = urllib.parse.unquote_plus(record['s3']['object']['key'])
        size = record['s3']['object']['size']
        event_time = record['eventTime']
        
        logger.info(f"Processing {key} from bucket {bucket} (size: {size} bytes)")
        
        try:
            # Process based on file type
            if key.endswith('.csv'):
                process_csv_file(bucket, key)
            elif key.endswith('.json'):
                process_json_file(bucket, key)
            elif key.endswith('.parquet'):
                process_parquet_file(bucket, key)
            
            # Update processing status
            update_processing_status(key, 'completed')
            
        except Exception as e:
            logger.error(f"Failed to process {key}: {str(e)}")
            update_processing_status(key, 'failed')
            raise

def process_csv_file(bucket, key):
    """Process CSV files and convert to parquet"""
    s3_client = boto3.client('s3')
    
    # Download CSV
    response = s3_client.get_object(Bucket=bucket, Key=key)
    df = pd.read_csv(response['Body'])
    
    # Data cleaning
    df = clean_data(df)
    
    # Convert to parquet
    output_key = key.replace('raw/', 'processed/').replace('.csv', '.parquet')
    
    # Save to S3
    buffer = df.to_parquet(index=False)
    s3_client.put_object(
        Bucket=bucket,
        Key=output_key,
        Body=buffer,
        Metadata={
            'source_file': key,
            'processed_at': datetime.now().isoformat()
        }
    )
```

### Kinesis Stream Processing
```python
import base64
import json
from datetime import datetime

def lambda_handler(event, context):
    """Process Kinesis stream records"""
    
    processed_records = []
    
    for record in event['Records']:
        # Decode Kinesis data
        payload = json.loads(base64.b64decode(record['kinesis']['data']))
        
        # Transform data
        transformed = transform_record(payload)
        
        # Add metadata
        transformed['processed_at'] = datetime.now().isoformat()
        transformed['partition_key'] = record['kinesis']['partitionKey']
        
        processed_records.append(transformed)
    
    # Batch write to destination
    if processed_records:
        write_to_destination(processed_records)
    
    return {
        'processed_count': len(processed_records),
        'status': 'success'
    }

def transform_record(record):
    """Transform individual record"""
    # Add computed fields
    if 'amount' in record and 'quantity' in record:
        record['total'] = record['amount'] * record['quantity']
    
    # Standardize timestamps
    if 'timestamp' in record:
        record['timestamp'] = normalize_timestamp(record['timestamp'])
    
    # Remove sensitive fields
    sensitive_fields = ['ssn', 'credit_card']
    for field in sensitive_fields:
        record.pop(field, None)
    
    return record
```

## Integration with AWS Services

### DynamoDB Streams
```python
def lambda_handler(event, context):
    """Process DynamoDB stream events"""
    
    for record in event['Records']:
        event_name = record['eventName']
        
        if event_name == 'INSERT':
            handle_insert(record['dynamodb']['NewImage'])
        elif event_name == 'MODIFY':
            handle_modify(record['dynamodb']['OldImage'], record['dynamodb']['NewImage'])
        elif event_name == 'REMOVE':
            handle_delete(record['dynamodb']['OldImage'])

def handle_insert(new_image):
    """Handle new record insertion"""
    # Convert DynamoDB format to regular dict
    data = convert_dynamodb_item(new_image)
    
    # Validate data
    if validate_record(data):
        # Send to analytics pipeline
        send_to_kinesis(data)
        # Update materialized view
        update_view(data)
```

### Step Functions Integration
```python
import boto3
stepfunctions = boto3.client('stepfunctions')

def lambda_handler(event, context):
    """Start Step Functions workflow"""
    
    # Prepare workflow input
    workflow_input = {
        'source_bucket': event['bucket'],
        'source_key': event['key'],
        'processing_type': determine_processing_type(event['key']),
        'timestamp': datetime.now().isoformat()
    }
    
    # Start workflow
    response = stepfunctions.start_execution(
        stateMachineArn='arn:aws:states:us-east-1:123456789012:stateMachine:DataProcessing',
        name=f"data-processing-{datetime.now().timestamp()}",
        input=json.dumps(workflow_input)
    )
    
    return {
        'executionArn': response['executionArn'],
        'startDate': response['startDate']
    }
```

### CloudWatch Events
```python
def lambda_handler(event, context):
    """Handle scheduled events"""
    
    # Check if this is a scheduled event
    if 'source' in event and event['source'] == 'aws.events':
        # Run periodic data quality checks
        run_data_quality_checks()
        
        # Generate daily reports
        generate_daily_reports()
        
        # Cleanup old data
        cleanup_temp_data()
```

## Performance Optimization

### Memory and Timeout Configuration
```python
# Optimize based on workload
CONFIGURATIONS = {
    'light_processing': {'memory': 256, 'timeout': 60},
    'heavy_processing': {'memory': 1024, 'timeout': 300},
    'stream_processing': {'memory': 512, 'timeout': 120}
}

def get_optimal_config(workload_type):
    return CONFIGURATIONS.get(workload_type, {'memory': 256, 'timeout': 60})
```

### Concurrent Execution
```python
import asyncio
from concurrent.futures import ThreadPoolExecutor

async def process_multiple_files(files):
    """Process multiple files concurrently"""
    
    async def process_single_file(file_info):
        loop = asyncio.get_event_loop()
        with ThreadPoolExecutor() as executor:
            return await loop.run_in_executor(
                executor, 
                process_file, 
                file_info
            )
    
    # Process files concurrently
    tasks = [process_single_file(file) for file in files]
    results = await asyncio.gather(*tasks)
    
    return results
```

### Caching Strategy
```python
import functools
import time

# Simple in-memory cache
_cache = {}

def cache_result(ttl_seconds=300):
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            cache_key = str(args) + str(kwargs)
            
            # Check cache
            if cache_key in _cache:
                cached_result, cached_time = _cache[cache_key]
                if time.time() - cached_time < ttl_seconds:
                    return cached_result
            
            # Execute function and cache result
            result = func(*args, **kwargs)
            _cache[cache_key] = (result, time.time())
            return result
        
        return wrapper
    return decorator

@cache_result(ttl_seconds=600)
def get_reference_data(data_key):
    """Cache frequently accessed reference data"""
    return fetch_reference_data_from_db(data_key)
```

## Security Best Practices

### IAM Roles and Permissions
```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "logs:CreateLogGroup",
                "logs:CreateLogStream",
                "logs:PutLogEvents"
            ],
            "Resource": "arn:aws:logs:*:*:*"
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:PutObject"
            ],
            "Resource": "arn:aws:s3:::data-bucket/*"
        },
        {
            "Effect": "Allow",
            "Action": [
                "kinesis:PutRecord",
                "kinesis:PutRecords"
            ],
            "Resource": "arn:aws:kinesis:*:*:stream/data-stream"
        }
    ]
}
```

### Environment Variables and Secrets
```python
import os
import boto3
from botocore.exceptions import ClientError

def get_secret(secret_name):
    """Retrieve secret from AWS Secrets Manager"""
    session = boto3.session.Session()
    client = session.client(service_name='secretsmanager')
    
    try:
        get_secret_value_response = client.get_secret_value(
            SecretId=secret_name
        )
    except ClientError as e:
        raise e
    
    return get_secret_value_response['SecretString']

# Use environment variables and secrets
DB_HOST = os.environ.get('DB_HOST')
DB_PASSWORD = get_secret('database-password')
```

### Input Validation
```python
import re
from typing import Dict, Any

def validate_event(event: Dict[str, Any]) -> bool:
    """Validate incoming event data"""
    
    # Check required fields
    required_fields = ['source', 'timestamp', 'data']
    for field in required_fields:
        if field not in event:
            raise ValueError(f"Missing required field: {field}")
    
    # Validate data format
    if not isinstance(event['data'], dict):
        raise ValueError("Data field must be a dictionary")
    
    # Validate timestamp format
    timestamp_pattern = r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$'
    if not re.match(timestamp_pattern, event['timestamp']):
        raise ValueError("Invalid timestamp format")
    
    return True
```

## Monitoring and Debugging

### Structured Logging
```python
import json
import logging

class StructuredLogger:
    def __init__(self, context):
        self.logger = logging.getLogger()
        self.context = context
    
    def log_event(self, level, message, **kwargs):
        """Log structured event data"""
        log_data = {
            'level': level,
            'message': message,
            'request_id': self.context.aws_request_id,
            'function_name': self.context.function_name,
            'function_version': self.context.function_version,
            'timestamp': datetime.now().isoformat(),
            **kwargs
        }
        
        getattr(self.logger, level.lower())(json.dumps(log_data))

def lambda_handler(event, context):
    logger = StructuredLogger(context)
    
    try:
        logger.log_event('INFO', 'Processing started', event_type=type(event).__name__)
        
        result = process_event(event)
        
        logger.log_event('INFO', 'Processing completed', 
                       records_processed=len(result.get('records', [])))
        
        return result
        
    except Exception as e:
        logger.log_event('ERROR', 'Processing failed', error=str(e))
        raise
```

### Custom Metrics
```python
import boto3
from datetime import datetime

cloudwatch = boto3.client('cloudwatch')

def publish_metric(metric_name, value, unit='Count', dimensions=None):
    """Publish custom CloudWatch metric"""
    
    metric_data = {
        'MetricName': metric_name,
        'Value': value,
        'Unit': unit,
        'Timestamp': datetime.now()
    }
    
    if dimensions:
        metric_data['Dimensions'] = dimensions
    
    cloudwatch.put_metric_data(
        Namespace='DataProcessing',
        MetricData=[metric_data]
    )

def lambda_handler(event, context):
    start_time = time.time()
    
    try:
        # Process data
        result = process_data(event)
        
        # Publish success metric
        publish_metric('ProcessingSuccess', 1, 'Count', [
            {'Name': 'FunctionName', 'Value': context.function_name}
        ])
        
        # Publish processing time
        processing_time = time.time() - start_time
        publish_metric('ProcessingTime', processing_time, 'Seconds')
        
        return result
        
    except Exception as e:
        # Publish error metric
        publish_metric('ProcessingError', 1, 'Count', [
            {'Name': 'FunctionName', 'Value': context.function_name},
            {'Name': 'ErrorType', 'Value': type(e).__name__
        ])
        raise
```

### Error Handling and Retries
```python
import time
from functools import wraps

def retry(max_attempts=3, delay=1, backoff=2):
    """Retry decorator for handling transient failures"""
    
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            attempts = 0
            
            while attempts < max_attempts:
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    attempts += 1
                    
                    if attempts == max_attempts:
                        raise
                    
                    wait_time = delay * (backoff ** (attempts - 1))
                    time.sleep(wait_time)
                    
                    logger.warning(f"Attempt {attempts} failed, retrying in {wait_time}s: {str(e)}")
            
        return wrapper
    return decorator

@retry(max_attempts=3, delay=1, backoff=2)
def call_external_api(data):
    """Call external API with retry logic"""
    response = requests.post(API_ENDPOINT, json=data)
    response.raise_for_status()
    return response.json()
```

## Code Examples

### Complete Data Processing Pipeline
```python
import json
import boto3
import pandas as pd
from datetime import datetime, timedelta
from typing import Dict, List, Any

class DataProcessor:
    def __init__(self):
        self.s3_client = boto3.client('s3')
        self.dynamodb_client = boto3.client('dynamodb')
        self.kinesis_client = boto3.client('kinesis')
        
    def lambda_handler(self, event, context):
        """Main handler for data processing"""
        
        processed_records = []
        errors = []
        
        for record in event['Records']:
            try:
                # Process individual record
                processed = self.process_record(record)
                processed_records.append(processed)
                
            except Exception as e:
                error_info = {
                    'record': record,
                    'error': str(e),
                    'timestamp': datetime.now().isoformat()
                }
                errors.append(error_info)
                self.logger.error(f"Failed to process record: {str(e)}")
        
        # Send processed records to downstream
        if processed_records:
            self.send_to_downstream(processed_records)
        
        # Handle errors
        if errors:
            self.handle_errors(errors)
        
        return {
            'processed': len(processed_records),
            'errors': len(errors),
            'status': 'completed'
        }
    
    def process_record(self, record: Dict[str, Any]) -> Dict[str, Any]:
        """Process individual data record"""
        
        # Extract data based on event source
        if 's3' in record:
            data = self.extract_from_s3_record(record)
        elif 'kinesis' in record:
            data = self.extract_from_kinesis_record(record)
        else:
            data = record.get('data', {})
        
        # Data validation
        self.validate_data(data)
        
        # Data transformation
        transformed = self.transform_data(data)
        
        # Enrich with metadata
        transformed['processed_at'] = datetime.now().isoformat()
        transformed['processing_version'] = '1.0'
        
        return transformed
    
    def extract_from_s3_record(self, record: Dict[str, Any]) -> Dict[str, Any]:
        """Extract data from S3 event record"""
        
        bucket = record['s3']['bucket']['name']
        key = record['s3']['object']['key']
        
        # Get object from S3
        response = self.s3_client.get_object(Bucket=bucket, Key=key)
        
        if key.endswith('.json'):
            data = json.loads(response['Body'].read().decode('utf-8'))
        elif key.endswith('.csv'):
            df = pd.read_csv(response['Body'])
            data = df.to_dict('records')
        else:
            raise ValueError(f"Unsupported file format: {key}")
        
        return {
            'source': 's3',
            'bucket': bucket,
            'key': key,
            'data': data
        }
    
    def validate_data(self, data: Dict[str, Any]) -> bool:
        """Validate data quality"""
        
        required_fields = ['id', 'timestamp', 'event_type']
        
        for field in required_fields:
            if field not in data:
                raise ValueError(f"Missing required field: {field}")
        
        # Validate timestamp
        try:
            datetime.fromisoformat(data['timestamp'].replace('Z', '+00:00'))
        except ValueError:
            raise ValueError("Invalid timestamp format")
        
        return True
    
    def transform_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Transform data to target format"""
        
        transformed = data.copy()
        
        # Normalize timestamp
        if 'timestamp' in transformed:
            transformed['timestamp'] = normalize_timestamp(transformed['timestamp'])
        
        # Add computed fields
        if 'amount' in transformed and 'quantity' in transformed:
            transformed['total'] = transformed['amount'] * transformed['quantity']
        
        # Remove sensitive fields
        sensitive_fields = ['ssn', 'credit_card', 'password']
        for field in sensitive_fields:
            transformed.pop(field, None)
        
        # Standardize field names
        field_mapping = {
            'userId': 'user_id',
            'orderId': 'order_id',
            'createdAt': 'created_at'
        }
        
        for old_name, new_name in field_mapping.items():
            if old_name in transformed:
                transformed[new_name] = transformed.pop(old_name)
        
        return transformed
    
    def send_to_downstream(self, records: List[Dict[str, Any]]):
        """Send processed records to downstream systems"""
        
        # Send to Kinesis for real-time processing
        for record in records:
            self.kinesis_client.put_record(
                StreamName='processed-data-stream',
                Data=json.dumps(record),
                PartitionKey=record.get('id', 'default')
            )
        
        # Store in S3 for batch processing
        timestamp = datetime.now().strftime('%Y/%m/%d/%H')
        key = f'processed/{timestamp}/batch_{datetime.now().timestamp()}.json'
        
        self.s3_client.put_object(
            Bucket='data-processing-bucket',
            Key=key,
            Body=json.dumps(records),
            Metadata={
                'record_count': str(len(records)),
                'processed_at': datetime.now().isoformat()
            }
        )
    
    def handle_errors(self, errors: List[Dict[str, Any]]):
        """Handle processing errors"""
        
        # Store errors in S3 for analysis
        error_key = f'errors/{datetime.now().strftime("%Y/%m/%d")}/errors_{datetime.now().timestamp()}.json'
        
        self.s3_client.put_object(
            Bucket='data-processing-bucket',
            Key=error_key,
            Body=json.dumps(errors),
            Metadata={
                'error_count': str(len(errors)),
                'error_time': datetime.now().isoformat()
            }
        )
        
        # Send alert for critical errors
        if len(errors) > 10:  # Alert threshold
            self.send_alert(f"High error rate detected: {len(errors)} errors")

# Initialize processor
processor = DataProcessor()

def lambda_handler(event, context):
    return processor.lambda_handler(event, context)
```

### Real-time Stream Processing
```python
import base64
import json
import boto3
from datetime import datetime
from typing import Dict, List

class StreamProcessor:
    def __init__(self):
        self.firehose_client = boto3.client('firehose')
        self.dynamodb_client = boto3.client('dynamodb')
        
    def lambda_handler(self, event, context):
        """Process Kinesis stream records in real-time"""
        
        processed_records = []
        alerts = []
        
        for record in event['Records']:
            try:
                # Decode and parse record
                data = json.loads(base64.b64decode(record['kinesis']['data']))
                
                # Process record
                processed = self.process_stream_record(data)
                processed_records.append(processed)
                
                # Check for alerts
                alert = self.check_alert_conditions(processed)
                if alert:
                    alerts.append(alert)
                
            except Exception as e:
                self.logger.error(f"Failed to process stream record: {str(e)}")
        
        # Batch write to Firehose
        if processed_records:
            self.write_to_firehose(processed_records)
        
        # Send alerts
        if alerts:
            self.send_alerts(alerts)
        
        return {
            'processed': len(processed_records),
            'alerts': len(alerts)
        }
    
    def process_stream_record(self, data: Dict) -> Dict:
        """Process individual stream record"""
        
        # Add processing metadata
        data['processed_at'] = datetime.now().isoformat()
        data['processing_region'] = boto3.session.Session().region_name
        
        # Real-time aggregations
        if 'amount' in data:
            data['amount_category'] = self.categorize_amount(data['amount'])
        
        # Geolocation processing
        if 'ip_address' in data:
            data['geo_info'] = self.get_geolocation(data['ip_address'])
        
        # User session processing
        if 'user_id' in data and 'event_type' in data:
            data['session_info'] = self.update_user_session(
                data['user_id'], 
                data['event_type']
            )
        
        return data
    
    def categorize_amount(self, amount: float) -> str:
        """Categorize transaction amount"""
        if amount < 10:
            return 'small'
        elif amount < 100:
            return 'medium'
        elif amount < 1000:
            return 'large'
        else:
            return 'enterprise'
    
    def check_alert_conditions(self, data: Dict) -> Dict:
        """Check if record triggers any alerts"""
        
        alerts = []
        
        # High value transaction alert
        if data.get('amount', 0) > 10000:
            alerts.append({
                'type': 'high_value_transaction',
                'amount': data['amount'],
                'user_id': data.get('user_id'),
                'timestamp': data['timestamp']
            })
        
        # Suspicious activity alert
        if data.get('event_type') == 'failed_login':
            alerts.append({
                'type': 'failed_login',
                'user_id': data.get('user_id'),
                'ip_address': data.get('ip_address'),
                'timestamp': data['timestamp']
            })
        
        return alerts[0] if alerts else None
    
    def write_to_firehose(self, records: List[Dict]):
        """Write processed records to Kinesis Firehose"""
        
        # Convert records to JSON strings
        records_json = [json.dumps(record) for record in records]
        
        # Batch write to Firehose
        self.firehose_client.put_record_batch(
            DeliveryStreamName='data-processing-firehose',
            Records=[{'Data': record} for record in records_json]
        )

# Initialize stream processor
stream_processor = StreamProcessor()

def lambda_handler(event, context):
    return stream_processor.lambda_handler(event, context)
```

## Common Patterns

### 1. Fan-Out Pattern
```python
def lambda_handler(event, context):
    """Fan-out processing to multiple Lambda functions"""
    
    lambda_client = boto3.client('lambda')
    
    # List of target functions
    target_functions = [
        'data-validator',
        'data-transformer', 
        'data-enricher',
        'data-archiver'
    ]
    
    # Invoke each function concurrently
    for function_name in target_functions:
        lambda_client.invoke(
            FunctionName=function_name,
            InvocationType='Event',  # Asynchronous invocation
            Payload=json.dumps(event)
        )
    
    return {'status': 'fanned_out', 'targets': len(target_functions)}
```

### 2. Chain Pattern
```python
def lambda_handler(event, context):
    """Chain pattern: sequential processing steps"""
    
    # Step 1: Extract data
    extracted_data = extract_data(event)
    
    # Step 2: Transform data
    transformed_data = transform_data(extracted_data)
    
    # Step 3: Validate data
    validated_data = validate_data(transformed_data)
    
    # Step 4: Store data
    stored_data = store_data(validated_data)
    
    return {
        'status': 'completed',
        'steps': ['extract', 'transform', 'validate', 'store'],
        'result': stored_data
    }
```

### 3. Dead Letter Queue Pattern
```python
def lambda_handler(event, context):
    """Process with DLQ for failed records"""
    
    sqs_client = boto3.client('sqs')
    
    for record in event['Records']:
        try:
            process_record(record)
            
        except Exception as e:
            # Send to DLQ
            sqs_client.send_message(
                QueueUrl=os.environ['DLQ_URL'],
                MessageBody=json.dumps({
                    'failed_record': record,
                    'error': str(e),
                    'timestamp': datetime.now().isoformat()
                })
            )
```

### 4. State Machine Pattern
```python
def lambda_handler(event, context):
    """Step Functions state machine orchestrator"""
    
    stepfunctions = boto3.client('stepfunctions')
    
    # Define workflow steps
    workflow = {
        'StartAt': 'Extract',
        'States': {
            'Extract': {
                'Type': 'Task',
                'Resource': 'arn:aws:lambda:us-east-1:123456789012:function:extract-data',
                'Next': 'Transform'
            },
            'Transform': {
                'Type': 'Task',
                'Resource': 'arn:aws:lambda:us-east-1:123456789012:function:transform-data',
                'Next': 'Load'
            },
            'Load': {
                'Type': 'Task',
                'Resource': 'arn:aws:lambda:us-east-1:123456789012:function:load-data',
                'End': True
            }
        }
    }
    
    # Start workflow
    response = stepfunctions.start_execution(
        stateMachineArn=os.environ['STATE_MACHINE_ARN'],
        input=json.dumps(event)
    )
    
    return {'executionArn': response['executionArn']}
```

## Troubleshooting

### Common Issues and Solutions

#### 1. Timeout Issues
```python
import time
from contextlib import contextmanager

@contextmanager
def timeout_monitor(context):
    """Monitor remaining execution time"""
    start_time = time.time()
    max_time = (context.get_remaining_time_in_millis() - 5000) / 1000  # 5s buffer
    
    yield
    
    elapsed = time.time() - start_time
    if elapsed > max_time * 0.8:  # Warn at 80% of max time
        logger.warning(f"Approaching timeout: {elapsed:.2f}s used, {max_time:.2f}s max")

def lambda_handler(event, context):
    with timeout_monitor(context):
        # Process data with timeout awareness
        process_data(event)
```

#### 2. Memory Issues
```python
def monitor_memory_usage():
    """Monitor memory usage in Lambda"""
    import psutil
    import resource
    
    process = psutil.Process()
    memory_info = process.memory_info()
    memory_usage_mb = memory_info.rss / 1024 / 1024
    
    # Log memory usage
    logger.info(f"Memory usage: {memory_usage_mb:.2f} MB")
    
    # Check if approaching limit
    if memory_usage_mb > 1400:  # Close to 1.5GB limit
        logger.warning(f"High memory usage detected: {memory_usage_mb:.2f} MB")
```

#### 3. Cold Start Optimization
```python
# Global scope - initialized once per container
import boto3
import json

# Initialize clients outside handler
s3_client = boto3.client('s3')
dynamodb_client = boto3.client('dynamodb')

# Pre-compile regex patterns
import re
EMAIL_PATTERN = re.compile(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$')

# Cache reference data
REFERENCE_DATA = None

def get_reference_data():
    """Lazy load reference data"""
    global REFERENCE_DATA
    if REFERENCE_DATA is None:
        REFERENCE_DATA = load_reference_data()
    return REFERENCE_DATA

def lambda_handler(event, context):
    """Optimized handler with minimal cold start impact"""
    
    # Use pre-initialized clients
    reference_data = get_reference_data()
    
    # Process event
    result = process_event(event, reference_data)
    
    return result
```

### Best Practices Summary

1. **Keep functions small and focused** on single responsibilities
2. **Use environment variables** for configuration
3. **Implement proper error handling** and retry logic
4. **Monitor performance** with custom metrics
5. **Optimize cold starts** by initializing resources globally
6. **Use structured logging** for better debugging
7. **Implement proper IAM permissions** following least privilege
8. **Test locally** before deploying to production
9. **Use dead letter queues** for failed processing
10. **Monitor costs** and optimize memory/time allocations

---

*This document provides a comprehensive guide for using AWS Lambda in data engineering projects. For more detailed information, refer to the [AWS Lambda Documentation](https://docs.aws.amazon.com/lambda/).*
