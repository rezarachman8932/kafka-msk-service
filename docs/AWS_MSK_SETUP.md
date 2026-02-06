# AWS MSK Setup Guide

This guide walks you through setting up AWS MSK for the Kafka MSK Service.

## Prerequisites

- AWS CLI configured
- AWS Account with appropriate permissions
- VPC with at least 2 subnets in different AZs

## Step 1: Create MSK Cluster

### Option A: Using AWS Console

1. Go to Amazon MSK console
2. Click "Create cluster"
3. Choose "Custom create"
4. Configure:
   - **Cluster name**: kafka-msk-service
   - **Apache Kafka version**: 3.5.1 (or latest)
   - **Broker type**: kafka.m5.large (for production)
   - **Number of zones**: 3
   - **Brokers per zone**: 1

5. Network Settings:
   - Select your VPC
   - Choose subnets in different AZs
   - Create or select security group (allow 9098 for IAM auth)

6. Security:
   - **Authentication**: IAM access control
   - **Encryption in transit**: TLS

7. Monitoring:
   - Enable Enhanced topic-level monitoring
   - Enable CloudWatch metrics

### Option B: Using AWS CLI

Create `broker-config.json`:
```json
{
  "InstanceType": "kafka.m5.large",
  "ClientSubnets": [
    "subnet-12345678",
    "subnet-87654321",
    "subnet-11223344"
  ],
  "SecurityGroups": ["sg-12345678"]
}
```

Create cluster:
```bash
aws kafka create-cluster \
  --cluster-name kafka-msk-service \
  --broker-node-group-info file://broker-config.json \
  --kafka-version 3.5.1 \
  --number-of-broker-nodes 3 \
  --enhanced-monitoring PER_TOPIC_PER_BROKER \
  --client-authentication '{"Sasl":{"Iam":{"Enabled":true}}}' \
  --encryption-info '{"EncryptionInTransit":{"ClientBroker":"TLS"}}'
```

## Step 2: Configure Security Group

Allow inbound traffic on port 9098 (IAM authentication):

```bash
aws ec2 authorize-security-group-ingress \
  --group-id sg-12345678 \
  --protocol tcp \
  --port 9098 \
  --source-group sg-application-sg
```

## Step 3: Get Bootstrap Servers

```bash
# Get cluster ARN
aws kafka list-clusters --query 'ClusterInfoList[*].[ClusterName,ClusterArn]'

# Get bootstrap brokers
aws kafka get-bootstrap-brokers --cluster-arn <cluster-arn>
```

Output example:
```json
{
  "BootstrapBrokerStringSaslIam": "b-1.kafka-msk.xxxxx.kafka.us-east-1.amazonaws.com:9098,b-2.kafka-msk.xxxxx.kafka.us-east-1.amazonaws.com:9098,b-3.kafka-msk.xxxxx.kafka.us-east-1.amazonaws.com:9098"
}
```

## Step 4: Configure IAM Permissions

Create IAM policy `kafka-msk-policy.json`:
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "kafka-cluster:Connect",
        "kafka-cluster:DescribeCluster",
        "kafka-cluster:AlterCluster"
      ],
      "Resource": "arn:aws:kafka:us-east-1:123456789012:cluster/kafka-msk-service/*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "kafka-cluster:*Topic*",
        "kafka-cluster:WriteData",
        "kafka-cluster:ReadData"
      ],
      "Resource": "arn:aws:kafka:us-east-1:123456789012:topic/kafka-msk-service/*/*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "kafka-cluster:AlterGroup",
        "kafka-cluster:DescribeGroup"
      ],
      "Resource": "arn:aws:kafka:us-east-1:123456789012:group/kafka-msk-service/*/*"
    }
  ]
}
```

Create and attach policy:
```bash
# Create policy
aws iam create-policy \
  --policy-name KafkaMSKServicePolicy \
  --policy-document file://kafka-msk-policy.json

# Attach to role (EC2/ECS/Lambda role)
aws iam attach-role-policy \
  --role-name YourApplicationRole \
  --policy-arn arn:aws:iam::123456789012:policy/KafkaMSKServicePolicy
```

## Step 5: Update Application Configuration

Update `.env` file:
```bash
KAFKA_BROKERS=b-1.kafka-msk.xxxxx.kafka.us-east-1.amazonaws.com:9098,b-2.kafka-msk.xxxxx.kafka.us-east-1.amazonaws.com:9098
KAFKA_SASL_MECHANISM=aws
KAFKA_SSL=true
AWS_REGION=us-east-1
```

## Step 6: Test Connection

Run the application and check logs:
```bash
npm run dev
```

You should see:
```
Kafka client configured with AWS MSK IAM authentication
Connecting Kafka producer...
Kafka producer connected successfully
```

## Step 7: Monitor Your Cluster

### CloudWatch Metrics

Key metrics to monitor:
- `BytesInPerSec` / `BytesOutPerSec`
- `MessagesInPerSec`
- `FetchConsumerTotalTimeMs`
- `ProduceTotalTimeMs`
- `UnderReplicatedPartitions`
- `OfflinePartitionsCount`

### View metrics:
```bash
aws cloudwatch get-metric-statistics \
  --namespace AWS/Kafka \
  --metric-name BytesInPerSec \
  --dimensions Name=Cluster Name,Value=kafka-msk-service \
  --start-time 2026-02-02T00:00:00Z \
  --end-time 2026-02-02T23:59:59Z \
  --period 3600 \
  --statistics Average
```

## Troubleshooting

### Connection Issues

1. **Check security group**:
```bash
aws ec2 describe-security-groups --group-ids sg-12345678
```

2. **Verify IAM permissions**:
```bash
aws iam get-role-policy --role-name YourApplicationRole --policy-name KafkaMSKServicePolicy
```

3. **Test connectivity from EC2**:
```bash
# Install Kafka tools
wget https://archive.apache.org/dist/kafka/3.5.1/kafka_2.13-3.5.1.tgz
tar -xzf kafka_2.13-3.5.1.tgz
cd kafka_2.13-3.5.1

# Test connection
bin/kafka-topics.sh --bootstrap-server <bootstrap-servers> \
  --command-config client.properties \
  --list
```

client.properties:
```properties
security.protocol=SASL_SSL
sasl.mechanism=AWS_MSK_IAM
sasl.jaas.config=software.amazon.msk.auth.iam.IAMLoginModule required;
sasl.client.callback.handler.class=software.amazon.msk.auth.iam.IAMClientCallbackHandler
```

### Performance Tuning

1. **Increase broker size** for higher throughput
2. **Add more partitions** for parallelism
3. **Enable compression** (already configured)
4. **Tune batch sizes** in application config

## Cost Optimization

1. **Right-size brokers**: Start with kafka.m5.large, scale as needed
2. **Use auto-scaling storage**: Enabled by default
3. **Set appropriate retention**: 7 days default (configurable)
4. **Monitor unused topics**: Delete if not needed

## Backup and Recovery

MSK automatically backs up data through replication. For additional backup:

1. **Use MSK Connect** for backup to S3
2. **Mirror topics** to another cluster
3. **Regular topic snapshots** using Kafka tools

## Production Checklist

- [ ] Cluster deployed in 3 AZs
- [ ] IAM authentication enabled
- [ ] Security groups configured
- [ ] Enhanced monitoring enabled
- [ ] CloudWatch alarms set up
- [ ] IAM permissions tested
- [ ] Application successfully connects
- [ ] Topics created and tested
- [ ] Backup strategy in place
- [ ] Cost monitoring enabled
