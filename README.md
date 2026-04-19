# POC 4 — Async Messaging with SQS (Standalone)

Self-contained. Fargate producer + SQS queue + Lambda consumer + DLQ.
No dependency on other POCs.

## What you'll learn
- Why async messaging prevents distributed monoliths
- SQS message lifecycle (send → visibility → delete or retry)
- Dead Letter Queues for poison messages
- Partial batch failure (only retry failed messages)
- IAM policies scoped to specific queues

## Quick start

```bash
# 1. Deploy
terraform init
terraform apply

# 2. Save outputs
export AWS_REGION=us-east-2
export ALB=$(terraform output -raw alb_dns)
export ECR_URL=$(terraform output -raw ecr_url)
export CLUSTER=$(terraform output -raw cluster_name)
export QUEUE_URL=$(terraform output -raw queue_url)
export DLQ_URL=$(terraform output -raw dlq_url)
export LOG_GROUP=$(terraform output -raw consumer_log_group)

# 3. Build + push producer image
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
aws ecr get-login-password --region $AWS_REGION | \
  docker login --username AWS --password-stdin \
  $ACCOUNT.dkr.ecr.$AWS_REGION.amazonaws.com

cd services/producer
docker build --platform linux/amd64 -t producer:latest .
docker tag producer:latest $ECR_URL:latest
docker push $ECR_URL:latest
cd ../..

aws ecs update-service --cluster $CLUSTER --service producer \
  --force-new-deployment --region $AWS_REGION
aws ecs wait services-stable --cluster $CLUSTER \
  --services producer --region $AWS_REGION

# 4. Send a good order (returns immediately, processed async)
curl -X POST http://$ALB/orders -H 'Content-Type: application/json' \
  -d '{"user_id":"alice","item":"Widget","amount":29.99}'

# 5. Watch consumer Lambda logs (in another terminal)
aws logs tail $LOG_GROUP --follow --region $AWS_REGION

# 6. Send a "poison" message — demonstrates DLQ
curl -X POST http://$ALB/orders/bad
# Wait 1 min — after 3 failures, the message lands in DLQ

# 7. Check DLQ depth
aws sqs get-queue-attributes --queue-url $DLQ_URL \
  --attribute-names ApproximateNumberOfMessages --region $AWS_REGION

# 8. Destroy
terraform destroy
```

## Cost
~$0.25/hr running idle (mostly NAT GW). ~$0.50 for a 2hr session.
SQS + Lambda are free tier at POC volumes.

## See also
`poc4-sqs-async.html` for full walkthrough with theory, diagrams, and simulations.
