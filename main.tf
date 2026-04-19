# ─────────────────────────────────────────────────────────────
# POC 4 — Async messaging with SQS (Fargate producer → Lambda consumer)
# ─────────────────────────────────────────────────────────────
# Standalone. Creates its own VPC, Fargate producer, SQS + DLQ, and
# Lambda consumer. Run `terraform destroy` when done.
#
# Flow:  Client → ALB → Fargate (producer) → SQS → Lambda (consumer)
#                                              ↓  (after 3 failures)
#                                             DLQ
# ─────────────────────────────────────────────────────────────

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws     = { source = "hashicorp/aws",     version = "~> 5.0" }
    archive = { source = "hashicorp/archive", version = "~> 2.4" }
  }
}

provider "aws" {
  region = var.aws_region
}

# ─── Variables ────────────────────────────────────────────────
variable "env"        { default = "poc4" }
variable "aws_region" { default = "us-east-2" }

# ═════════════════════════════════════════════════════════════
# NETWORK — minimal VPC (producer needs egress to reach SQS)
# ═════════════════════════════════════════════════════════════
resource "aws_vpc" "main" {
  cidr_block           = "10.0.0.0/16"
  enable_dns_hostnames = true
  enable_dns_support   = true
  tags = { Name = "${var.env}-vpc" }
}

resource "aws_internet_gateway" "igw" {
  vpc_id = aws_vpc.main.id
  tags   = { Name = "${var.env}-igw" }
}

data "aws_availability_zones" "available" { state = "available" }

resource "aws_subnet" "public" {
  count                   = 2
  vpc_id                  = aws_vpc.main.id
  cidr_block              = cidrsubnet(aws_vpc.main.cidr_block, 8, count.index)
  availability_zone       = data.aws_availability_zones.available.names[count.index]
  map_public_ip_on_launch = true
  tags = { Name = "${var.env}-public-${count.index}" }
}

resource "aws_subnet" "private" {
  count             = 2
  vpc_id            = aws_vpc.main.id
  cidr_block        = cidrsubnet(aws_vpc.main.cidr_block, 8, count.index + 10)
  availability_zone = data.aws_availability_zones.available.names[count.index]
  tags = { Name = "${var.env}-private-${count.index}" }
}

resource "aws_eip" "nat" {
  domain     = "vpc"
  depends_on = [aws_internet_gateway.igw]
}

resource "aws_nat_gateway" "nat" {
  allocation_id = aws_eip.nat.id
  subnet_id     = aws_subnet.public[0].id
  tags          = { Name = "${var.env}-nat" }
  depends_on    = [aws_internet_gateway.igw]
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.igw.id
  }
}
resource "aws_route_table_association" "public" {
  count          = 2
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.nat.id
  }
}
resource "aws_route_table_association" "private" {
  count          = 2
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}

# ═════════════════════════════════════════════════════════════
# SQS — queue + dead letter queue
#
# Key tuning knobs:
# - visibility_timeout_seconds (60s) must be >= Lambda timeout
# - maxReceiveCount (3) = retry 3 times before giving up
# - message_retention_seconds (1 day) = how long msgs stick around
# ═════════════════════════════════════════════════════════════

# DLQ created FIRST — the main queue references it
resource "aws_sqs_queue" "orders_dlq" {
  name                      = "${var.env}-orders-dlq"
  message_retention_seconds = 1209600   # 14 days for investigation
}

resource "aws_sqs_queue" "orders" {
  name                       = "${var.env}-orders"
  visibility_timeout_seconds = 60       # must be >= consumer timeout
  message_retention_seconds  = 86400    # 1 day

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.orders_dlq.arn
    maxReceiveCount     = 3
  })
}

# ═════════════════════════════════════════════════════════════
# PRODUCER — Fargate service that accepts orders and writes to SQS
# ═════════════════════════════════════════════════════════════

# Public ALB so you can POST /orders from your laptop
resource "aws_security_group" "alb" {
  name   = "${var.env}-alb"
  vpc_id = aws_vpc.main.id

  ingress {
    from_port   = 80
    to_port     = 80
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_lb" "main" {
  name               = "${var.env}-alb"
  load_balancer_type = "application"
  subnets            = aws_subnet.public[*].id
  security_groups    = [aws_security_group.alb.id]
}

resource "aws_lb_target_group" "producer" {
  name        = "${var.env}-producer-tg"
  port        = 3000
  protocol    = "HTTP"
  target_type = "ip"
  vpc_id      = aws_vpc.main.id

  health_check {
    path                = "/health"
    interval            = 30
    healthy_threshold   = 2
    unhealthy_threshold = 3
    matcher             = "200"
  }
}

resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.main.arn
  port              = 80
  protocol          = "HTTP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.producer.arn
  }
}

# ECR repository for the producer image
resource "aws_ecr_repository" "producer" {
  name         = "${var.env}-producer"
  force_delete = true
}

# ECS cluster
resource "aws_ecs_cluster" "main" {
  name = "${var.env}-cluster"
}

# Log group for producer
resource "aws_cloudwatch_log_group" "producer" {
  name              = "/ecs/${var.env}/producer"
  retention_in_days = 1
}

# ─── IAM for ECS ────────────────────────────────────────────
# Execution role — ECS agent uses this to pull images and write logs
resource "aws_iam_role" "ecs_execution" {
  name = "${var.env}-ecs-execution"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}
resource "aws_iam_role_policy_attachment" "ecs_execution" {
  role       = aws_iam_role.ecs_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

# Task role — the PRODUCER uses this at runtime to call SQS
resource "aws_iam_role" "producer_task" {
  name = "${var.env}-producer-task"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

# Only sqs:SendMessage + GetQueueAttributes, scoped to this queue only
resource "aws_iam_role_policy" "producer_sqs" {
  name = "producer-sqs"
  role = aws_iam_role.producer_task.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "sqs:SendMessage",
        "sqs:GetQueueAttributes",
        "sqs:GetQueueUrl"
      ]
      Resource = [aws_sqs_queue.orders.arn]
    }]
  })
}

# Security group for ECS tasks — only allow ALB in
resource "aws_security_group" "ecs_tasks" {
  name   = "${var.env}-ecs-tasks"
  vpc_id = aws_vpc.main.id
  ingress {
    from_port       = 3000
    to_port         = 3000
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_ecs_task_definition" "producer" {
  family                   = "${var.env}-producer"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.producer_task.arn

  container_definitions = jsonencode([{
    name      = "producer"
    image     = "${aws_ecr_repository.producer.repository_url}:latest"
    essential = true
    portMappings = [{ containerPort = 3000 }]
    environment = [
      { name = "AWS_REGION", value = var.aws_region },
      { name = "QUEUE_URL",  value = aws_sqs_queue.orders.url },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.producer.name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "ecs"
      }
    }
    healthCheck = {
      command     = ["CMD-SHELL", "wget -qO- http://localhost:3000/health || exit 1"]
      interval    = 30
      timeout     = 5
      retries     = 3
      startPeriod = 60
    }
  }])
}

resource "aws_ecs_service" "producer" {
  name            = "producer"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.producer.arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = aws_subnet.private[*].id
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = false
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.producer.arn
    container_name   = "producer"
    container_port   = 3000
  }

  depends_on = [aws_lb_listener.http]
}

# ═════════════════════════════════════════════════════════════
# CONSUMER — Lambda triggered by SQS
# ═════════════════════════════════════════════════════════════

# Package the consumer code into a zip at plan time
data "archive_file" "consumer" {
  type        = "zip"
  source_file = "${path.module}/services/consumer/index.js"
  output_path = "${path.module}/services/consumer.zip"
}

# Lambda execution role
resource "aws_iam_role" "lambda" {
  name = "${var.env}-lambda"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

# AWS managed policy for CloudWatch Logs
resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

# Permission to consume from SQS (receive + delete, scoped to this queue)
resource "aws_iam_role_policy" "lambda_sqs" {
  name = "lambda-sqs"
  role = aws_iam_role.lambda.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage",
        "sqs:GetQueueAttributes"
      ]
      Resource = [aws_sqs_queue.orders.arn]
    }]
  })
}

resource "aws_lambda_function" "consumer" {
  function_name    = "${var.env}-consumer"
  runtime          = "nodejs20.x"
  handler          = "index.handler"
  role             = aws_iam_role.lambda.arn
  filename         = data.archive_file.consumer.output_path
  source_code_hash = data.archive_file.consumer.output_base64sha256
  timeout          = 30       # must be <= queue visibility_timeout_seconds
  memory_size      = 128
}

# Wire SQS → Lambda. AWS polls the queue and invokes Lambda with batches.
resource "aws_lambda_event_source_mapping" "sqs_trigger" {
  event_source_arn = aws_sqs_queue.orders.arn
  function_name    = aws_lambda_function.consumer.arn
  batch_size       = 5
  enabled          = true

  # ReportBatchItemFailures — allows partial failures.
  # If 1 of 5 messages fails, only that 1 is retried.
  function_response_types = ["ReportBatchItemFailures"]
}

# Log group for the Lambda (pre-create so we control retention)
resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${aws_lambda_function.consumer.function_name}"
  retention_in_days = 1
}

# ═════════════════════════════════════════════════════════════
# ALARM — DLQ depth > 0 means consumer is failing
# ═════════════════════════════════════════════════════════════
resource "aws_cloudwatch_metric_alarm" "dlq_not_empty" {
  alarm_name          = "${var.env}-dlq-not-empty"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.orders_dlq.name }
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 1
  period              = 60
  statistic           = "Sum"
  alarm_description   = "Messages in DLQ — consumer failed 3x. Investigate."
  treat_missing_data  = "notBreaching"
}

# ═════════════════════════════════════════════════════════════
# OUTPUTS
# ═════════════════════════════════════════════════════════════
output "alb_dns" {
  description = "POST orders to: http://<alb_dns>/orders"
  value       = aws_lb.main.dns_name
}

output "ecr_url" {
  description = "ECR repo URL — push the producer image here"
  value       = aws_ecr_repository.producer.repository_url
}

output "cluster_name" {
  value = aws_ecs_cluster.main.name
}

output "queue_url" {
  description = "Main queue URL (for manual testing)"
  value       = aws_sqs_queue.orders.url
}

output "dlq_url" {
  description = "DLQ URL — inspect failed messages here"
  value       = aws_sqs_queue.orders_dlq.url
}

output "consumer_log_group" {
  description = "Tail with: aws logs tail <name> --follow"
  value       = aws_cloudwatch_log_group.lambda.name
}
