const express = require('express');
const { SQSClient, SendMessageCommand, GetQueueAttributesCommand } = require('@aws-sdk/client-sqs');

const app = express();
app.use(express.json());

const sqs = new SQSClient({ region: process.env.AWS_REGION || 'us-east-2' });
const QUEUE_URL = process.env.QUEUE_URL;

// Health endpoint — used by ALB
app.get('/health', (req, res) => {
  res.json({ status: 'healthy', service: 'producer' });
});

// POST /orders — the key endpoint.
// Notice how fast this returns: write to queue + respond. No waiting
// for email service, inventory service, etc. That happens async in the consumer.
app.post('/orders', async (req, res) => {
  const { user_id = 'anonymous', item, amount } = req.body;

  if (!item || !amount) {
    return res.status(400).json({ error: 'item and amount are required' });
  }

  const order = {
    id:        `ord_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
    user_id,
    item,
    amount,
    createdAt: new Date().toISOString()
  };

  try {
    await sqs.send(new SendMessageCommand({
      QueueUrl:    QUEUE_URL,
      MessageBody: JSON.stringify(order),
      // MessageAttributes let the consumer filter without parsing the body
      MessageAttributes: {
        userId: { DataType: 'String', StringValue: user_id },
      }
    }));

    // Return 201 immediately — client doesn't wait for email, inventory, etc.
    res.status(201).json({ accepted: true, order });
  } catch (err) {
    console.error(JSON.stringify({ level: 'ERROR', msg: 'publish failed', error: err.message }));
    res.status(500).json({ error: 'failed to queue order' });
  }
});

// GET /queue/stats — peek at queue depth for demos
app.get('/queue/stats', async (req, res) => {
  try {
    const out = await sqs.send(new GetQueueAttributesCommand({
      QueueUrl: QUEUE_URL,
      AttributeNames: [
        'ApproximateNumberOfMessages',
        'ApproximateNumberOfMessagesNotVisible',
        'ApproximateNumberOfMessagesDelayed'
      ]
    }));
    res.json(out.Attributes);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// POST /orders/bad — simulate a message the consumer will fail on.
// Useful to demonstrate the DLQ behaviour.
app.post('/orders/bad', async (req, res) => {
  const order = {
    id: `bad_${Date.now()}`,
    __poison: true,   // consumer watches for this flag and throws
    createdAt: new Date().toISOString()
  };
  await sqs.send(new SendMessageCommand({
    QueueUrl:    QUEUE_URL,
    MessageBody: JSON.stringify(order),
  }));
  res.status(201).json({ accepted: true, will_fail: true, order });
});

process.on('SIGTERM', () => process.exit(0));
app.listen(3000, () => console.log('producer-service :3000'));
