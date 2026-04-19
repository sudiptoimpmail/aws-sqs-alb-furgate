// Consumer Lambda — triggered by SQS automatically when messages arrive.
//
// Key patterns demonstrated:
// 1. Partial batch failure (ReportBatchItemFailures) — only retry failed msgs
// 2. Idempotency marker — log what we processed (real apps use a dedup DB)
// 3. Poison message detection — force a failure to demo the DLQ
//
// Lambda automatically retries failed messages. After 3 receives they go to DLQ.
// See Terraform: visibility_timeout_seconds, maxReceiveCount, redrive_policy

exports.handler = async (event) => {
  const batchItemFailures = [];

  for (const record of event.Records) {
    const msgId = record.messageId;

    try {
      const order = JSON.parse(record.body);
      console.log(JSON.stringify({
        level: 'INFO',
        msg: 'processing order',
        orderId: order.id,
        userId: order.user_id,
        receiveCount: record.attributes?.ApproximateReceiveCount,
      }));

      // Simulated failure — any message with __poison flag throws.
      // This demonstrates the DLQ behaviour: SQS retries 3x then sends to DLQ.
      if (order.__poison) {
        throw new Error('poison message — intentional failure for demo');
      }

      // In production: send confirmation email, update inventory, ping warehouse.
      // For the POC we just log that we "did the work".
      console.log(JSON.stringify({
        level: 'INFO',
        msg: 'email would be sent',
        orderId: order.id,
        item: order.item,
      }));

      // Simulated "work" — short sleep to show latency isn't the caller's problem
      await new Promise(r => setTimeout(r, 100));

    } catch (err) {
      console.error(JSON.stringify({
        level: 'ERROR',
        msg: 'failed to process message',
        messageId: msgId,
        error: err.message,
      }));
      // Mark just this message as failed — other messages in the batch still succeed.
      // Without this, if 1 message fails, ALL 10 would be retried.
      batchItemFailures.push({ itemIdentifier: msgId });
    }
  }

  // SQS reads this return value and only retries the messages listed.
  return { batchItemFailures };
};
