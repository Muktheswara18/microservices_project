const { Kafka } = require('kafkajs');

class KafkaProducer {
  constructor() {
    this.kafka = Kafka({
      clientId: process.env.KAFKA_CLIENT_ID || 'claims-service',
      brokers: [process.env.KAFKA_BROKERS || 'localhost:9092'],
      retry: {
        initialRetryTime: 100,
        retries: 8
      }
    });
    this.producer = this.kafka.producer();
  }

  async connect() {
    try {
      await this.producer.connect();
      console.log('Kafka Producer connected');
    } catch (error) {
      console.error('Kafka Producer connection error:', error);
      throw error;
    }
  }

  async publishClaimSubmitted(claimData) {
    try {
      const message = {
        topic: 'claims_submitted',
        messages: [{
          key: claimData.id,
          value: JSON.stringify({
            claimId: claimData.id,
            policyId: claimData.policyId,
            userId: claimData.userId,
            amount: claimData.amount,
            description: claimData.description,
            status: claimData.status,
            timestamp: new Date().toISOString()
          })
        }]
      };

      const result = await this.producer.send(message);
      console.log('Claim submitted event published:', result);
      return result;
    } catch (error) {
      console.error('Error publishing claim_submitted event:', error);
      throw error;
    }
  }

  async disconnect() {
    try {
      await this.producer.disconnect();
      console.log('Kafka Producer disconnected');
    } catch (error) {
      console.error('Kafka Producer disconnect error:', error);
    }
  }
}

module.exports = KafkaProducer;
