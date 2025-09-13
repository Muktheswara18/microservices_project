const { Kafka } = require('kafkajs');

class KafkaProducer {
  constructor() {
    this.kafka = Kafka({
      clientId: process.env.KAFKA_CLIENT_ID || 'settlement-service',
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

  async publishClaimSettled(claimData) {
    try {
      const message = {
        topic: 'claims_settled',
        messages: [{
          key: claimData.claimId,
          value: JSON.stringify({
            claimId: claimData.claimId,
            status: claimData.status,
            settlementAmount: claimData.settlementAmount,
            settlementNotes: claimData.settlementNotes,
            settledAt: new Date().toISOString(),
            timestamp: new Date().toISOString()
          })
        }]
      };

      const result = await this.producer.send(message);
      console.log('Claim settled event published:', result);
      return result;
    } catch (error) {
      console.error('Error publishing claim_settled event:', error);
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
