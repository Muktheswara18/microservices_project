const { Kafka } = require('kafkajs');

class KafkaConsumer {
  constructor() {
    this.kafka = Kafka({
      clientId: process.env.KAFKA_CLIENT_ID || 'verification-service',
      brokers: [process.env.KAFKA_BROKERS || 'localhost:9092'],
      retry: {
        initialRetryTime: 100,
        retries: 8
      }
    });
    this.consumer = this.kafka.consumer({ 
      groupId: process.env.KAFKA_GROUP_ID || 'verification-service-group' 
    });
  }

  async connect() {
    try {
      await this.consumer.connect();
      console.log('Kafka Consumer connected');
    } catch (error) {
      console.error('Kafka Consumer connection error:', error);
      throw error;
    }
  }

  async subscribeToTopics(topics) {
    try {
      await this.consumer.subscribe({ topics });
      console.log(`Subscribed to topics: ${topics.join(', ')}`);
    } catch (error) {
      console.error('Error subscribing to topics:', error);
      throw error;
    }
  }

  async run(messageHandlers) {
    try {
      await this.consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
          try {
            const key = message.key?.toString();
            const value = JSON.parse(message.value.toString());
            
            console.log(`Received message from topic ${topic}:`, { key, value });
            
            if (messageHandlers[topic]) {
              await messageHandlers[topic](value, key);
            } else {
              console.warn(`No handler found for topic: ${topic}`);
            }
          } catch (error) {
            console.error('Error processing message:', error);
          }
        }
      });
    } catch (error) {
      console.error('Error running consumer:', error);
      throw error;
    }
  }

  async disconnect() {
    try {
      await this.consumer.disconnect();
      console.log('Kafka Consumer disconnected');
    } catch (error) {
      console.error('Kafka Consumer disconnect error:', error);
    }
  }
}

module.exports = KafkaConsumer;
