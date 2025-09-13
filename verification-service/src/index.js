const express = require('express');
const mongoose = require('mongoose');
require('dotenv').config();

const connectDB = require('./utils/db');
const Claim = require('./models/Claim');
const KafkaConsumer = require('./kafka/consumer');
const KafkaProducer = require('./kafka/producer');

const app = express();
const PORT = process.env.PORT || 3002;

// Initialize Kafka components
const kafkaConsumer = new KafkaConsumer();
const kafkaProducer = new KafkaProducer();

// Express middleware
app.use(express.json());

// Health check endpoint
app.get('/health', (req, res) => {
  res.json({
    success: true,
    message: 'Verification service is running',
    timestamp: new Date().toISOString(),
    version: '1.0.0'
  });
});

// Verification logic
const verifyClaim = async (claimData) => {
  try {
    const { claimId, amount } = claimData;
    const maxAutoVerifyAmount = parseInt(process.env.MAX_AUTO_VERIFY_AMOUNT) || 50000;
    
    let status, verificationNotes;
    
    if (amount <= maxAutoVerifyAmount) {
      status = 'verified';
      verificationNotes = `Auto-verified: Amount ${amount} is within auto-verification limit of ${maxAutoVerifyAmount}`;
    } else {
      status = 'manual_review';
      verificationNotes = `Manual review required: Amount ${amount} exceeds auto-verification limit of ${maxAutoVerifyAmount}`;
    }
    
    // Update claim in MongoDB
    const updatedClaim = await Claim.findByIdAndUpdate(
      claimId,
      { 
        status,
        verificationNotes,
        updatedAt: new Date()
      },
      { new: true }
    );
    
    if (!updatedClaim) {
      throw new Error(`Claim with ID ${claimId} not found`);
    }
    
    console.log(`Claim ${claimId} verification completed: ${status}`);
    
    // Publish claim_verified event
    await kafkaProducer.publishClaimVerified({
      claimId,
      status,
      verificationNotes
    });
    
    return { success: true, status, verificationNotes };
    
  } catch (error) {
    console.error('Error verifying claim:', error);
    throw error;
  }
};

// Message handlers
const messageHandlers = {
  claims_submitted: async (claimData, key) => {
    try {
      console.log(`Processing claim submission: ${key}`);
      await verifyClaim(claimData);
    } catch (error) {
      console.error(`Error processing claim submission ${key}:`, error);
    }
  }
};

// Graceful shutdown
const gracefulShutdown = async (signal) => {
  console.log(`Received ${signal}. Starting graceful shutdown...`);
  
  try {
    await kafkaConsumer.disconnect();
    await kafkaProducer.disconnect();
    await mongoose.connection.close();
    console.log('All connections closed');
    process.exit(0);
  } catch (error) {
    console.error('Error during shutdown:', error);
    process.exit(1);
  }
};

process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGINT', () => gracefulShutdown('SIGINT'));

// Start server
const startServer = async () => {
  try {
    // Connect to MongoDB
    await connectDB();
    
    // Connect to Kafka
    await kafkaConsumer.connect();
    await kafkaProducer.connect();
    
    // Subscribe to topics
    await kafkaConsumer.subscribeToTopics(['claims_submitted']);
    
    // Start consuming messages
    await kafkaConsumer.run(messageHandlers);
    
    // Start Express server
    app.listen(PORT, () => {
      console.log(`Verification service running on port ${PORT}`);
      console.log(`Environment: ${process.env.NODE_ENV}`);
      console.log(`Max auto-verify amount: ${process.env.MAX_AUTO_VERIFY_AMOUNT || 50000}`);
    });
    
  } catch (error) {
    console.error('Failed to start server:', error);
    process.exit(1);
  }
};

startServer();
