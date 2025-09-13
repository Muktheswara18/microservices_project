const express = require('express');
const mongoose = require('mongoose');
require('dotenv').config();

const connectDB = require('./utils/db');
const Claim = require('./models/Claim');
const KafkaConsumer = require('./kafka/consumer');
const KafkaProducer = require('./kafka/producer');

const app = express();
const PORT = process.env.PORT || 3003;

// Initialize Kafka components
const kafkaConsumer = new KafkaConsumer();
const kafkaProducer = new KafkaProducer();

// Express middleware
app.use(express.json());

// Health check endpoint
app.get('/health', (req, res) => {
  res.json({
    success: true,
    message: 'Settlement service is running',
    timestamp: new Date().toISOString(),
    version: '1.0.0'
  });
});

// Settlement logic
const processSettlement = async (verificationData) => {
  try {
    const { claimId, status } = verificationData;
    const settlementPercentage = parseFloat(process.env.SETTLEMENT_PERCENTAGE) || 0.8;
    
    // Get the claim from database
    const claim = await Claim.findById(claimId);
    if (!claim) {
      throw new Error(`Claim with ID ${claimId} not found`);
    }
    
    let settlementAmount = 0;
    let settlementNotes = '';
    let newStatus = status;
    
    if (status === 'verified') {
      // Calculate settlement as percentage of claim amount
      settlementAmount = Math.round(claim.amount * settlementPercentage);
      settlementNotes = `Settlement calculated: ${settlementAmount} (${(settlementPercentage * 100)}% of ${claim.amount})`;
      newStatus = 'settled';
    } else if (status === 'manual_review') {
      // No settlement until human approval
      settlementAmount = 0;
      settlementNotes = 'Settlement pending manual review approval';
      newStatus = 'manual_review';
    } else {
      throw new Error(`Invalid verification status for settlement: ${status}`);
    }
    
    // Update claim in MongoDB
    const updatedClaim = await Claim.findByIdAndUpdate(
      claimId,
      { 
        status: newStatus,
        settlementAmount,
        settlementNotes,
        updatedAt: new Date()
      },
      { new: true }
    );
    
    console.log(`Claim ${claimId} settlement processed: ${newStatus}, Amount: ${settlementAmount}`);
    
    // Publish claim_settled event
    await kafkaProducer.publishClaimSettled({
      claimId,
      status: newStatus,
      settlementAmount,
      settlementNotes
    });
    
    return { 
      success: true, 
      status: newStatus, 
      settlementAmount, 
      settlementNotes 
    };
    
  } catch (error) {
    console.error('Error processing settlement:', error);
    throw error;
  }
};

// Message handlers
const messageHandlers = {
  claims_verified: async (verificationData, key) => {
    try {
      console.log(`Processing claim verification: ${key}`);
      await processSettlement(verificationData);
    } catch (error) {
      console.error(`Error processing claim verification ${key}:`, error);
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
    await kafkaConsumer.subscribeToTopics(['claims_verified']);
    
    // Start consuming messages
    await kafkaConsumer.run(messageHandlers);
    
    // Start Express server
    app.listen(PORT, () => {
      console.log(`Settlement service running on port ${PORT}`);
      console.log(`Environment: ${process.env.NODE_ENV}`);
      console.log(`Settlement percentage: ${(parseFloat(process.env.SETTLEMENT_PERCENTAGE) || 0.8) * 100}%`);
    });
    
  } catch (error) {
    console.error('Failed to start server:', error);
    process.exit(1);
  }
};

startServer();
