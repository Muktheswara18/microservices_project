const express = require('express');
const Joi = require('joi');
const { v4: uuidv4 } = require('uuid');
const Claim = require('../models/Claim');
const KafkaProducer = require('../kafka/producer');
const { cacheMiddleware } = require('../redis/cache');

const router = express.Router();

// Validation schemas
const createClaimSchema = Joi.object({
  policyId: Joi.string().required().min(1).max(50),
  userId: Joi.string().required().min(1).max(50),
  amount: Joi.number().required().min(0).max(1000000),
  description: Joi.string().required().min(1).max(1000)
});

// Initialize Kafka producer
const kafkaProducer = new KafkaProducer();

// POST /claims - Submit a new claim
router.post('/', async (req, res) => {
  try {
    // Validate request body
    const { error, value } = createClaimSchema.validate(req.body);
    if (error) {
      return res.status(400).json({
        success: false,
        message: 'Validation error',
        errors: error.details.map(detail => detail.message)
      });
    }

    // Create claim document
    const claimData = {
      ...value,
      status: 'submitted'
    };

    const claim = new Claim(claimData);
    await claim.save();

    // Publish claim_submitted event to Kafka
    try {
      await kafkaProducer.publishClaimSubmitted({
        id: claim._id.toString(),
        ...claimData
      });
    } catch (kafkaError) {
      console.error('Failed to publish claim_submitted event:', kafkaError);
      // Continue processing even if Kafka fails
    }

    res.status(201).json({
      success: true,
      message: 'Claim submitted successfully',
      data: {
        id: claim._id,
        policyId: claim.policyId,
        userId: claim.userId,
        amount: claim.amount,
        description: claim.description,
        status: claim.status,
        createdAt: claim.createdAt
      }
    });

  } catch (error) {
    console.error('Error creating claim:', error);
    res.status(500).json({
      success: false,
      message: 'Internal server error',
      error: process.env.NODE_ENV === 'development' ? error.message : undefined
    });
  }
});

// GET /claims/:id - Get claim details with caching
router.get('/:id', cacheMiddleware, async (req, res) => {
  try {
    const { id } = req.params;

    // Validate ID format
    if (!id.match(/^[0-9a-fA-F]{24}$/)) {
      return res.status(400).json({
        success: false,
        message: 'Invalid claim ID format'
      });
    }

    const claim = await Claim.findById(id);
    
    if (!claim) {
      return res.status(404).json({
        success: false,
        message: 'Claim not found'
      });
    }

    res.json({
      success: true,
      data: {
        id: claim._id,
        policyId: claim.policyId,
        userId: claim.userId,
        amount: claim.amount,
        description: claim.description,
        status: claim.status,
        settlementAmount: claim.settlementAmount,
        verificationNotes: claim.verificationNotes,
        settlementNotes: claim.settlementNotes,
        createdAt: claim.createdAt,
        updatedAt: claim.updatedAt
      }
    });

  } catch (error) {
    console.error('Error fetching claim:', error);
    res.status(500).json({
      success: false,
      message: 'Internal server error',
      error: process.env.NODE_ENV === 'development' ? error.message : undefined
    });
  }
});

// GET /claims - Get all claims (with pagination)
router.get('/', async (req, res) => {
  try {
    const page = parseInt(req.query.page) || 1;
    const limit = parseInt(req.query.limit) || 10;
    const skip = (page - 1) * limit;

    const filter = {};
    if (req.query.status) filter.status = req.query.status;
    if (req.query.userId) filter.userId = req.query.userId;
    if (req.query.policyId) filter.policyId = req.query.policyId;

    const claims = await Claim.find(filter)
      .sort({ createdAt: -1 })
      .skip(skip)
      .limit(limit)
      .select('-__v');

    const total = await Claim.countDocuments(filter);

    res.json({
      success: true,
      data: claims,
      pagination: {
        page,
        limit,
        total,
        pages: Math.ceil(total / limit)
      }
    });

  } catch (error) {
    console.error('Error fetching claims:', error);
    res.status(500).json({
      success: false,
      message: 'Internal server error',
      error: process.env.NODE_ENV === 'development' ? error.message : undefined
    });
  }
});

// Health check endpoint
router.get('/health', (req, res) => {
  res.json({
    success: true,
    message: 'Claims service is healthy',
    timestamp: new Date().toISOString()
  });
});

module.exports = router;
