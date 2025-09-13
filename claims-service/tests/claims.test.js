const request = require('supertest');
const mongoose = require('mongoose');
const { MongoMemoryServer } = require('mongodb-memory-server');
const express = require('express');
const cors = require('cors');
const helmet = require('helmet');
const connectDB = require('../src/utils/db');
const { RedisCache } = require('../src/redis/cache');
const claimsRoutes = require('../src/routes/claims');

// Create test app
const app = express();
app.use(helmet());
app.use(cors());
app.use(express.json());
app.use('/claims', claimsRoutes);
app.get('/health', (req, res) => {
  res.json({
    success: true,
    message: 'Claims service is running',
    timestamp: new Date().toISOString(),
    version: '1.0.0'
  });
});

describe('Claims Service API Tests', () => {
  let mongoServer;
  let server;

  beforeAll(async () => {
    // Start in-memory MongoDB
    mongoServer = await MongoMemoryServer.create();
    const mongoUri = mongoServer.getUri();
    
    // Override the MongoDB URI for testing
    process.env.MONGODB_URI = mongoUri;
    process.env.NODE_ENV = 'test';
    
    // Connect to the in-memory database
    await mongoose.connect(mongoUri);
    
    // Start the server
    server = app.listen(0);
  });

  afterAll(async () => {
    // Close server and database connections
    if (server) {
      server.close();
    }
    await mongoose.disconnect();
    if (mongoServer) {
      await mongoServer.stop();
    }
  });

  beforeEach(async () => {
    // Clear the database before each test
    const collections = mongoose.connection.collections;
    for (const key in collections) {
      const collection = collections[key];
      await collection.deleteMany({});
    }
  });

  describe('POST /claims', () => {
    it('should create a new claim successfully', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 25000,
        description: 'Car accident claim'
      };

      const response = await request(app)
        .post('/claims')
        .send(claimData)
        .expect(201);

      expect(response.body.success).toBe(true);
      expect(response.body.message).toBe('Claim submitted successfully');
      expect(response.body.data).toMatchObject({
        policyId: claimData.policyId,
        userId: claimData.userId,
        amount: claimData.amount,
        description: claimData.description,
        status: 'submitted'
      });
      expect(response.body.data.id).toBeDefined();
      expect(response.body.data.createdAt).toBeDefined();
    });

    it('should return validation error for invalid data', async () => {
      const invalidClaimData = {
        policyId: '', // Empty policyId
        userId: 'USER456',
        amount: -1000, // Negative amount
        description: 'Test claim'
      };

      const response = await request(app)
        .post('/claims')
        .send(invalidClaimData)
        .expect(400);

      expect(response.body.success).toBe(false);
      expect(response.body.message).toBe('Validation error');
      expect(response.body.errors).toBeDefined();
      expect(response.body.errors.length).toBeGreaterThan(0);
    });

    it('should return validation error for missing required fields', async () => {
      const incompleteClaimData = {
        policyId: 'POL123',
        // Missing userId, amount, description
      };

      const response = await request(app)
        .post('/claims')
        .send(incompleteClaimData)
        .expect(400);

      expect(response.body.success).toBe(false);
      expect(response.body.message).toBe('Validation error');
    });

    it('should handle amount exceeding maximum limit', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 2000000, // Exceeds max limit
        description: 'High value claim'
      };

      const response = await request(app)
        .post('/claims')
        .send(claimData)
        .expect(400);

      expect(response.body.success).toBe(false);
    });
  });

  describe('GET /claims/:id', () => {
    it('should retrieve a claim by ID successfully', async () => {
      // First create a claim
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 15000,
        description: 'Test claim for retrieval'
      };

      const createResponse = await request(app)
        .post('/claims')
        .send(claimData)
        .expect(201);

      const claimId = createResponse.body.data.id;

      // Then retrieve it
      const response = await request(app)
        .get(`/claims/${claimId}`)
        .expect(200);

      expect(response.body.success).toBe(true);
      expect(response.body.data).toMatchObject({
        id: claimId,
        policyId: claimData.policyId,
        userId: claimData.userId,
        amount: claimData.amount,
        description: claimData.description,
        status: 'submitted'
      });
    });

    it('should return 404 for non-existent claim', async () => {
      const nonExistentId = new mongoose.Types.ObjectId();
      
      const response = await request(app)
        .get(`/claims/${nonExistentId}`)
        .expect(404);

      expect(response.body.success).toBe(false);
      expect(response.body.message).toBe('Claim not found');
    });

    it('should return 400 for invalid claim ID format', async () => {
      const invalidId = 'invalid-id-format';
      
      const response = await request(app)
        .get(`/claims/${invalidId}`)
        .expect(400);

      expect(response.body.success).toBe(false);
      expect(response.body.message).toBe('Invalid claim ID format');
    });
  });

  describe('GET /claims', () => {
    beforeEach(async () => {
      // Create test claims
      const claims = [
        {
          policyId: 'POL001',
          userId: 'USER001',
          amount: 10000,
          description: 'Claim 1',
          status: 'submitted'
        },
        {
          policyId: 'POL002',
          userId: 'USER002',
          amount: 20000,
          description: 'Claim 2',
          status: 'verified'
        },
        {
          policyId: 'POL001',
          userId: 'USER001',
          amount: 30000,
          description: 'Claim 3',
          status: 'settled'
        }
      ];

      for (const claim of claims) {
        await request(app)
          .post('/claims')
          .send(claim);
      }
    });

    it('should retrieve all claims with pagination', async () => {
      const response = await request(app)
        .get('/claims')
        .expect(200);

      expect(response.body.success).toBe(true);
      expect(response.body.data).toHaveLength(3);
      expect(response.body.pagination).toMatchObject({
        page: 1,
        limit: 10,
        total: 3,
        pages: 1
      });
    });

    it('should filter claims by status', async () => {
      const response = await request(app)
        .get('/claims?status=verified')
        .expect(200);

      expect(response.body.success).toBe(true);
      expect(response.body.data).toHaveLength(1);
      expect(response.body.data[0].status).toBe('verified');
    });

    it('should filter claims by userId', async () => {
      const response = await request(app)
        .get('/claims?userId=USER001')
        .expect(200);

      expect(response.body.success).toBe(true);
      expect(response.body.data).toHaveLength(2);
      expect(response.body.data.every(claim => claim.userId === 'USER001')).toBe(true);
    });

    it('should support pagination parameters', async () => {
      const response = await request(app)
        .get('/claims?page=1&limit=2')
        .expect(200);

      expect(response.body.success).toBe(true);
      expect(response.body.data).toHaveLength(2);
      expect(response.body.pagination).toMatchObject({
        page: 1,
        limit: 2,
        total: 3,
        pages: 2
      });
    });
  });

  describe('Health Check', () => {
    it('should return health status', async () => {
      const response = await request(app)
        .get('/health')
        .expect(200);

      expect(response.body.success).toBe(true);
      expect(response.body.message).toBe('Claims service is running');
      expect(response.body.timestamp).toBeDefined();
      expect(response.body.version).toBe('1.0.0');
    });
  });
});
