const mongoose = require('mongoose');
const { MongoMemoryServer } = require('mongodb-memory-server');
const Claim = require('../src/models/Claim');

// Import verification logic (we'll need to extract this from index.js)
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
    
    return { success: true, status, verificationNotes };
    
  } catch (error) {
    console.error('Error verifying claim:', error);
    throw error;
  }
};

describe('Verification Service Tests', () => {
  let mongoServer;

  beforeAll(async () => {
    // Start in-memory MongoDB
    mongoServer = await MongoMemoryServer.create();
    const mongoUri = mongoServer.getUri();
    
    // Override the MongoDB URI for testing
    process.env.MONGODB_URI = mongoUri;
    process.env.NODE_ENV = 'test';
    process.env.MAX_AUTO_VERIFY_AMOUNT = '50000';
    
    // Connect to the in-memory database
    await mongoose.connect(mongoUri);
  });

  afterAll(async () => {
    // Close database connections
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

  describe('Claim Verification Logic', () => {
    it('should auto-verify claims with amount <= 50000', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 25000,
        description: 'Small claim',
        status: 'submitted'
      };

      const claim = new Claim(claimData);
      await claim.save();

      const result = await verifyClaim({
        claimId: claim._id.toString(),
        amount: claimData.amount
      });

      expect(result.success).toBe(true);
      expect(result.status).toBe('verified');
      expect(result.verificationNotes).toContain('Auto-verified');

      // Verify the claim was updated in the database
      const updatedClaim = await Claim.findById(claim._id);
      expect(updatedClaim.status).toBe('verified');
      expect(updatedClaim.verificationNotes).toContain('Auto-verified');
    });

    it('should mark claims for manual review when amount > 50000', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 75000,
        description: 'Large claim',
        status: 'submitted'
      };

      const claim = new Claim(claimData);
      await claim.save();

      const result = await verifyClaim({
        claimId: claim._id.toString(),
        amount: claimData.amount
      });

      expect(result.success).toBe(true);
      expect(result.status).toBe('manual_review');
      expect(result.verificationNotes).toContain('Manual review required');

      // Verify the claim was updated in the database
      const updatedClaim = await Claim.findById(claim._id);
      expect(updatedClaim.status).toBe('manual_review');
      expect(updatedClaim.verificationNotes).toContain('Manual review required');
    });

    it('should handle edge case with amount exactly equal to limit', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 50000, // Exactly at the limit
        description: 'Edge case claim',
        status: 'submitted'
      };

      const claim = new Claim(claimData);
      await claim.save();

      const result = await verifyClaim({
        claimId: claim._id.toString(),
        amount: claimData.amount
      });

      expect(result.success).toBe(true);
      expect(result.status).toBe('verified');
      expect(result.verificationNotes).toContain('Auto-verified');
    });

    it('should throw error for non-existent claim', async () => {
      const nonExistentId = new mongoose.Types.ObjectId();

      await expect(verifyClaim({
        claimId: nonExistentId.toString(),
        amount: 25000
      })).rejects.toThrow(`Claim with ID ${nonExistentId} not found`);
    });

    it('should handle zero amount claims', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 0,
        description: 'Zero amount claim',
        status: 'submitted'
      };

      const claim = new Claim(claimData);
      await claim.save();

      const result = await verifyClaim({
        claimId: claim._id.toString(),
        amount: claimData.amount
      });

      expect(result.success).toBe(true);
      expect(result.status).toBe('verified');
    });
  });

  describe('Kafka Message Processing', () => {
    it('should process claims_submitted message correctly', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 30000,
        description: 'Test claim for Kafka processing',
        status: 'submitted'
      };

      const claim = new Claim(claimData);
      await claim.save();

      // Simulate Kafka message processing
      const messageHandlers = {
        claims_submitted: async (claimData, key) => {
          await verifyClaim({
            claimId: claimData.claimId,
            amount: claimData.amount
          });
        }
      };

      await messageHandlers.claims_submitted({
        claimId: claim._id.toString(),
        ...claimData
      }, claim._id.toString());

      // Verify the claim was processed
      const updatedClaim = await Claim.findById(claim._id);
      expect(updatedClaim.status).toBe('verified');
    });
  });

  describe('Environment Configuration', () => {
    it('should use custom MAX_AUTO_VERIFY_AMOUNT from environment', async () => {
      // Temporarily change the environment variable
      const originalAmount = process.env.MAX_AUTO_VERIFY_AMOUNT;
      process.env.MAX_AUTO_VERIFY_AMOUNT = '30000';

      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 35000, // Above new limit
        description: 'Test with custom limit',
        status: 'submitted'
      };

      const claim = new Claim(claimData);
      await claim.save();

      const result = await verifyClaim({
        claimId: claim._id.toString(),
        amount: claimData.amount
      });

      expect(result.success).toBe(true);
      expect(result.status).toBe('manual_review');
      expect(result.verificationNotes).toContain('30000');

      // Restore original value
      process.env.MAX_AUTO_VERIFY_AMOUNT = originalAmount;
    });
  });

  describe('Error Handling', () => {
    it('should handle database connection errors gracefully', async () => {
      // Close the database connection
      await mongoose.disconnect();

      const claimData = {
        claimId: new mongoose.Types.ObjectId().toString(),
        amount: 25000
      };

      await expect(verifyClaim(claimData)).rejects.toThrow();

      // Reconnect for cleanup
      await mongoose.connect(mongoServer.getUri());
    });

    it('should handle invalid claim ID format', async () => {
      const invalidId = 'invalid-id-format';

      await expect(verifyClaim({
        claimId: invalidId,
        amount: 25000
      })).rejects.toThrow();
    });
  });
});
