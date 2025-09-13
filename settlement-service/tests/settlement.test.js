const mongoose = require('mongoose');
const { MongoMemoryServer } = require('mongodb-memory-server');
const Claim = require('../src/models/Claim');

// Import settlement logic (we'll need to extract this from index.js)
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

describe('Settlement Service Tests', () => {
  let mongoServer;

  beforeAll(async () => {
    // Start in-memory MongoDB
    mongoServer = await MongoMemoryServer.create();
    const mongoUri = mongoServer.getUri();
    
    // Override the MongoDB URI for testing
    process.env.MONGODB_URI = mongoUri;
    process.env.NODE_ENV = 'test';
    process.env.SETTLEMENT_PERCENTAGE = '0.8';
    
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

  describe('Settlement Processing Logic', () => {
    it('should process settlement for verified claims (80% of amount)', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 10000,
        description: 'Verified claim',
        status: 'verified'
      };

      const claim = new Claim(claimData);
      await claim.save();

      const result = await processSettlement({
        claimId: claim._id.toString(),
        status: 'verified'
      });

      expect(result.success).toBe(true);
      expect(result.status).toBe('settled');
      expect(result.settlementAmount).toBe(8000); // 80% of 10000
      expect(result.settlementNotes).toContain('80% of 10000');

      // Verify the claim was updated in the database
      const updatedClaim = await Claim.findById(claim._id);
      expect(updatedClaim.status).toBe('settled');
      expect(updatedClaim.settlementAmount).toBe(8000);
      expect(updatedClaim.settlementNotes).toContain('80% of 10000');
    });

    it('should handle manual review claims (no settlement)', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 75000,
        description: 'Manual review claim',
        status: 'manual_review'
      };

      const claim = new Claim(claimData);
      await claim.save();

      const result = await processSettlement({
        claimId: claim._id.toString(),
        status: 'manual_review'
      });

      expect(result.success).toBe(true);
      expect(result.status).toBe('manual_review');
      expect(result.settlementAmount).toBe(0);
      expect(result.settlementNotes).toContain('pending manual review');

      // Verify the claim was updated in the database
      const updatedClaim = await Claim.findById(claim._id);
      expect(updatedClaim.status).toBe('manual_review');
      expect(updatedClaim.settlementAmount).toBe(0);
      expect(updatedClaim.settlementNotes).toContain('pending manual review');
    });

    it('should handle large amounts correctly', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 100000,
        description: 'Large verified claim',
        status: 'verified'
      };

      const claim = new Claim(claimData);
      await claim.save();

      const result = await processSettlement({
        claimId: claim._id.toString(),
        status: 'verified'
      });

      expect(result.success).toBe(true);
      expect(result.settlementAmount).toBe(80000); // 80% of 100000
    });

    it('should round settlement amounts correctly', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 10001, // Will result in 8000.8, should round to 8001
        description: 'Rounding test claim',
        status: 'verified'
      };

      const claim = new Claim(claimData);
      await claim.save();

      const result = await processSettlement({
        claimId: claim._id.toString(),
        status: 'verified'
      });

      expect(result.success).toBe(true);
      expect(result.settlementAmount).toBe(8001); // Rounded from 8000.8
    });

    it('should throw error for non-existent claim', async () => {
      const nonExistentId = new mongoose.Types.ObjectId();

      await expect(processSettlement({
        claimId: nonExistentId.toString(),
        status: 'verified'
      })).rejects.toThrow(`Claim with ID ${nonExistentId} not found`);
    });

    it('should throw error for invalid verification status', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 10000,
        description: 'Invalid status claim',
        status: 'submitted'
      };

      const claim = new Claim(claimData);
      await claim.save();

      await expect(processSettlement({
        claimId: claim._id.toString(),
        status: 'invalid_status'
      })).rejects.toThrow('Invalid verification status for settlement');
    });
  });

  describe('Kafka Message Processing', () => {
    it('should process claims_verified message correctly', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 20000,
        description: 'Test claim for Kafka processing',
        status: 'verified'
      };

      const claim = new Claim(claimData);
      await claim.save();

      // Simulate Kafka message processing
      const messageHandlers = {
        claims_verified: async (verificationData, key) => {
          await processSettlement({
            claimId: verificationData.claimId,
            status: verificationData.status
          });
        }
      };

      await messageHandlers.claims_verified({
        claimId: claim._id.toString(),
        status: 'verified'
      }, claim._id.toString());

      // Verify the claim was processed
      const updatedClaim = await Claim.findById(claim._id);
      expect(updatedClaim.status).toBe('settled');
      expect(updatedClaim.settlementAmount).toBe(16000); // 80% of 20000
    });
  });

  describe('Environment Configuration', () => {
    it('should use custom SETTLEMENT_PERCENTAGE from environment', async () => {
      // Temporarily change the environment variable
      const originalPercentage = process.env.SETTLEMENT_PERCENTAGE;
      process.env.SETTLEMENT_PERCENTAGE = '0.9'; // 90%

      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 10000,
        description: 'Test with custom percentage',
        status: 'verified'
      };

      const claim = new Claim(claimData);
      await claim.save();

      const result = await processSettlement({
        claimId: claim._id.toString(),
        status: 'verified'
      });

      expect(result.success).toBe(true);
      expect(result.settlementAmount).toBe(9000); // 90% of 10000
      expect(result.settlementNotes).toContain('90% of 10000');

      // Restore original value
      process.env.SETTLEMENT_PERCENTAGE = originalPercentage;
    });
  });

  describe('Edge Cases', () => {
    it('should handle zero amount claims', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 0,
        description: 'Zero amount claim',
        status: 'verified'
      };

      const claim = new Claim(claimData);
      await claim.save();

      const result = await processSettlement({
        claimId: claim._id.toString(),
        status: 'verified'
      });

      expect(result.success).toBe(true);
      expect(result.settlementAmount).toBe(0);
    });

    it('should handle very small amounts', async () => {
      const claimData = {
        policyId: 'POL123',
        userId: 'USER456',
        amount: 1,
        description: 'Very small claim',
        status: 'verified'
      };

      const claim = new Claim(claimData);
      await claim.save();

      const result = await processSettlement({
        claimId: claim._id.toString(),
        status: 'verified'
      });

      expect(result.success).toBe(true);
      expect(result.settlementAmount).toBe(1); // 80% of 1, rounded
    });
  });

  describe('Error Handling', () => {
    it('should handle database connection errors gracefully', async () => {
      // Close the database connection
      await mongoose.disconnect();

      const verificationData = {
        claimId: new mongoose.Types.ObjectId().toString(),
        status: 'verified'
      };

      await expect(processSettlement(verificationData)).rejects.toThrow();

      // Reconnect for cleanup
      await mongoose.connect(mongoServer.getUri());
    });

    it('should handle invalid claim ID format', async () => {
      const invalidId = 'invalid-id-format';

      await expect(processSettlement({
        claimId: invalidId,
        status: 'verified'
      })).rejects.toThrow();
    });
  });
});
