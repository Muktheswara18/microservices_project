const mongoose = require('mongoose');

const claimSchema = new mongoose.Schema({
  policyId: {
    type: String,
    required: true,
    index: true
  },
  userId: {
    type: String,
    required: true,
    index: true
  },
  amount: {
    type: Number,
    required: true,
    min: 0
  },
  description: {
    type: String,
    required: true,
    maxlength: 1000
  },
  status: {
    type: String,
    enum: ['submitted', 'verified', 'manual_review', 'settled', 'rejected'],
    default: 'submitted',
    index: true
  },
  settlementAmount: {
    type: Number,
    default: 0,
    min: 0
  },
  verificationNotes: {
    type: String,
    maxlength: 500
  },
  settlementNotes: {
    type: String,
    maxlength: 500
  }
}, {
  timestamps: true
});

// Indexes for better query performance
claimSchema.index({ createdAt: -1 });
claimSchema.index({ policyId: 1, userId: 1 });

module.exports = mongoose.model('Claim', claimSchema);
