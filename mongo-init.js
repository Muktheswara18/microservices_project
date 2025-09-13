// MongoDB initialization script
db = db.getSiblingDB('insurance_claims');

// Create collections
db.createCollection('claims');

// Create indexes for better performance
db.claims.createIndex({ "policyId": 1 });
db.claims.createIndex({ "userId": 1 });
db.claims.createIndex({ "status": 1 });
db.claims.createIndex({ "createdAt": -1 });
db.claims.createIndex({ "policyId": 1, "userId": 1 });

// Create a user for the application
db.createUser({
  user: "app_user",
  pwd: "app_password",
  roles: [
    {
      role: "readWrite",
      db: "insurance_claims"
    }
  ]
});

print("MongoDB initialization completed");
