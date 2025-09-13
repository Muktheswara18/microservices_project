const redis = require('redis');

class RedisCache {
  constructor() {
    this.client = null;
  }

  async connect() {
    try {
      this.client = redis.createClient({
        host: process.env.REDIS_HOST,
        port: process.env.REDIS_PORT,
        password: process.env.REDIS_PASSWORD || undefined,
        retry_strategy: (options) => {
          if (options.error && options.error.code === 'ECONNREFUSED') {
            return new Error('The server refused the connection');
          }
          if (options.total_retry_time > 1000 * 60 * 60) {
            return new Error('Retry time exhausted');
          }
          if (options.attempt > 10) {
            return undefined;
          }
          return Math.min(options.attempt * 100, 3000);
        }
      });

      this.client.on('error', (err) => {
        console.error('Redis Client Error:', err);
      });

      this.client.on('connect', () => {
        console.log('Connected to Redis');
      });

      await this.client.connect();
    } catch (error) {
      console.error('Redis connection error:', error);
      // Continue without Redis if connection fails
    }
  }

  async get(key) {
    if (!this.client) return null;
    try {
      const value = await this.client.get(key);
      return value ? JSON.parse(value) : null;
    } catch (error) {
      console.error('Redis GET error:', error);
      return null;
    }
  }

  async set(key, value, ttlSeconds = 300) {
    if (!this.client) return false;
    try {
      await this.client.setEx(key, ttlSeconds, JSON.stringify(value));
      return true;
    } catch (error) {
      console.error('Redis SET error:', error);
      return false;
    }
  }

  async del(key) {
    if (!this.client) return false;
    try {
      await this.client.del(key);
      return true;
    } catch (error) {
      console.error('Redis DEL error:', error);
      return false;
    }
  }

  async disconnect() {
    if (this.client) {
      await this.client.quit();
    }
  }
}

// Cache middleware for Express
const cacheMiddleware = (cache) => {
  return async (req, res, next) => {
    const key = `claim:${req.params.id}`;
    
    try {
      const cached = await cache.get(key);
      if (cached) {
        console.log('Cache hit for key:', key);
        return res.json(cached);
      }
    } catch (error) {
      console.error('Cache middleware error:', error);
    }
    
    // Store original res.json to intercept response
    const originalJson = res.json;
    res.json = function(data) {
      // Cache the response asynchronously
      cache.set(key, data, 300).catch(err => 
        console.error('Failed to cache response:', err)
      );
      return originalJson.call(this, data);
    };
    
    next();
  };
};

module.exports = { RedisCache, cacheMiddleware };
