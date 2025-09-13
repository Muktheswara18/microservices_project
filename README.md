# Insurance Claim Processing Platform

A complete microservices-based backend system for processing insurance claims using Node.js, MongoDB, Kafka, and Redis.

## 🏗️ Architecture

This platform consists of three microservices that work together to process insurance claims:

1. **Claims Service** - Handles claim submission and retrieval
2. **Verification Service** - Processes claim verification logic
3. **Settlement Service** - Calculates and processes claim settlements

### System Flow

```
[Client] → [Claims Service] → [Kafka] → [Verification Service] → [Kafka] → [Settlement Service]
    ↓              ↓                           ↓                           ↓
[Redis Cache]  [MongoDB]                  [MongoDB]                  [MongoDB]
```

## 🚀 Features

- **RESTful API** for claim submission and retrieval
- **Event-driven architecture** using Apache Kafka
- **Redis caching** for fast claim lookups
- **MongoDB** for persistent data storage
- **Docker containerization** for easy deployment
- **Kubernetes manifests** for orchestration
- **CI/CD pipeline** with GitHub Actions
- **Comprehensive testing** with Jest
- **Health checks** and monitoring

## 📋 Prerequisites

- Node.js 18+
- Docker and Docker Compose
- Kubernetes cluster (for K8s deployment)
- Git

## 🛠️ Quick Start

### 1. Clone the Repository

```bash
git clone <repository-url>
cd insurance-claim-platform
```

### 2. Start with Docker Compose

```bash
# Start all services
docker-compose up -d

# Check service status
docker-compose ps

# View logs
docker-compose logs -f claims-service
```

### 3. Test the API

```bash
# Submit a new claim
curl -X POST http://localhost:3001/claims \
  -H "Content-Type: application/json" \
  -d '{
    "policyId": "POL123",
    "userId": "USER456",
    "amount": 25000,
    "description": "Car accident claim"
  }'

# Get claim details
curl http://localhost:3001/claims/{claim-id}

# Check service health
curl http://localhost:3001/health
curl http://localhost:3002/health
curl http://localhost:3003/health
```

## 🏢 Service Details

### Claims Service (Port 3001)

**Endpoints:**
- `POST /claims` - Submit a new claim
- `GET /claims/:id` - Get claim details (with Redis caching)
- `GET /claims` - List all claims with pagination and filtering
- `GET /health` - Health check

**Features:**
- Input validation using Joi
- Redis caching (5-minute TTL)
- Kafka event publishing
- Comprehensive error handling

### Verification Service (Port 3002)

**Business Logic:**
- Auto-verifies claims ≤ $50,000
- Marks claims > $50,000 for manual review
- Publishes verification results to Kafka

**Configuration:**
- `MAX_AUTO_VERIFY_AMOUNT` - Auto-verification threshold (default: 50000)

### Settlement Service (Port 3003)

**Business Logic:**
- Calculates 80% settlement for verified claims
- Sets 0% settlement for manual review claims
- Publishes settlement results to Kafka

**Configuration:**
- `SETTLEMENT_PERCENTAGE` - Settlement percentage (default: 0.8)

## 🐳 Docker Deployment

### Build and Run Individual Services

```bash
# Build claims service
cd claims-service
docker build -t claims-service .

# Run with environment variables
docker run -p 3001:3001 \
  -e MONGODB_URI=mongodb://host.docker.internal:27017/insurance_claims \
  -e REDIS_HOST=host.docker.internal \
  -e KAFKA_BROKERS=host.docker.internal:9092 \
  claims-service
```

### Docker Compose Services

The `docker-compose.yml` includes:
- **Zookeeper** - Kafka coordination
- **Kafka** - Message broker
- **MongoDB** - Database
- **Redis** - Caching layer
- **Claims Service** - API service
- **Verification Service** - Processing service
- **Settlement Service** - Settlement service
- **Kafka UI** - Web interface for Kafka monitoring

## ☸️ Kubernetes Deployment

### Prerequisites

- Kubernetes cluster (local: minikube, kind, or cloud provider)
- kubectl configured

### Deploy to Kubernetes

```bash
# Deploy all services
kubectl apply -f k8s/

# Check deployment status
kubectl get pods
kubectl get services

# Port forward for testing
kubectl port-forward service/claims-service 3001:3001
kubectl port-forward service/verification-service 3002:3002
kubectl port-forward service/settlement-service 3003:3003
```

### Kubernetes Manifests

- `claims-deployment.yaml` & `claims-service.yaml`
- `verification-deployment.yaml` & `verification-service.yaml`
- `settlement-deployment.yaml` & `settlement-service.yaml`
- `kafka-deployment.yaml` - Kafka and Zookeeper
- `redis-deployment.yaml` - Redis cache
- `mongo-deployment.yaml` - MongoDB database

## 🧪 Testing

### Run Tests

```bash
# Test all services
cd claims-service && npm test
cd verification-service && npm test
cd settlement-service && npm test

# Run tests with coverage
npm run test:coverage
```

### Test Coverage

Each service includes comprehensive Jest tests covering:
- API endpoints
- Business logic
- Error handling
- Kafka message processing
- Database operations

## 🔄 CI/CD Pipeline

The GitHub Actions workflow (`.github/workflows/ci-cd.yml`) includes:

1. **Testing** - Run tests for all services
2. **Building** - Build Docker images
3. **Security Scanning** - Trivy vulnerability scanning
4. **Deployment** - Deploy to staging/production
5. **Smoke Tests** - Post-deployment health checks
6. **Notifications** - Slack notifications

### Required Secrets

Configure these secrets in your GitHub repository:

- `KUBE_CONFIG_STAGING` - Kubernetes config for staging
- `KUBE_CONFIG_PRODUCTION` - Kubernetes config for production
- `SLACK_WEBHOOK` - Slack webhook for notifications

## 📊 Monitoring and Observability

### Health Checks

All services expose health check endpoints:
- `GET /health` - Service health status

### Kafka Monitoring

Access Kafka UI at `http://localhost:8080` to monitor:
- Topics and partitions
- Message flow
- Consumer groups
- Broker status

### Logging

Services include structured logging for:
- Request/response logging
- Kafka message processing
- Database operations
- Error tracking

## 🔧 Configuration

### Environment Variables

#### Claims Service
```env
PORT=3001
MONGODB_URI=mongodb://mongo:27017/insurance_claims
REDIS_HOST=redis
REDIS_PORT=6379
KAFKA_BROKERS=kafka:9092
KAFKA_CLIENT_ID=claims-service
KAFKA_GROUP_ID=claims-service-group
```

#### Verification Service
```env
PORT=3002
MONGODB_URI=mongodb://mongo:27017/insurance_claims
KAFKA_BROKERS=kafka:9092
KAFKA_CLIENT_ID=verification-service
KAFKA_GROUP_ID=verification-service-group
MAX_AUTO_VERIFY_AMOUNT=50000
```

#### Settlement Service
```env
PORT=3003
MONGODB_URI=mongodb://mongo:27017/insurance_claims
KAFKA_BROKERS=kafka:9092
KAFKA_CLIENT_ID=settlement-service
KAFKA_GROUP_ID=settlement-service-group
SETTLEMENT_PERCENTAGE=0.8
```

## 🚨 Troubleshooting

### Common Issues

1. **Kafka Connection Issues**
   ```bash
   # Check Kafka status
   docker-compose logs kafka
   
   # Verify topics
   docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list
   ```

2. **MongoDB Connection Issues**
   ```bash
   # Check MongoDB logs
   docker-compose logs mongo
   
   # Connect to MongoDB
   docker exec -it mongo mongosh
   ```

3. **Redis Connection Issues**
   ```bash
   # Check Redis status
   docker-compose logs redis
   
   # Test Redis connection
   docker exec -it redis redis-cli ping
   ```

### Service Dependencies

Services start in this order:
1. Infrastructure (Zookeeper, Kafka, MongoDB, Redis)
2. Claims Service
3. Verification Service
4. Settlement Service

## 📈 Performance Considerations

- **Redis Caching** - 5-minute TTL for claim lookups
- **Database Indexing** - Optimized MongoDB indexes
- **Connection Pooling** - Efficient database connections
- **Resource Limits** - Kubernetes resource constraints
- **Horizontal Scaling** - Multiple replicas for high availability

## 🔒 Security

- **Input Validation** - Joi schema validation
- **Helmet.js** - Security headers
- **Non-root Containers** - Docker security best practices
- **Environment Variables** - Secure configuration management
- **Vulnerability Scanning** - Automated security checks

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## 📄 License

This project is licensed under the MIT License.

## 🆘 Support

For support and questions:
- Create an issue in the repository
- Check the troubleshooting section
- Review the logs for error details

---

**Happy Claim Processing! 🎉**
