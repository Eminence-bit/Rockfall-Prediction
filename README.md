# Rockfall Prediction System

An AI-based solution for predicting potential rockfall incidents in open-pit mines through real-time analysis of multi-source data inputs.

## Project Structure

```
├── src/                          # Backend source code
│   ├── api/                      # API endpoints and schemas
│   ├── models/                   # Data models and core structures
│   └── services/                 # Business logic services
├── frontend/                     # React frontend application
│   └── src/
│       ├── components/           # React components
│       └── pages/               # Application pages
├── config/                       # Configuration files
├── init-scripts/                # Database initialization scripts
├── data/                        # Data storage directories
│   ├── dem/                     # Digital Elevation Models
│   └── imagery/                 # Drone imagery
├── models/                      # ML model storage
├── docker-compose.yml           # Docker services configuration
├── Dockerfile.api              # Backend API container
└── requirements.txt            # Python dependencies
```

## Quick Start

1. **Clone and setup environment:**
   ```bash
   cp .env.example .env
   # Edit .env with your configuration
   ```

2. **Start services with Docker:**
   ```bash
   docker-compose up -d
   ```

3. **Install frontend dependencies:**
   ```bash
   cd frontend
   npm install
   ```

4. **Access the application:**
   - Frontend: http://localhost:3000
   - API: http://localhost:8000
   - API Docs: http