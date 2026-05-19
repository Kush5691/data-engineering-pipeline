## To Deploy

```bash
# 1. Navigate to project
cd "/Users/ash/Desktop/backend assignment"

# 2. Start services
docker-compose up --build

# 3. Monitor logs (new terminal)
docker-compose logs -f

# 4. Verify setup (new terminal)
curl http://localhost:8000/health          # API health
curl http://localhost:8000/v1/market-data  # Market data

# 5. Check database
docker exec -it market_data_db psql -U dataeng -d market_data -c "SELECT COUNT(*) FROM market_data;"
```

## Deployment procedure 
All components are production-ready and containerized. Execute `docker-compose up --build` to start the full pipeline.

See README.md for detailed documentation, architectural decisions, and production scaling strategies.
