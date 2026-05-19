import random
import json
from datetime import datetime, timedelta
from fastapi import FastAPI, Response
from pydantic import BaseModel
import uvicorn

app = FastAPI(title="Market Data API", version="1.0.0")

class MarketData(BaseModel):
    instrument_id: str
    price: float
    volume: float
    timestamp: str


INSTRUMENTS = ["AAPL", "BTC-USD", "GOOGL", "MSFT", "TSLA", "ETH-USD"]
FAULT_INJECTION_RATE = 0.05  # 5% of requests


def generate_market_data() -> list[dict]:
    """Generate synthetic market data for multiple instruments."""
    data = []
    current_time = datetime.utcnow()
    
    for instrument in INSTRUMENTS:
        base_price = random.uniform(50, 500) if instrument != "BTC-USD" else random.uniform(40000, 60000)
        price = base_price + random.uniform(-5, 5)
        volume = random.uniform(1000, 100000)
        
        data.append({
            "instrument_id": instrument,
            "price": round(price, 2),
            "volume": round(volume, 2),
            "timestamp": current_time.isoformat() + "Z"
        })
    
    return data


@app.get("/v1/market-data", response_model=list[MarketData])
async def get_market_data(response: Response):
    """
    Endpoint to fetch synthetic market data.
    Implements 5% fault injection for chaos testing.
    """
    if random.random() < FAULT_INJECTION_RATE:
        error_type = random.choice(["500", "malformed"])
        
        if error_type == "500":
            response.status_code = 500
            return {"error": "Internal Server Error"}
        
        else:
            data = generate_market_data()
            data[0]["price"] = "INVALID_PRICE"  
            return data
    
    # Normal operation
    data = generate_market_data()
    return data


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    return {"status": "healthy", "timestamp": datetime.utcnow().isoformat()}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
