from fastapi import FastAPI
from app.routes.orders import router


app = FastAPI(
    title="Kafka Order Processing API",
    description="Order processing system using FastAPI, Kafka and PostgreSQL",
    version="1.0.0"
)


app.include_router(router)


@app.get("/")
def health_check():
    return {
        "status": "API is running"
    }