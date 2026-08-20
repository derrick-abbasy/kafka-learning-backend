from fastapi import APIRouter
from app.kafka.producer import publish_order


router = APIRouter()


@router.post("/orders")
def create_order(order: dict):

    publish_order(order)

    return {
        "message": "Order sent to Kafka",
        "order": order
    }