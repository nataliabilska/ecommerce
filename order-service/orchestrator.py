"""Koordynator sagi: decyduje o kolejnym kroku po każdej odpowiedzi usług."""


async def handle_reply(data: dict, publish_event, update_order_status):
    event_name = data.get("event_name")
    order_id = data.get("order_id")

    if event_name == "PaymentProcessed":
        await publish_event("PaymentProcessed", {
            "order_id": order_id,
            "product_id": data["product_id"],
            "quantity": data["quantity"],
        })
    elif event_name == "InventoryReserved":
        await update_order_status(order_id, "COMPLETED")
    elif event_name == "InventoryFailed":
        await publish_event("InventoryFailed", {"order_id": order_id})
    elif event_name == "PaymentRefunded":
        await update_order_status(order_id, "CANCELED")