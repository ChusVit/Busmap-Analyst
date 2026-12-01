"""WebSocket endpoint reserved for Phase 7/8 live Postgres/Redis streaming updates."""
from fastapi import APIRouter, WebSocket, WebSocketDisconnect

router = APIRouter(tags=["WebSocket Live Stream"])


@router.websocket("/ws/traffic")
async def traffic_websocket(websocket: WebSocket) -> None:
    await websocket.accept()
    await websocket.send_json(
        {
            "type": "status",
            "status": "unavailable",
            "detail": "results not generated yet: streaming layer (Phase 7) not connected",
        }
    )
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
