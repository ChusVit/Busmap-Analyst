from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app.services.replay_manager import replay_manager

router = APIRouter(tags=["WebSocket Live Stream"])


@router.websocket("/ws/traffic")
async def traffic_websocket(websocket: WebSocket) -> None:
    await replay_manager.register_ws(websocket)
    try:
        while True:
            # Keep connection alive; clients may optionally send ping messages
            await websocket.receive_text()
    except WebSocketDisconnect:
        replay_manager.unregister_ws(websocket)
    except Exception:
        replay_manager.unregister_ws(websocket)
