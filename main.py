import asyncio
import os
import random
import time
from typing import List

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field


class ServiceItem(BaseModel):
    transport_service_id: int = Field(..., ge=1)


class ProcessRequest(BaseModel):
    request_id: int = Field(..., ge=1)
    callback_base_url: str | None = None
    token: str | None = None
    services: List[ServiceItem] = Field(default_factory=list)


app = FastAPI(title="RIP Lab8 Async Service", version="1.0")


@app.get("/health")
async def health():
    return {"status": "ok"}


async def _post_result(callback_base_url: str, token: str, request_id: int, transport_service_id: int, result: str) -> None:
    url = callback_base_url.rstrip("/") + f"/api/v1/internal/logistic-requests/{request_id}/services/{transport_service_id}/result"
    headers = {"X-Async-Token": token, "Content-Type": "application/json"}
    payload = {"result": result}

    timeout = float(os.getenv("ASYNC_HTTP_TIMEOUT", "5"))
    async with httpx.AsyncClient(timeout=timeout) as client:
        r = await client.post(url, headers=headers, json=payload)
        if r.status_code < 200 or r.status_code >= 300:
            raise HTTPException(status_code=502, detail=f"callback failed: {r.status_code} {r.text}")


async def _delayed_job(req: ProcessRequest, transport_service_id: int) -> None:
    delay = random.randint(5, 10)
    await asyncio.sleep(delay)

    # Результат предметной области: успех/неуспех (НО записывается всегда)
    ok = random.random() >= 0.5
    stamp = int(time.time())
    result = f"{'SUCCESS' if ok else 'FAILED'} (delay={delay}s, ts={stamp})"

    callback_base_url = req.callback_base_url or os.getenv("CALLBACK_BASE_URL", "")
    token = req.token or os.getenv("ASYNC_TOKEN", "")
    if not callback_base_url or not token:
        # Нечем авторизоваться/некуда слать callback — просто завершаем задачу.
        return

    await _post_result(callback_base_url, token, req.request_id, transport_service_id, result)


@app.post("/process")
async def process(req: ProcessRequest):
    if not req.services:
        raise HTTPException(status_code=400, detail="services must be non-empty")

    # Поддержка двух режимов:
    # - режим "от основного сервиса": callback_base_url + token приходят в payload
    # - режим "из UI/Insomnia": callback_base_url/token берём из ENV (CALLBACK_BASE_URL/ASYNC_TOKEN)
    if not (req.callback_base_url or os.getenv("CALLBACK_BASE_URL")):
        raise HTTPException(status_code=400, detail="callback_base_url is required (or set CALLBACK_BASE_URL env)")
    if not (req.token or os.getenv("ASYNC_TOKEN")):
        raise HTTPException(status_code=400, detail="token is required (or set ASYNC_TOKEN env)")

    # Запускаем "параллельно", чтобы результаты приходили постепенно (short polling видно в списке).
    for s in req.services:
        asyncio.create_task(_delayed_job(req, s.transport_service_id))

    return {"status": "accepted", "request_id": req.request_id, "services": len(req.services)}


