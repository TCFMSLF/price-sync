from collections.abc import Iterator
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from erp_sim.api_schemas import OutboxEventOut, PriceChangeRequest, PriceChangeResponse, ProductOut
from erp_sim.db import SessionLocal, init_db
from erp_sim.models import OutboxEvent, Product
from erp_sim.service import (
    PriceUnchangedError,
    PriceVersionConflictError,
    ProductNotFoundError,
    change_price,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(title="ERP Sim", version="0.1.0", lifespan=lifespan)


def get_session() -> Iterator[Session]:
    with SessionLocal() as session:
        yield session


SessionDep = Annotated[Session, Depends(get_session)]


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/products", response_model=list[ProductOut])
def list_products(session: SessionDep) -> list[ProductOut]:
    products = session.scalars(select(Product).order_by(Product.id)).all()
    return [ProductOut.from_model(product) for product in products]


@app.get("/outbox", response_model=list[OutboxEventOut])
def list_outbox(
    session: SessionDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 20,
) -> list[OutboxEventOut]:
    events = session.scalars(
        select(OutboxEvent)
        .order_by(OutboxEvent.created_at.desc(), OutboxEvent.id.desc())
        .limit(limit)
    ).all()
    return [OutboxEventOut.from_model(event) for event in events]


@app.patch("/products/{product_id}/price", response_model=PriceChangeResponse)
def update_price(
    product_id: str,
    request: PriceChangeRequest,
    session: SessionDep,
    correlation_id: Annotated[UUID | None, Header(alias="X-Correlation-ID")] = None,
) -> PriceChangeResponse:
    try:
        result = change_price(
            session=session,
            product_id=product_id,
            new_price=request.newPrice,
            expected_version=request.expectedPriceVersion,
            correlation_id=correlation_id or uuid4(),
        )
    except ProductNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Товар не найден",
        ) from None
    except PriceVersionConflictError as error:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "message": "Версия цены не совпадает",
                "currentPriceVersion": error.current_version,
            },
        ) from error
    except PriceUnchangedError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Новая цена совпадает с текущей",
        ) from None

    return PriceChangeResponse(
        productId=result.product_id,
        oldPrice=format(result.old_price, ".2f"),
        newPrice=format(result.new_price, ".2f"),
        currency=result.currency,
        priceVersion=result.price_version,
        eventId=result.event_id,
    )
