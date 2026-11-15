"""Relationship (foreign key) inference — one judgement for the Catalog, Robo Architect and Studio."""
from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from api.graph_connection import apply_neo4j_override
from contracts.relationships import InferredRelationshipRef, RelationshipInferenceRequest
from enrichment import fk_store
from enrichment.relationships import BadRequest, InferenceUnavailable, infer_relationships
from graph.database import CatalogGraphDatabase
from integrations.data_fabric import DataFabricGatewayError
from shared.config.capabilities import current as current_capabilities
from shared.config.settings import CATALOG_SETTINGS

router = APIRouter(
    prefix=CATALOG_SETTINGS.api_prefix,
    dependencies=[Depends(apply_neo4j_override)],
)
logger = logging.getLogger(__name__)


@router.post("/schema/infer-relationships")
async def infer_relationships_endpoint(request: Request, body: RelationshipInferenceRequest):
    """Suggest relationships (foreign keys) from values and names, with evidence.

    Response (relinfer's result): ``relationships`` (measured, with confidence and evidence),
    ``unverified`` (not measurable, or left for a reviewer), ``rejected`` (with reason codes),
    ``junctions``, ``tables`` (per table: kind, view/archive/extension of, key candidates, ...),
    ``already`` (declared before, not suggested again), ``checks``, ``rounds``, ``notes``,
    ``options``, ``queries``, ``timing``, ``elapsed_ms``, ``source`` and, with ``persist``,
    ``persisted``. 400: bad options or request; 503: the chosen source is not configured or unreachable.
    """
    if not RelationshipInferenceRequest.names_ok(body.datasources):
        raise HTTPException(400, "datasources: names are identifiers ([A-Za-z_][A-Za-z0-9_-]*)")
    api_key = request.headers.get("OpenAI-Api-Key") or request.headers.get("X-API-Key") or ""
    try:
        return await infer_relationships(body.as_request(), api_key=api_key)
    except BadRequest as error:
        raise HTTPException(400, str(error)) from error
    except (InferenceUnavailable, DataFabricGatewayError) as error:
        logger.warning("[API] relationship inference unavailable | error_type=%s", type(error).__name__)
        raise HTTPException(503, str(error)) from error


@router.get("/schema/inferred-relationships")
async def inferred_relationships(datasource: str = Query(..., min_length=1, max_length=128,
                                                         pattern=r"^[A-Za-z_][A-Za-z0-9_-]*$")):
    """The datasource's foreign keys as they stand in the graph, in three lists:
    ``declared`` (DDL or user), ``inferred`` (relinfer; ``kind: accepted`` once a person accepted a review
    candidate) and ``review`` (candidates waiting for a person; dismissed ones are left out)."""
    client = CatalogGraphDatabase()
    try:
        fk = await fk_store.read(client, [datasource])
    finally:
        await client.close()
    return {"datasource": datasource, **fk}


def _accepted_by(request: Request) -> str:
    for name in ("x-user-name", "x-user-id"):
        value = (request.headers.get(name) or "").strip()
        if value:
            return value
    return ""


@router.post("/schema/inferred-relationships/accept")
async def accept_inferred_relationship(request: Request, body: InferredRelationshipRef):
    """A review candidate becomes an inferred FK (``status: accepted``). 404: no such candidate."""
    if not body.columns_aligned():
        raise HTTPException(400, "from_columns and to_columns must be non-empty and of the same length")
    client = CatalogGraphDatabase()
    try:
        accepted = await fk_store.accept(client, body.model_dump(), accepted_by=_accepted_by(request))
    finally:
        await client.close()
    if not accepted:
        raise HTTPException(404, "no such review candidate")
    return {"accepted": accepted}


@router.post("/schema/inferred-relationships/dismiss")
async def dismiss_inferred_relationship(body: InferredRelationshipRef):
    """A review candidate is set aside (kept as dismissed, so it is not proposed again). 404: no such candidate."""
    if not body.columns_aligned():
        raise HTTPException(400, "from_columns and to_columns must be non-empty and of the same length")
    client = CatalogGraphDatabase()
    try:
        dismissed = await fk_store.dismiss(client, body.model_dump())
    finally:
        await client.close()
    if not dismissed:
        raise HTTPException(404, "no such review candidate")
    return {"dismissed": dismissed}


@router.get("/system/capabilities")
async def capabilities():
    """What this deployment can do (DEPLOY_VARIANT, checked at start-up): graph engine, how sources are read."""
    return current_capabilities().as_dict()
