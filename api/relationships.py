"""Relationship (foreign key) inference — one judgement for the Catalog, Robo Architect and Studio."""
from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException, Request

from api.graph_connection import apply_neo4j_override
from contracts.relationships import RelationshipInferenceRequest
from enrichment.relationships import BadRequest, InferenceUnavailable, infer_relationships
from integrations.data_fabric import DataFabricGatewayError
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
