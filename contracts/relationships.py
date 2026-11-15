"""Relationship (foreign key) inference request — POST /robo/schema/infer-relationships."""

import re
from typing import Annotated, Any, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

_NAME = r"^[A-Za-z_][A-Za-z0-9_-]*$"


class RelationshipInferenceRequest(BaseModel):
    """`options` are relinfer.DEFAULT_OPTIONS' keys (min_ratio, min_matched, max_checks, low_card_max,
    value_only_min_distinct, top_parents, include_audit); an unknown key or a wrong value is a 400."""

    model_config = ConfigDict(populate_by_name=True, extra="forbid")

    source: Optional[Literal["fabric", "sql"]] = Field(
        None, description="fabric: Ontological fabric over Bolt; sql: Catalog tables + robo-data-fabric SQL. "
                          "Default: fabric when ONTOLOGICAL_FABRIC_URI is set, else sql.")
    datasources: List[str] = Field(default_factory=list, max_length=64,
                                   description="fabric: engine datasources (empty: all); sql: required")
    schema_name: Annotated[Optional[str], Field(alias="schema", max_length=128, description="sql: only this schema")] = None
    graph: Optional[str] = Field(None, max_length=128,
                                 description="fabric: the virtual graph whose declared relationships are not suggested again")
    sample: Optional[int] = Field(None, ge=1, le=10_000, description="rows per table for column stats (sql: at most 1000)")
    overlap_sample: Optional[int] = Field(None, ge=1, le=1000, description="distinct child values per overlap check")
    dialect: Optional[str] = Field(None, max_length=32, description="sql: postgres (default), mysql, mssql, oracle, sqlite")
    options: Optional[Any] = None
    llm: bool = Field(False, description="let the Catalog's LLM choose among verified parents of an unnamed column")
    persist: bool = Field(False, description="store accepted relationships as Catalog FK edges ('inferred') and "
                                            "review entries as FK_CANDIDATE edges between the Analyzer's tables")

    def as_request(self) -> dict:
        body = self.model_dump(by_alias=True, exclude_none=True)
        if self.options is not None:
            body["options"] = self.options
        return body

    @classmethod
    def names_ok(cls, names: List[str]) -> bool:
        return all(isinstance(n, str) and re.fullmatch(_NAME, n) for n in names)


class InferredRelationshipRef(BaseModel):
    """One review candidate (or inferred FK) by its ends: POST /schema/inferred-relationships/{accept,dismiss}."""

    model_config = ConfigDict(extra="forbid")

    datasource: str = Field(..., min_length=1, max_length=128, pattern=_NAME)
    from_schema: Optional[str] = Field(None, max_length=128)
    from_table: str = Field(..., min_length=1, max_length=256)
    from_columns: List[str] = Field(..., min_length=1, max_length=3)
    to_schema: Optional[str] = Field(None, max_length=128)
    to_table: str = Field(..., min_length=1, max_length=256)
    to_columns: List[str] = Field(..., min_length=1, max_length=3)

    def columns_aligned(self) -> bool:
        return len(self.from_columns) == len(self.to_columns) and all(
            isinstance(c, str) and c.strip() for c in [*self.from_columns, *self.to_columns])
