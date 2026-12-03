from pydantic import BaseModel, Field

from app.schemas.business import BusinessOut


class OnboardRequest(BaseModel):
    url: str = Field(min_length=1, max_length=2048, examples=["https://codigix.co"])


class ProviderSyncStats(BaseModel):
    provider: str
    status: str  # success | failed | skipped
    records_received: int = 0
    records_inserted: int = 0
    records_existing: int = 0
    observations_recorded: int = 0
    error_code: str | None = None
    error_message: str | None = None
    detail: str | None = None  # e.g. why a provider was skipped


class SyncSummary(BaseModel):
    sync_type: str
    status: str  # success | partial | failed
    duration_ms: int
    records_received: int
    records_inserted: int
    records_existing: int
    observations_recorded: int
    failed_providers: int
    providers: list[ProviderSyncStats]


class OnboardResponse(BaseModel):
    # onboarded | refreshed | partial | failed | already_exists | retry_scheduled | in_progress
    status: str
    served_from: str  # providers | database
    message: str
    business: BusinessOut
    backlink_count: int
    referring_domain_count: int
    sync: SyncSummary | None = None
