from app.models.backlink import BacklinkRecord
from app.models.backlink_observation import BacklinkObservation
from app.models.backlink_source import BacklinkSource
from app.models.base import Base
from app.models.manual_candidate import ManualBacklinkCandidate
from app.models.pending_seed import PendingSeedVerification
from app.models.business import Business
from app.models.competitor import BusinessCompetitor, BusinessGapRow, BusinessGapSnapshot, CompetitorBacklink, CompetitorBacklinkObservation, CompetitorDomain, CompetitorReferringDomain, CompetitorSyncHistory
from app.models.pipeline import (BacklinkVerification, BusinessProfile, BusinessSearchQuery, CrawlAttempt, CrawlQueue,
                                 DiscoveredPage, DiscoveredPageSource, DiscoveryBatch, PipelineRun, PipelineState,
                                 BusinessTargetDomain, DomainThrottle, RobotsPolicyCache)
from app.models.scheduler import BusinessSchedule, ExecutionTurn, ScheduleBlock, ScheduleSlot, SchedulerEvent, SlotAssignment
from app.models.referring_domain import ReferringDomain
from app.models.sync_history import SyncHistory

__all__ = ["Base", "ManualBacklinkCandidate", "PendingSeedVerification", "BusinessGapRow", "BusinessGapSnapshot", "Business", "BacklinkRecord", "BacklinkSource", "BacklinkObservation", "ReferringDomain", "SyncHistory",
           "BusinessProfile", "BusinessSearchQuery", "DiscoveredPage", "DiscoveredPageSource", "CrawlQueue", "CrawlAttempt",
           "BacklinkVerification", "PipelineRun", "DiscoveryBatch", "PipelineState", "BusinessTargetDomain", "DomainThrottle", "RobotsPolicyCache",
           "CompetitorDomain", "BusinessCompetitor", "CompetitorBacklink", "CompetitorSyncHistory", "CompetitorReferringDomain", "CompetitorBacklinkObservation"]

from app.models import gap_ddl  # noqa: E402,F401  (installs the gap-invalidation triggers with create_all)
