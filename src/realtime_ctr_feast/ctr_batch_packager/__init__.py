"""Module M6: CTR feature-batch packager with dynamic padding mask and batch-vs-single parity."""

from realtime_ctr_feast.ctr_batch_packager.contracts import (
    AssembledCtrBatch,
    CtrFeatureRow,
    PaddedSequenceTensor,
    ParityCheckSummary,
)
from realtime_ctr_feast.ctr_batch_packager.service import CtrBatchPackagerService
from realtime_ctr_feast.ctr_batch_packager.withdrawal_coordinator import (
    BatchPublicationReceipt,
    WithdrawalBatchCoordinator,
)

__all__ = [
    "AssembledCtrBatch",
    "BatchPublicationReceipt",
    "CtrBatchPackagerService",
    "CtrFeatureRow",
    "PaddedSequenceTensor",
    "ParityCheckSummary",
    "WithdrawalBatchCoordinator",
]
