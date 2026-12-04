"""Hierarchical Beta-Binomial Empirical Bayes shrinkage and zero-positive safe CTR evaluation (TRAP-43)."""

from __future__ import annotations

import math
from typing import Mapping, Sequence

from realtime_ctr_feast.coldstart_prior_fill.contracts import (
    ColdStartFallbackResult,
    CtrCalibrationReport,
    FallbackTier,
    PriorHierarchyNode,
)
from realtime_ctr_feast.core import ColdStartPriorError


def beta_binomial_posterior_mean(
    impressions: int,
    clicks: int,
    prior_mean: float,
    prior_strength: float,
) -> tuple[float, float]:
    """Compute Empirical Bayes posterior CTR (clicks + m*p0) / (impressions + m).

    Returns (posterior_ctr, shrinkage_weight) where shrinkage_weight = m / (n + m)
    measures how strongly the estimate relies on the parent prior.
    """
    if not (0.0 < prior_mean < 1.0):
        raise ColdStartPriorError(f"prior_mean must lie in (0, 1), got {prior_mean}")
    if prior_strength <= 0.0:
        raise ColdStartPriorError(f"prior_strength must be > 0, got {prior_strength}")
    n = max(0, int(impressions))
    k = max(0, min(n, int(clicks))) if n > 0 else 0
    alpha = prior_mean * prior_strength
    denom = float(n) + float(prior_strength)
    posterior = (float(k) + alpha) / denom
    bounded = min(1.0 - 1e-9, max(1e-9, posterior))
    shrinkage_weight = float(prior_strength) / denom
    return bounded, shrinkage_weight


def resolve_hierarchical_prior(
    ad_id: str,
    campaign_id: str,
    advertiser_id: str,
    category_id: str,
    hierarchy_index: Mapping[tuple[str, str], PriorHierarchyNode],
    global_prior_ctr: float,
    global_prior_strength: float,
    level_prior_strength: float,
    coldstart_min_impressions: int = 15,
) -> tuple[float, FallbackTier, int, int]:
    """Traverse global -> category -> advertiser -> campaign -> ad hierarchy bottom-up.

    Each existing ancestor shrinks smoothly toward its parent so cold-start ads
    or zero-click advertisers inherit a calibrated, finite Bayesian prior.
    """
    current_prior = global_prior_ctr
    active_tier = FallbackTier.GLOBAL_PRIOR

    chain = (
        ("category", category_id, FallbackTier.CATEGORY_PRIOR, global_prior_strength),
        ("advertiser", advertiser_id, FallbackTier.ADVERTISER_PRIOR, level_prior_strength * 1.5),
        ("campaign", campaign_id, FallbackTier.CAMPAIGN_PRIOR, level_prior_strength),
    )

    for level, entity_id, tier, strength in chain:
        node = hierarchy_index.get((level, entity_id))
        # Retired nodes are withdrawn entities / ancestor priors built solely from them:
        # skip them so cold-start resolution climbs to the next still-valid ancestor.
        if node is not None and not node.retired and node.impressions > 0:
            current_prior, _ = beta_binomial_posterior_mean(
                impressions=node.impressions,
                clicks=node.clicks,
                prior_mean=current_prior,
                prior_strength=strength,
            )
            if node.impressions >= max(1, coldstart_min_impressions // 3):
                active_tier = tier

    ad_node = hierarchy_index.get(("ad", ad_id))
    if ad_node is not None and not ad_node.retired:
        ad_impr = ad_node.impressions
        ad_clicks = ad_node.clicks
    else:
        ad_impr = 0
        ad_clicks = 0
    return current_prior, active_tier, ad_impr, ad_clicks


def compute_coldstart_fallback(
    request_id: str,
    ad_id: str,
    campaign_id: str,
    advertiser_id: str,
    category_id: str,
    online_impressions: int,
    online_clicks: int,
    hierarchy_index: Mapping[tuple[str, str], PriorHierarchyNode],
    global_prior_ctr: float,
    global_prior_strength: float,
    prior_strength_m: float,
    coldstart_min_impressions: int = 15,
) -> ColdStartFallbackResult:
    """Fuse online sequence counts with hierarchical Bayesian priors and emit fallback flags (TRAP-43)."""
    parent_prior, parent_tier, stored_ad_impr, stored_ad_clicks = resolve_hierarchical_prior(
        ad_id=ad_id,
        campaign_id=campaign_id,
        advertiser_id=advertiser_id,
        category_id=category_id,
        hierarchy_index=hierarchy_index,
        global_prior_ctr=global_prior_ctr,
        global_prior_strength=global_prior_strength,
        level_prior_strength=prior_strength_m,
        coldstart_min_impressions=coldstart_min_impressions,
    )

    total_impr = max(0, int(online_impressions)) + stored_ad_impr
    raw_clicks = max(0, int(online_clicks)) + stored_ad_clicks
    effective_impr = max(total_impr, raw_clicks)
    effective_clicks = min(effective_impr, raw_clicks)

    smoothed_ctr, shrinkage_weight = beta_binomial_posterior_mean(
        impressions=effective_impr,
        clicks=effective_clicks,
        prior_mean=parent_prior,
        prior_strength=prior_strength_m,
    )

    is_coldstart = effective_impr < coldstart_min_impressions or effective_clicks == 0
    resolved_tier = parent_tier if is_coldstart else FallbackTier.AD_OBSERVED

    return ColdStartFallbackResult(
        request_id=request_id,
        ad_id=ad_id,
        observed_impressions=effective_impr,
        observed_clicks=effective_clicks,
        smoothed_ctr=smoothed_ctr,
        prior_ctr=parent_prior,
        prior_strength=prior_strength_m,
        shrinkage_weight=shrinkage_weight,
        fallback_tier=resolved_tier,
        used_fallback=is_coldstart,
        zero_click_safe=(effective_clicks == 0 and math.isfinite(smoothed_ctr)),
    )


def evaluate_ctr_calibration_safe(
    predicted_ctrs: Sequence[float],
    labels: Sequence[int],
    eps: float = 1e-7,
) -> CtrCalibrationReport:
    """Evaluate CTR calibration & logloss safely under empty or zero-positive slices (TRAP-43).

    When a slice contains zero samples or zero positive clicks (sum(labels) == 0),
    calibration_ratio (predicted / empirical) would otherwise divide by zero;
    this function returns calibration_ratio=None and a structured degraded_reason
    while still reporting finite predicted_mean_ctr and binary logloss.
    """
    if len(predicted_ctrs) != len(labels):
        raise ColdStartPriorError(
            f"Length mismatch: predicted_ctrs({len(predicted_ctrs)}) != labels({len(labels)})"
        )
    n = len(labels)
    if n == 0:
        return CtrCalibrationReport(
            sample_count=0,
            positive_count=0,
            predicted_mean_ctr=0.0,
            empirical_ctr=None,
            calibration_ratio=None,
            logloss=None,
            degraded_reason="empty_evaluation_slice",
        )

    clipped_preds: list[float] = []
    pos = 0
    loss_sum = 0.0
    for pred, y_raw in zip(predicted_ctrs, labels):
        p = float(pred)
        if not math.isfinite(p):
            p = eps
        p = min(1.0 - eps, max(eps, p))
        y = 1 if int(y_raw) > 0 else 0
        clipped_preds.append(p)
        pos += y
        loss_sum += -(y * math.log(p) + (1 - y) * math.log(1.0 - p))

    mean_pred = sum(clipped_preds) / float(n)
    emp_ctr = float(pos) / float(n)
    logloss = loss_sum / float(n)

    if pos == 0:
        return CtrCalibrationReport(
            sample_count=n,
            positive_count=0,
            predicted_mean_ctr=mean_pred,
            empirical_ctr=0.0,
            calibration_ratio=None,
            logloss=logloss,
            degraded_reason="zero_positive_clicks_in_slice",
        )

    return CtrCalibrationReport(
        sample_count=n,
        positive_count=pos,
        predicted_mean_ctr=mean_pred,
        empirical_ctr=emp_ctr,
        calibration_ratio=mean_pred / emp_ctr,
        logloss=logloss,
        degraded_reason=None,
    )
