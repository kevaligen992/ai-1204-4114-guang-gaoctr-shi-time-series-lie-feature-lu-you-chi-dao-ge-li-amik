"""Pure recalculation adjudication for advertiser withdrawal over hierarchical priors.

The engine decides the *scope* of recalculation when an advertiser is withdrawn:

* ``scoped`` (default): shared ancestor priors that still contain other advertisers'
  clicks are preserved verbatim so unrelated advertisers' cold-start results never
  drift. Only nodes whose clicks/impressions come solely from the withdrawn
  advertiser are retired (the hierarchy resolution then climbs past them).
* ``recompute``: every ancestor node backed by a per-advertiser contribution ledger
  is decremented by exactly the withdrawn advertiser's slice; nodes reduced to zero
  are retired. Nodes lacking a contribution ledger cannot be safely decremented and
  are preserved (treated as shared) rather than guessed at.

The engine never mutates inputs; it returns an adjudicated plan that the service
applies inside one SQLite WAL transaction.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Sequence

from realtime_ctr_feast.coldstart_prior_fill.contracts import (
    PriorContribution,
    PriorHierarchyNode,
    WithdrawalAffectedNode,
    WithdrawalScopePolicy,
)
from realtime_ctr_feast.core import WithdrawalError

# Hierarchy levels whose priors may aggregate clicks beyond a single advertiser.
# ad nodes belong to exactly one advertiser; campaign/advertiser/category/global
# are the "merged ancestor priors" referenced by the withdrawal requirements.
SHARED_ANCESTOR_LEVELS = ("campaign", "advertiser", "category", "global")
ACTION_RETIRE = "retire"
ACTION_RECALCULATE = "recalculate"
ACTION_PRESERVE = "preserve"


@dataclass(frozen=True)
class WithdrawalPlan:
    """Adjudicated, transaction-ready recalculation plan for one advertiser."""

    advertiser_id: str
    scope_policy: WithdrawalScopePolicy
    affected_nodes: tuple[WithdrawalAffectedNode, ...]
    retired_node_keys: tuple[str, ...]
    shared_preserved_node_keys: tuple[str, ...]
    revoked_impressions: int
    revoked_clicks: int

    def node_updates(self) -> tuple[PriorHierarchyNode, ...]:
        """Hierarchy nodes that must be persisted (retired flags or new counts)."""
        updates: list[PriorHierarchyNode] = []
        for change in self.affected_nodes:
            if change.action == ACTION_PRESERVE:
                continue
            updates.append(
                PriorHierarchyNode(
                    entity_level=change.entity_level,
                    entity_id=change.entity_id,
                    parent_level="",
                    parent_id="",
                    impressions=change.after_impressions,
                    clicks=change.after_clicks,
                    retired=(change.action == ACTION_RETIRE),
                )
            )
        return tuple(updates)


def node_key(entity_level: str, entity_id: str) -> str:
    return f"{entity_level}:{entity_id}"


def plan_advertiser_withdrawal(
    advertiser_id: str,
    hierarchy_nodes: Sequence[PriorHierarchyNode],
    contributions: Sequence[PriorContribution],
    scope_policy: WithdrawalScopePolicy = WithdrawalScopePolicy.SCOPED,
) -> WithdrawalPlan:
    """Adjudicate which hierarchy nodes are retired, recalculated, or preserved.

    ``contributions`` is the per-advertiser ledger backing aggregated nodes.
    A node is a *sole-contributor* node when its only ledger entry belongs to the
    withdrawn advertiser (or it is the advertiser's own ad/campaign subtree).
    """
    advertiser_id = str(advertiser_id).strip()
    if not advertiser_id:
        raise WithdrawalError("advertiser_id must be non-empty for withdrawal")
    if not isinstance(scope_policy, WithdrawalScopePolicy):
        raise WithdrawalError(f"Unsupported withdrawal scope policy: {scope_policy!r}")

    contrib_index: dict[tuple[str, str], dict[str, PriorContribution]] = {}
    for contrib in contributions:
        contrib_index.setdefault(
            (contrib.entity_level, contrib.entity_id), {}
        )[contrib.advertiser_id] = contrib

    affected: list[WithdrawalAffectedNode] = []
    retired_keys: list[str] = []
    preserved_keys: list[str] = []
    revoked_impr = 0
    revoked_clicks = 0
    touched_any = False

    for node in hierarchy_nodes:
        key = (node.entity_level, node.entity_id)
        node_contribs = contrib_index.get(key, {})
        own_slice = node_contribs.get(advertiser_id)
        is_advertiser_owned_ad = (
            node.entity_level == "ad" and own_slice is not None
        )

        if own_slice is None and not is_advertiser_owned_ad:
            # Nodes with no ledger entry for this advertiser cannot contain its
            # direct clicks; leave them untouched regardless of policy.
            continue

        touched_any = True
        slice_impr = int(own_slice.impressions) if own_slice is not None else node.impressions
        slice_clicks = int(own_slice.clicks) if own_slice is not None else node.clicks
        other_contribs = [
            c for adv_id, c in node_contribs.items() if adv_id != advertiser_id
        ]
        sole_contributor = len(other_contribs) == 0
        before_impr = int(node.impressions)
        before_clicks = int(node.clicks)

        if sole_contributor and scope_policy is WithdrawalScopePolicy.SCOPED:
            # Scoped policy: the prior is constituted solely by this advertiser.
            # Retiring it makes resolution climb to the next valid ancestor while
            # the historical counts remain on the row for audit; its clicks stop
            # feeding any new batch.
            action = ACTION_RETIRE
            after_impr, after_clicks = before_impr, before_clicks
            retired_keys.append(node_key(node.entity_level, node.entity_id))
            revoked_impr += before_impr
            revoked_clicks += before_clicks
        elif scope_policy is WithdrawalScopePolicy.SCOPED:
            # Shared ancestor: keep it intact to avoid drifting unrelated
            # advertisers' cold-start estimates (explicit system adjudication).
            action = ACTION_PRESERVE
            after_impr, after_clicks = before_impr, before_clicks
            preserved_keys.append(node_key(node.entity_level, node.entity_id))
        else:
            # Recompute policy (sole or shared): subtract exactly this advertiser's
            # ledger slice; a node drained to zero is retired.
            action = ACTION_RECALCULATE
            after_impr = max(0, before_impr - slice_impr)
            after_clicks = max(0, before_clicks - slice_clicks)
            revoked_impr += min(before_impr, slice_impr)
            revoked_clicks += min(before_clicks, slice_clicks)
            if after_impr <= 0:
                action = ACTION_RETIRE
                retired_keys.append(node_key(node.entity_level, node.entity_id))
            else:
                preserved_keys.append(node_key(node.entity_level, node.entity_id))

        affected.append(
            WithdrawalAffectedNode(
                entity_level=node.entity_level,
                entity_id=node.entity_id,
                action=action,
                policy=scope_policy.value,
                before_impressions=before_impr,
                before_clicks=before_clicks,
                after_impressions=after_impr,
                after_clicks=after_clicks,
                sole_contributor=sole_contributor,
            )
        )

    if not touched_any:
        raise WithdrawalError(
            f"No prior node or contribution ledger references advertiser "
            f"'{advertiser_id}'; nothing to withdraw"
        )

    return WithdrawalPlan(
        advertiser_id=advertiser_id,
        scope_policy=scope_policy,
        affected_nodes=tuple(affected),
        retired_node_keys=tuple(sorted(set(retired_keys))),
        shared_preserved_node_keys=tuple(sorted(set(preserved_keys))),
        revoked_impressions=revoked_impr,
        revoked_clicks=revoked_clicks,
    )


def assert_batch_free_of_withdrawn_advertiser(
    advertiser_id: str,
    batch_rows: Sequence[Mapping[str, object]],
    hierarchy_index: Mapping[tuple[str, str], PriorHierarchyNode],
) -> None:
    """Guard: a post-withdrawal batch must not carry the advertiser's direct clicks
    nor resolve through an ancestor prior constituted solely by it (a retired node).
    """
    tier_to_level = {
        "campaign_prior": ("campaign", "campaign_id"),
        "advertiser_prior": ("advertiser", "advertiser_id"),
        "category_prior": ("category", "category_id"),
        "global_prior": ("global", None),
    }
    violations: list[str] = []
    for row in batch_rows:
        row_adv = str(row.get("advertiser_id", ""))
        if row_adv == advertiser_id:
            violations.append(
                f"row {row.get('request_id', '?')} directly references withdrawn "
                f"advertiser {advertiser_id}"
            )
        ad_id = str(row.get("ad_id", ""))
        ad_node = hierarchy_index.get(("ad", ad_id))
        if ad_node is not None and ad_node.retired:
            violations.append(
                f"row {row.get('request_id', '?')} uses retired ad prior {ad_id} "
                f"solely constituted by withdrawn advertiser {advertiser_id}"
            )
        tier = str(row.get("fallback_tier", ""))
        mapping = tier_to_level.get(tier)
        if mapping is not None and mapping[1] is not None:
            level, id_field = mapping
            entity_id = str(row.get(id_field, ""))
            node = hierarchy_index.get((level, entity_id))
            if node is not None and node.retired:
                violations.append(
                    f"row {row.get('request_id', '?')} resolves through retired "
                    f"{tier} {entity_id} solely constituted by withdrawn advertiser "
                    f"{advertiser_id}"
                )
    if violations:
        raise WithdrawalError(
            "Post-withdrawal batch contamination detected: " + "; ".join(violations)
        )
