"""Real-time intelligence metrics and alerts."""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from math import log1p
from statistics import mean, pvariance

from book_recs.events import Interaction


@dataclass(frozen=True)
class ItemMetric:
    item_id: int
    avg_rating: float
    interaction_count: int
    rating_variance: float
    trending_score: float


@dataclass(frozen=True)
class Alert:
    alert_type: str
    message: str
    severity: str
    entity_id: int
    metric_value: float


def compute_trending_score(
    avg_rating: float,
    interaction_count: int,
    rating_variance: float = 0.0,
) -> float:
    """Score hot books by blending volume, satisfaction, and rating movement."""

    if interaction_count <= 0:
        return 0.0
    rating_component = max(0.0, min(avg_rating, 5.0)) / 5.0
    volume_component = log1p(interaction_count)
    variance_component = 1.0 + min(max(rating_variance, 0.0), 2.5) / 5.0
    return round(rating_component * volume_component * variance_component, 4)


def aggregate_item_metrics(events: list[Interaction]) -> list[ItemMetric]:
    ratings_by_item: dict[int, list[float]] = defaultdict(list)
    for event in events:
        ratings_by_item[event.item_id].append(event.rating)

    metrics = []
    for item_id, ratings in ratings_by_item.items():
        avg_rating = mean(ratings)
        variance = pvariance(ratings) if len(ratings) > 1 else 0.0
        metrics.append(
            ItemMetric(
                item_id=item_id,
                avg_rating=round(avg_rating, 4),
                interaction_count=len(ratings),
                rating_variance=round(variance, 4),
                trending_score=compute_trending_score(avg_rating, len(ratings), variance),
            )
        )
    return sorted(metrics, key=lambda metric: metric.trending_score, reverse=True)


def aggregate_user_activity(events: list[Interaction]) -> dict[int, int]:
    return dict(Counter(event.user_id for event in events))


def detect_item_alerts(
    metrics: list[ItemMetric],
    rating_threshold: float = 4.5,
    min_interactions: int = 3,
    trend_threshold: float = 1.7,
) -> list[Alert]:
    alerts = []
    for metric in metrics:
        if metric.avg_rating >= rating_threshold and metric.interaction_count >= min_interactions:
            alerts.append(
                Alert(
                    alert_type="ITEM_RATING_SPIKE",
                    message=f"Item {metric.item_id} average rating is {metric.avg_rating:.2f}",
                    severity="high",
                    entity_id=metric.item_id,
                    metric_value=metric.avg_rating,
                )
            )
        if metric.trending_score >= trend_threshold and metric.interaction_count >= min_interactions:
            alerts.append(
                Alert(
                    alert_type="ITEM_TRENDING",
                    message=f"Item {metric.item_id} trending score is {metric.trending_score:.2f}",
                    severity="medium",
                    entity_id=metric.item_id,
                    metric_value=metric.trending_score,
                )
            )
    return alerts


def detect_user_activity_alerts(
    activity_counts: dict[int, int],
    spike_threshold: int = 20,
) -> list[Alert]:
    return [
        Alert(
            alert_type="USER_ACTIVITY_SPIKE",
            message=f"User {user_id} produced {count} interactions in the window",
            severity="medium",
            entity_id=user_id,
            metric_value=float(count),
        )
        for user_id, count in sorted(activity_counts.items())
        if count >= spike_threshold
    ]
