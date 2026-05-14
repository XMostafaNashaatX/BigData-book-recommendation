"""Recommendation blending for batch ALS output plus streaming signals."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable

from book_recs.events import Interaction


@dataclass(frozen=True)
class Recommendation:
    item_id: int
    score: float
    reason: str


@dataclass(frozen=True)
class RecommendationResult:
    user_id: int
    recommendations: list[Recommendation]
    generated_at: datetime
    latency_ms: float


class RealTimeRecommendationEngine:
    """Blend saved ALS recommendations with the current streaming batch."""

    def __init__(
        self,
        base_recommendations: dict[int, list[dict[str, float | int]]],
        max_items: int = 5,
        trend_boost: float = 0.65,
        positive_event_boost: float = 0.2,
    ) -> None:
        self.base_recommendations = base_recommendations
        self.max_items = max_items
        self.trend_boost = trend_boost
        self.positive_event_boost = positive_event_boost

    def recommend(
        self,
        user_id: int,
        latest_event: Interaction | None = None,
        trending_items: Iterable[dict[str, float | int]] | None = None,
        already_seen: Iterable[int] | None = None,
        latency_ms: float = 0.0,
    ) -> RecommendationResult:
        seen_items = set(already_seen or [])
        if latest_event is not None:
            seen_items.add(latest_event.item_id)

        scores: dict[int, float] = {}
        reasons: dict[int, str] = {}

        for rec in self.base_recommendations.get(user_id, []):
            item_id = int(rec["item_id"])
            if item_id in seen_items:
                continue
            score = float(rec.get("score", rec.get("rating", 0.0)))
            scores[item_id] = max(scores.get(item_id, 0.0), score)
            reasons[item_id] = "ALS historical preference"

        if trending_items:
            for trend in trending_items:
                item_id = int(trend["item_id"])
                if item_id in seen_items:
                    continue
                trend_score = float(trend.get("trending_score", trend.get("score", 0.0)))
                boost = self.trend_boost * trend_score
                scores[item_id] = scores.get(item_id, 0.0) + boost
                reasons[item_id] = "Streaming trend boost"

        if latest_event is not None and latest_event.rating >= 4.0:
            for item_id in list(scores):
                scores[item_id] += self.positive_event_boost
                if reasons.get(item_id) == "ALS historical preference":
                    reasons[item_id] = "ALS preference boosted by latest positive rating"

        ranked = sorted(scores.items(), key=lambda item: (-item[1], item[0]))[: self.max_items]
        recommendations = [
            Recommendation(item_id=item_id, score=round(score, 4), reason=reasons[item_id])
            for item_id, score in ranked
        ]
        return RecommendationResult(
            user_id=user_id,
            recommendations=recommendations,
            generated_at=datetime.now(timezone.utc),
            latency_ms=round(latency_ms, 3),
        )


def normalize_als_recommendations(row_recommendations: Iterable[object]) -> list[dict[str, float | int]]:
    """Convert Spark ALS recommendation structs into serializable records."""

    normalized = []
    for rec in row_recommendations:
        item_id = getattr(rec, "item_id", None)
        rating = getattr(rec, "rating", None)
        if item_id is None and isinstance(rec, dict):
            item_id = rec.get("item_id")
            rating = rec.get("rating", rec.get("score"))
        if item_id is None or rating is None:
            continue
        normalized.append({"item_id": int(item_id), "score": float(rating)})
    return normalized
