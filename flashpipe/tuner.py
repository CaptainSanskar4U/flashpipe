"""Congestion-aware concurrency tuner and speculative tail-hedging tracker."""

from dataclasses import dataclass, field


@dataclass
class TunerState:
    target_workers: int
    min_workers: int = 4
    max_workers: int = 24
    best_workers: int = 8
    best_score: float = 0.0
    prev_score: float = 0.0
    step_dir: int = 1  # +1 exploring up, -1 backing off
    locked: bool = False
    probe_cooldown: int = 0
    history: list[dict] = field(default_factory=list)


class CongestionAwareTuner:
    """
    Gradient-bandit concurrency controller.

    Unlike naive 'always scale to 32' tuners that cause TCP bufferbloat on
    Wi-Fi/consumer links, this controller scores each window by:
        score = throughput_bps * (1.0 - 0.15 * min(errors, 4))
    and steps back if adding workers degrades throughput or introduces retries.
    """

    def __init__(
        self,
        initial_workers: int = 8,
        min_workers: int = 4,
        max_workers: int = 24,
    ) -> None:
        self.state = TunerState(
            target_workers=initial_workers,
            min_workers=min_workers,
            max_workers=max_workers,
            best_workers=initial_workers,
        )

    def update(self, window_bps: float, errors: int) -> tuple[int, str]:
        """Evaluate the latest 2.5s window and return (new_target_workers, reason)."""
        s = self.state
        penalty = max(0.3, 1.0 - 0.15 * min(errors, 4))
        score = window_bps * penalty

        s.history.append(
            {
                "workers": s.target_workers,
                "bps": round(window_bps, 2),
                "errors": errors,
                "score": round(score, 2),
            }
        )

        if errors >= 2:
            # Immediate congestion backoff
            new_w = max(s.min_workers, s.target_workers - 4)
            s.target_workers = new_w
            s.step_dir = -1
            s.locked = False
            s.prev_score = score
            return new_w, f"Congestion/retries ({errors}) → backed off to {new_w} workers"

        if score > s.best_score * 1.03:
            s.best_score = score
            s.best_workers = s.target_workers

        if s.locked:
            s.probe_cooldown -= 1
            if s.probe_cooldown <= 0 and s.target_workers < s.max_workers:
                # Periodic +2 probe to adapt if network frees up
                s.locked = False
                s.step_dir = 1
                s.target_workers = min(s.max_workers, s.target_workers + 2)
                s.prev_score = score
                return (
                    s.target_workers,
                    f"Probing +2 bandwidth ({s.target_workers} workers)",
                )
            s.prev_score = score
            return s.target_workers, f"Locked at optimal {s.target_workers} workers"

        if s.prev_score == 0.0:
            # First measurement window: probe upward cautiously
            if s.target_workers < s.max_workers:
                s.target_workers = min(s.max_workers, s.target_workers + 4)
            s.prev_score = score
            return s.target_workers, f"Calibrating ({s.target_workers} workers)"

        gain = (score - s.prev_score) / max(s.prev_score, 1.0)

        if gain >= 0.05 and s.target_workers < s.max_workers:
            # Throughput still scaling meaningfully
            step = 4 if s.target_workers < 16 else 2
            s.target_workers = min(s.max_workers, s.target_workers + step)
            s.prev_score = score
            return (
                s.target_workers,
                f"Gain +{gain*100:.0f}% → scaled to {s.target_workers} workers",
            )

        if gain < -0.06:
            # Past the knee of the curve: revert to best known concurrency and lock
            s.target_workers = s.best_workers
            s.locked = True
            s.probe_cooldown = 4
            s.prev_score = score
            return (
                s.target_workers,
                f"Knee detected → locked at {s.best_workers} workers",
            )

        # Flat plateau (<5% gain): lock at best_workers to avoid unnecessary TCP overhead
        s.target_workers = s.best_workers
        s.locked = True
        s.probe_cooldown = 4
        s.prev_score = score
        return (
            s.target_workers,
            f"Plateau reached → locked at {s.best_workers} workers",
        )
