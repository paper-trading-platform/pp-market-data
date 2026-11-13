"""Run the chosen sources. One failing source never stops the others."""

from dataclasses import dataclass, field

from probe.ctx import Context
from probe.http import BudgetExceeded, RequestFailed, RequestTimeout
from probe.model import SourceResult
from probe.sources import BY_ID

NO_DOWNLOAD = {"synthetic"}


@dataclass
class Outcome:
    results: list[SourceResult] = field(default_factory=list)
    budget_hit: bool = False


def run_sources(ctx: Context, ids: list[str]) -> Outcome:
    out = Outcome()
    for sid in ids:
        src = BY_ID[sid]
        if out.budget_hit and sid not in NO_DOWNLOAD:
            out.results.append(
                SourceResult(
                    sid,
                    src.plan,
                    "skipped",
                    reason="--max-mb budget reached before this source ran",
                )
            )
            continue
        missing = [k for k in src.keys if not ctx.key(k)]
        if missing:
            out.results.append(
                SourceResult(sid, src.plan, "skipped", reason="no key: set " + ", ".join(src.keys))
            )
            continue
        try:
            result = src.fn(ctx)
        except BudgetExceeded:
            out.budget_hit = True
            result = SourceResult(sid, src.plan, "partial", reason="stopped at the --max-mb limit")
        except RequestTimeout as e:
            result = SourceResult(sid, src.plan, "failed", reason=ctx.redact(str(e)))
        except RequestFailed as e:
            result = SourceResult(
                sid, src.plan, "failed", reason="request failed: " + ctx.redact(str(e))
            )
        except Exception as e:  # noqa: BLE001  a probe bug must not hide the other sources
            result = SourceResult(
                sid,
                src.plan,
                "failed",
                reason=f"unexpected {type(e).__name__}: " + ctx.redact(str(e)),
            )
        out.results.append(result)
        if result.details.get("budget_hit"):
            out.budget_hit = True
        if ctx.remaining <= 0:
            out.budget_hit = True
    return out
