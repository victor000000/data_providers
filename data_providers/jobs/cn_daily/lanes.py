"""Ordered registry of the lanes the CN daily-close job acquires, stages and delivers.

Each :class:`Spec` names one lane folder under the session root and its family. ``build``
reads retained receipts only and returns ``(lane or None, status)``; ``acquire`` (optional)
makes the lane's own network requests and runs only for new sessions, after every earlier
lane in the registry is staged, so a lane can depend on its predecessors' stages.
"""
from dataclasses import dataclass, field
from datetime import UTC, date
from pathlib import Path
from typing import Callable

from data_providers import lake

from . import dce, etf, gfex_extra, iv_exchange, markets
from .run import read
from .stage import Lane


@dataclass
class Context:
    home: Path
    root: Path
    session: date
    release: str
    out: Path | None = None          # reproduction output folder; None writes into root
    reference: Path | None = None    # reproduction: the verified lane folder being matched
    previous_root: Path | None = None
    cache: dict = field(default_factory=dict)

    def lane_dir(self, name):
        return Path(self.out or self.root) / name

    def reference_clock(self):
        """Receipt time of the reference lane's derived history receipt (reproduction only)."""
        if self.reference is None:
            return None
        artifact = read(self.reference / "normalized" / "stage.json")["artifacts"].get("history.source_receipts")
        if not artifact:
            return None
        with lake.configured_connection() as db:
            value = db.execute("SELECT max(received_at) FROM read_parquet(?)", [artifact["path"]]).fetchone()[0]
        return value.replace(tzinfo=UTC) if value else None


@dataclass(frozen=True)
class Spec:
    name: str
    family: str
    build: Callable
    acquire: Callable | None = None


def previous_session_root(home, session, release):
    """The verified folder of the previous CN session (older catch-ups used suffixed names)."""
    with lake.connect_store(home, "reference", backend="parquet", release=release) as db:
        (previous,) = db.execute("SELECT max(day) FROM calendar WHERE venue='CN' AND is_open AND day<?",
                                 [session]).fetchone()
    base = Path(home) / "var" / "maintenance"
    found = sorted(p for p in base.glob(f"market-catchup-cn-{previous:%Y%m%d}*") if (p / "gfex").is_dir())
    if len(found) != 1:
        raise FileNotFoundError(f"Expected one retained folder for CN session {previous}: {found}")
    return found[0]


def _market(venue):
    def build(ctx):
        lane = Lane(ctx.out or ctx.root, venue, ctx.release)
        markets.fill(lane, ctx.root, ctx.session, venue,
                     markets.parent_context(ctx.home, ctx.release, ctx.session, venue))
        if venue == "gfex":
            markets.section_expiries(lane, ctx.root, ctx.session)
        return lane, None
    return build


def _iv(venue):
    def build(ctx):
        lane = iv_exchange.VENUES[venue](ctx.home, ctx.root, ctx.session, ctx.release, None, out=ctx.out)
        return lane, lane.status
    return build


def _gfex(derive, **fixed):
    def build(ctx):
        kw = dict(out_root=ctx.out, publish_root=ctx.root if ctx.out else None, **fixed)
        lane = derive(ctx, kw)
        return (lane, lane.status) if lane is not None else (None, None)
    return build



def _posted_cases(ctx):
    """True when a later Sina edition was requested for this session (the first lacked it).

    Without any case the history lane's IV already uses the complete first responses, and a
    posted lane would only restate it under a second receipt.
    """
    status = ctx.root / gfex_extra.VERSIONS / "status.json"
    return status.is_file() and bool(read(status).get("cases"))

G = gfex_extra
REGISTRY = [
    *(Spec(v, "markets", _market(v)) for v in ("cffex", "czce", "shfe", "gfex")),
    *(Spec(f"screener-iv-{v}", "exchange-iv", _iv(v)) for v in ("cffex", "czce", "shfe", "gfex")),
    Spec(G.HISTORY, "gfex-extra",
         _gfex(lambda c, kw: G.derive_sina_history(c.session, c.root, c.release, **kw)),
         acquire=lambda c: G.acquire_sina_history(c.home, c.root, c.session, c.release)),
    Spec("gfex-sina-current-terms", "gfex-extra",
         _gfex(lambda c, kw: G.derive_sina_current_terms(c.session, c.root, c.release,
                                                         history=c.lane_dir(G.HISTORY), **kw))),
    Spec(G.POSTED, "gfex-extra",
         _gfex(lambda c, kw: G.derive_sina_posted(c.session, c.root, c.release,
                                                  clock=c.reference_clock(), **kw)
               if _posted_cases(c) else None),
         acquire=lambda c: G.acquire_posted_versions(c.home, c.root, c.session, c.release)),
    *(Spec(f"gfex-{p.lower()}-selected-traded-pair", "gfex-extra",
           _gfex(lambda c, kw, p=p: G.derive_selected_traded_pair(c.session, c.root, c.release, p,
                                                                  clock=c.reference_clock(), **kw)
                 if _posted_cases(c) else None))
      for p in ("LC", "SI")),
    Spec("gfex-official-series-iv", "gfex-extra",
         _gfex(lambda c, kw: G.derive_official_series_iv(c.session, c.root, c.release, home=c.home, **kw)),
         acquire=lambda c: G.acquire_series_volatility(c.home, c.root, c.session, c.release)),
    Spec("mainland-official-alternatives", "gfex-extra",
         _gfex(lambda c, kw: G.derive_series_receipts(c.session, c.root, c.release, home=c.home, **kw))),
    Spec(G.SECTIONS, "gfex-extra",
         _gfex(lambda c, kw: G.derive_dictionary_sections(c.session, c.root, c.release, **kw))),
    Spec("gfex-following-session-settlements", "gfex-extra",
         _gfex(lambda c, kw: G.derive_following_session_settlements(
             c.session, c.root, c.release, c.previous_root, home=c.home, **kw))),
    Spec("gfex-previous-dated-terms", "gfex-extra",
         _gfex(lambda c, kw: G.derive_previous_dated_terms(
             c.session, c.root, c.release, c.previous_root, home=c.home, **kw))),
]



def _http():
    import requests
    return requests.Session()


def _etf_risk(venue):
    def build(ctx):
        lane = etf.derive_dated_risk(ctx.home, ctx.root, ctx.session, ctx.release, venue, out=ctx.out)
        return lane, _EtfStatus(lane)
    return build


class _EtfStatus:
    """Marker: ETF lanes keep their notes in ``lane.outputs`` and are written by ``etf.write``."""
    def __init__(self, lane):
        self.lane = lane


REGISTRY += [
    Spec(f"screener-{v}-risk", "etf-risk", _etf_risk(v),
         acquire=lambda c, v=v: etf.acquire_dated_risk(c.home, c.root, c.session, c.release, v, client=_http()))
    for v in ("sse", "szse")
]



def _dce(stage_or_derive, derived=False):
    def build(ctx):
        kw = dict(out=ctx.out, clock=ctx.reference_clock()) if derived else dict(out=ctx.out)
        lane = stage_or_derive(ctx.home, ctx.root, ctx.session, ctx.release, **kw)
        return lane, getattr(lane, "status", None)
    return build


def _dce_options(ctx):
    plan = dce.plan_options(ctx.home, ctx.root, ctx.session, ctx.release)
    dce._keep(ctx.root / "dce" / "plan.json", plan)
    return dict(options=dce.acquire_options(ctx.home, ctx.root, ctx.session, plan["items"], ctx.root / "dce"),
                main_series=dce.acquire_main_series(ctx.home, ctx.root, ctx.session))


def _dce_grid(extended):
    def acquire(ctx):
        name = "screener-iv-dce-extended" if extended else "screener-iv-dce-adaptive"
        items = dce.plan_adaptive(ctx.home, ctx.root, ctx.session, ctx.release, extended=extended)
        return dce.acquire_options(ctx.home, ctx.root, ctx.session, items, ctx.root / name / "options")
    return acquire


def _dce_closing(ctx):
    codes = dce.closing_codes(ctx.root, ctx.session)
    return dict(controls=dce.acquire_closing_controls(ctx.home, ctx.root, ctx.session, codes),
                editions=dce.acquire_closing_editions(ctx.home, ctx.root, ctx.session))


def _dce_posted(ctx):
    items = dce.plan_posted_options(ctx.home, ctx.root, ctx.session, ctx.release)
    return dce.acquire_options(ctx.home, ctx.root, ctx.session, items,
                               ctx.root / "screener-iv-dce-posted" / "options")


# DCE run order: futures, options and main series, the exchange-style stages, then the
# derived IV lanes, each requesting only what its predecessor left unresolved.
REGISTRY += [
    Spec("dce-futures", "dce", _dce(dce.stage_futures),
         acquire=lambda c: dce.acquire_futures(c.home, c.root, c.session, c.release)),
    Spec("dce", "dce", _dce(dce.stage_options), acquire=_dce_options),
    Spec("screener-iv-dce-fixed", "dce", _dce(dce.derive_fixed, derived=True)),
    Spec("screener-iv-dce-adaptive", "dce", _dce(dce.derive_adaptive, derived=True), acquire=_dce_grid(False)),
    Spec("screener-iv-dce-extended", "dce", _dce(dce.derive_extended, derived=True), acquire=_dce_grid(True)),
    Spec("dce-postclose-futures", "dce", _dce(dce.stage_closing_futures), acquire=_dce_closing),
    Spec("screener-iv-dce-posted", "dce", _dce(dce.derive_posted, derived=True), acquire=_dce_posted),
    Spec("dce-postclose-remaining-futures", "dce", _dce(dce.stage_remaining_futures),
         acquire=lambda c: dce.acquire_remaining_editions(c.home, c.root, c.session)),
]


def write(lane, status, home):
    """Write a built lane with its status, whichever family convention it follows."""
    if isinstance(status, _EtfStatus):
        return etf.write(lane, home)
    return lane.write(home, status)


def by_name():
    return {spec.name: spec for spec in REGISTRY}
