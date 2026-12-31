"""Where the visualizer finds things: the one place a deployment differs.

The defaults fit a checkout of this repo. A project that builds its own viz on
top calls configure() BEFORE importing `server`, which reads these once at
import. Nothing in here names a person, an account or a machine; what does
belongs in the config of the project that owns it.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class Settings:
    # The checkout runs are launched from: its scripts/backtest.sh, its data/.
    workspace: Path = Path(__file__).resolve().parents[1]
    # The engine binary traced re-runs and fingerprints use, when $BACKTEST_BIN
    # is unset; None = this checkout's build.
    engine: Path | None = None
    # The run script reads its axes from <prefix>_STRATEGY, <prefix>_FILL, ...
    env_prefix: str = "BT"
    # Presets: one tree holding strategies, with fill/ and datasets/ inside it
    # or, as in this repo's config/, beside it.
    strategies: Path | None = None
    default_strategy: str = "example.toml"
    default_fill: str = "market_hybrid.toml"
    default_dataset: str = "local.toml"
    # The strategy whose <root>/<strategy>/debugger/ holds the decision diagram
    # the replay page draws, if any.
    default_diagram: str = ""
    # The one dataset whose candle stems have tick archives, if any.
    tick_dataset: str = ""
    # The assets a preset without a list of its own is ranged over, and the
    # older series the engine splices in front of some of them.
    default_assets: list[str] = field(default_factory=list)
    donors: dict[str, str] = field(default_factory=dict)
    # Refreshes data/ before a run; None = the files are what they are.
    sync_script: Path | None = None
    # The store of saved runs, and the checkout those runs were made from.
    runs: Path | None = None
    runs_workspace: Path | None = None
    jobs_hint: str = "job server is down: run scripts/jobs.py serve"

    def var(self, name: str) -> str:
        return f"{self.env_prefix}_{name}"

    def env(self, name: str) -> str:
        return os.environ.get(self.var(name), "").strip()

    def strategies_root(self) -> Path:
        own = self.env("STRATEGIES_DIR")
        if own or self.strategies:
            return Path(own).expanduser() if own else self.strategies
        examples = self.workspace / "config" / "strategy"
        # A private preset repo cloned here (gitignored) takes the examples' place.
        return examples / "private" if (examples / "private").is_dir() else examples

    def presets(self, kind: str) -> Path:
        """The fill/ or datasets/ folder that goes with the strategies: inside
        their root, beside it, or this checkout's."""
        root = self.strategies_root()
        places = [root / kind, root.parent / kind, self.workspace / "config" / kind]
        return next((p for p in places if p.is_dir()), places[0])

    def runs_dir(self) -> Path:
        own = self.env("RUNS_DIR")
        return Path(own) if own else self.runs or self.workspace / "data" / "runs"

    def engine_binary(self) -> Path:
        """The binary the run script uses: $BACKTEST_BIN, else this repo's build."""
        own = os.environ.get("BACKTEST_BIN", "").strip()
        return Path(own) if own else self.engine or self.workspace / "target" / "release" / "backtest"


settings = Settings()


def configure(**values) -> Settings:
    for name, value in values.items():
        if name not in Settings.__dataclass_fields__:
            raise TypeError(f"unknown viz setting: {name}")
        setattr(settings, name, value)
    return settings
