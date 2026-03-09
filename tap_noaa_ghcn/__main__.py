"""NoaaGhcn entry point."""

from __future__ import annotations

from tap_noaa_ghcn.tap import TapNoaaGhcn

TapNoaaGhcn.cli()
