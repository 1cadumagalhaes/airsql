"""Offline CLI package for AirSQL."""

from __future__ import annotations

from airsql.cli.app import main
from airsql.cli.exit_codes import CLIError, ExitCode

__all__ = ['CLIError', 'ExitCode', 'main']
