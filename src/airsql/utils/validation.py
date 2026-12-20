"""DataFrame validation utilities for AirSQL."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

    import pandas as pd


@dataclass(slots=True)
class ValidationResult:
    """Result of a DataFrame validation check."""

    is_valid: bool
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def add_error(self, message: str) -> None:
        """Record an error message and mark validation invalid."""
        self.errors.append(message)
        self.is_valid = False

    def add_warning(self, message: str) -> None:
        """Record a non-fatal warning message."""
        self.warnings.append(message)


class DataValidator:
    """Validates DataFrames before loading or exporting."""

    @staticmethod
    def validate_row_count(
        df: pd.DataFrame,
        min_rows: int = 1,
        *,
        warn_empty: bool = True,
    ) -> ValidationResult:
        """Validate that the DataFrame meets the minimum row count."""
        result = ValidationResult(is_valid=True)
        row_count = len(df)
        if row_count < min_rows:
            if row_count == 0 and warn_empty:
                result.add_warning('DataFrame is empty (0 rows)')
            else:
                result.add_error(
                    f'DataFrame has {row_count} rows but minimum required is {min_rows}'
                )
        return result

    @staticmethod
    def validate_columns(
        df: pd.DataFrame,
        expected_columns: Sequence[str],
    ) -> ValidationResult:
        """Validate that the DataFrame contains all expected columns."""
        result = ValidationResult(is_valid=True)
        missing = [col for col in expected_columns if col not in df.columns]
        if missing:
            result.add_error(f'Missing columns: {", ".join(missing)}')
        return result


__all__ = ['DataValidator', 'ValidationResult']
