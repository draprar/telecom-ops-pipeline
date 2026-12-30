from decimal import Decimal, InvalidOperation

NUMERIC_10_2_MAX = Decimal("99999999.99")
_CENT = Decimal("0.01")


def numeric_10_2(value, field: str, *, minimum: Decimal | None = None) -> Decimal:
    """Validate an exact value representable by PostgreSQL NUMERIC(10,2)."""
    if isinstance(value, bool):
        raise TypeError(f"{field} must be a finite decimal value")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"{field} must be a finite decimal value") from exc
    if not result.is_finite():
        raise ValueError(f"{field} must be finite")
    if abs(result) > NUMERIC_10_2_MAX:
        raise ValueError(f"{field} is outside NUMERIC(10,2) range")
    try:
        quantized = result.quantize(_CENT)
    except InvalidOperation as exc:
        raise ValueError(f"{field} has unsupported precision") from exc
    if result != quantized:
        raise ValueError(f"{field} has more than two effective decimal places")
    if minimum is not None and result < minimum:
        raise ValueError(f"{field} must be at least {minimum}")
    return result
