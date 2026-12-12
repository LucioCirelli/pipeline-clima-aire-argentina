"""Ventana temporal que procesa cada corrida del pipeline."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta


@dataclass(frozen=True)
class Window:
    """Intervalo ``[start, end)`` en UTC, alineado a días completos.

    Se construye con el ``data_interval`` de Airflow, nunca con la fecha actual,
    así cada corrida (o backfill) procesa siempre los mismos datos.
    """

    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        """Normaliza a UTC y valida que la ventana cubra días completos."""
        for name in ("start", "end"):
            value = getattr(self, name)
            if value.tzinfo is None:
                raise ValueError(f"{name} tiene que tener zona horaria")
            utc_value = value.astimezone(UTC)
            if utc_value.timetz() != time(0, tzinfo=UTC):
                raise ValueError(f"{name} tiene que ser medianoche UTC: {value}")
            object.__setattr__(self, name, utc_value)
        if self.start >= self.end:
            raise ValueError("start tiene que ser anterior a end")

    @classmethod
    def for_days(cls, first_day: date, last_day: date) -> Window:
        """Ventana que cubre de ``first_day`` a ``last_day`` inclusive."""
        start = datetime.combine(first_day, time(0), tzinfo=UTC)
        return cls(start, datetime.combine(last_day, time(0), tzinfo=UTC) + timedelta(days=1))

    @classmethod
    def covering(cls, start: datetime, end: datetime) -> Window:
        """Ventana de días completos que cubre ``[start, end)``, p. ej. un ``data_interval``.

        Un intervalo vacío (``start == end``, como en algunas corridas manuales) cubre el
        día de ``start``.
        """
        first_day = start.astimezone(UTC).date()
        last_day = max(first_day, (end.astimezone(UTC) - timedelta(microseconds=1)).date())
        return cls.for_days(first_day, last_day)

    def extended(self, lookback_days: int) -> Window:
        """Agrega días hacia atrás para recapturar datos que la API corrige tarde."""
        if lookback_days < 0:
            raise ValueError("lookback_days no puede ser negativo")
        return Window(self.start - timedelta(days=lookback_days), self.end)

    @property
    def first_day(self) -> date:
        """Primer día incluido."""
        return self.start.date()

    @property
    def last_day(self) -> date:
        """Último día incluido (``end`` es exclusivo)."""
        return (self.end - timedelta(days=1)).date()

    @property
    def hours(self) -> int:
        """Cantidad de horas de la ventana."""
        return int((self.end - self.start) / timedelta(hours=1))

    def days(self) -> Iterator[date]:
        """Itera los días incluidos."""
        day = self.first_day
        while day <= self.last_day:
            yield day
            day += timedelta(days=1)

    def split(self, max_days: int) -> Iterator[Window]:
        """Parte la ventana en tramos de hasta ``max_days`` días (para cargas históricas)."""
        if max_days < 1:
            raise ValueError("max_days tiene que ser >= 1")
        start = self.start
        while start < self.end:
            end = min(start + timedelta(days=max_days), self.end)
            yield Window(start, end)
            start = end
