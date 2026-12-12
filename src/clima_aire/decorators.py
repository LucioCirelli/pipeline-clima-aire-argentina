"""Decorators transversales: reintentos ante errores transitorios y medición de duración."""

from __future__ import annotations

import functools
import logging
import time
from collections.abc import Callable

logger = logging.getLogger(__name__)


def retry[**P, R](
    *,
    attempts: int = 3,
    backoff_seconds: float = 2.0,
    retry_on: tuple[type[Exception], ...] = (Exception,),
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """Reintenta la función con backoff exponencial si lanza una de ``retry_on``.

    Cubre fallas de red puntuales dentro de una tarea; la política general de
    reintentos vive en Airflow (``retries`` del DAG).
    """
    if attempts < 1:
        raise ValueError("attempts debe ser >= 1")

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            for attempt in range(1, attempts):
                try:
                    return func(*args, **kwargs)
                except retry_on as error:
                    wait = backoff_seconds * 2 ** (attempt - 1)
                    logger.warning(
                        "%s falló (intento %d/%d): %s. Reintento en %.1fs",
                        func.__name__,
                        attempt,
                        attempts,
                        error,
                        wait,
                    )
                    time.sleep(wait)
            return func(*args, **kwargs)

        return wrapper

    return decorator


def log_duration[**P, R](func: Callable[P, R]) -> Callable[P, R]:
    """Registra en el log cuánto tardó cada llamada a la función."""

    @functools.wraps(func)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        start = time.perf_counter()
        try:
            return func(*args, **kwargs)
        finally:
            logger.info("%s tardó %.2fs", func.__name__, time.perf_counter() - start)

    return wrapper
