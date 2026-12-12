import pandas as pd

from clima_aire.catalog import active_cities
from clima_aire.open_meteo import City


def test_active_cities_skips_inactive_and_builds_coordinates() -> None:
    catalog = pd.DataFrame(
        {
            "ciudad_id": ["cordoba", "salta"],
            "latitud": [-31.4201, -24.7821],
            "longitud": [-64.1888, -65.4232],
            "activa": [True, False],
        }
    )

    assert active_cities(catalog) == [City(id="cordoba", latitude=-31.4201, longitude=-64.1888)]
