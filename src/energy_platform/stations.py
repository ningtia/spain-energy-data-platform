"""AEMET stations used in the project (no dependencies, so Spark jobs can import it too).

`weight` = approximate metro-area population in millions. Silver uses it to build a
population-weighted national temperature, because electricity demand follows where people live.
"""

AEMET_STATIONS: dict[str, dict] = {
    "3195": {"name": "Madrid Retiro", "weight": 6.8},
    "0076": {"name": "Barcelona Aeropuerto", "weight": 5.7},
    "8416": {"name": "Valencia", "weight": 1.6},
    "5783": {"name": "Sevilla Aeropuerto", "weight": 1.5},
    "1082": {"name": "Bilbao Aeropuerto", "weight": 1.0},
}
