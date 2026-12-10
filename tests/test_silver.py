"""Unit tests for Silver transformations, on tiny hand-made Bronze rows."""

import json
from datetime import date, datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")

from energy_platform import silver  # noqa: E402

BRONZE_COLS = "dataset string, ingested_at timestamp, payload_json string"


def ree_payload(indicators: dict[str, list[tuple[str, float]]], group=None) -> str:
    return json.dumps(
        {
            "included": [
                {
                    "id": "x",
                    "attributes": {
                        "title": title,
                        "type": group,
                        "values": [{"value": v, "percentage": 1, "datetime": dt} for dt, v in vals],
                    },
                }
                for title, vals in indicators.items()
            ]
        }
    )


def hourly_series(day: date, hours: int, offset: str, price: float, step_min: int = 60):
    """Values starting at local midnight, as REE returns them."""
    start = datetime(day.year, day.month, day.day)
    n = hours * 60 // step_min
    return [
        (
            (start + timedelta(minutes=step_min * i)).strftime("%Y-%m-%dT%H:%M:00.000") + offset,
            price,
        )
        for i in range(n)
    ]


def as_utc(ts: datetime) -> datetime:
    """collect() returns naive datetimes in the *machine's* local time zone, not Spark's session
    time zone. Convert back to naive UTC so the tests pass on any computer (e.g. Madrid time)."""
    return ts.astimezone(timezone.utc).replace(tzinfo=None)


T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 2, 1, tzinfo=timezone.utc)


def test_parse_ree_converts_offsets_to_utc_and_keeps_latest(spark):
    old = ree_payload({"Demand": [("2025-01-01T00:00:00.000+01:00", 1.0)]})
    new = ree_payload({"Demand": [("2025-01-01T00:00:00.000+01:00", 2.0)]})
    bronze = spark.createDataFrame([("demand", T0, old), ("demand", T1, new)], BRONZE_COLS)
    rows = silver.parse_ree(bronze).collect()
    assert len(rows) == 1
    assert rows[0].value == 2.0  # latest ingested wins
    assert as_utc(rows[0].ts_utc) == datetime(2024, 12, 31, 23, 0)  # local midnight = 23:00 UTC

    d = silver.demand_daily(silver.parse_ree(bronze)).collect()
    assert d[0].date_local == date(2025, 1, 1)  # back to the correct local date


def test_quarter_hours_are_averaged_to_hours(spark):
    vals = [
        ("2025-06-01T00:00:00.000+02:00", 10.0),
        ("2025-06-01T00:15:00.000+02:00", 20.0),
        ("2025-06-01T00:30:00.000+02:00", 30.0),
        ("2025-06-01T00:45:00.000+02:00", 40.0),
    ]
    bronze = spark.createDataFrame(
        [("market_prices", T0, ree_payload({"Spot market price": vals}))], BRONZE_COLS
    )
    rows = silver.prices_hourly(silver.parse_ree(bronze)).collect()
    assert len(rows) == 1
    assert rows[0].price_eur_mwh == 25.0 and rows[0].n_intervals == 4
    assert as_utc(rows[0].ts_local) == datetime(2025, 6, 1, 0, 0)


def test_dst_days_have_23_and_25_hours(spark):
    # 2024-03-31: clocks jump 02:00 -> 03:00 (23 h). 2024-10-27: 03:00 -> 02:00 (25 h).
    spring = [(f"2024-03-31T{h:02d}:00:00.000+01:00", 1.0) for h in range(2)] + [
        (f"2024-03-31T{h:02d}:00:00.000+02:00", 1.0) for h in range(3, 24)
    ]
    autumn = [(f"2024-10-27T{h:02d}:00:00.000+02:00", 1.0) for h in range(3)] + [
        (f"2024-10-27T{h:02d}:00:00.000+01:00", 1.0) for h in range(2, 24)
    ]
    pad_before = hourly_series(date(2024, 3, 30), 24, "+01:00", 1.0)
    pad_after = hourly_series(date(2024, 10, 28), 24, "+01:00", 1.0)
    vals = pad_before + spring + autumn + pad_after
    bronze = spark.createDataFrame(
        [("market_prices", T0, ree_payload({"Spot market price": vals}))], BRONZE_COLS
    )
    prices = silver.prices_hourly(silver.parse_ree(bronze))
    counts = {r.date_local: r["count"] for r in prices.groupBy("date_local").count().collect()}
    assert counts[date(2024, 3, 31)] == 23
    assert counts[date(2024, 10, 27)] == 25
    silver.check_hours_per_day(prices, "test")  # must not raise


def test_hour_check_catches_missing_hours(spark):
    vals = (
        hourly_series(date(2024, 5, 1), 24, "+02:00", 1.0)
        + hourly_series(date(2024, 5, 2), 20, "+02:00", 1.0)  # 4 hours missing
        + hourly_series(date(2024, 5, 3), 24, "+02:00", 1.0)
    )
    bronze = spark.createDataFrame(
        [("market_prices", T0, ree_payload({"Spot market price": vals}))], BRONZE_COLS
    )
    with pytest.raises(silver.DataQualityError):
        silver.check_hours_per_day(silver.prices_hourly(silver.parse_ree(bronze)), "test")


def test_generation_excludes_totals_and_clips_negatives(spark):
    payload = json.dumps(
        {
            "included": [
                {
                    "attributes": {
                        "title": t,
                        "type": g,
                        "values": [
                            {
                                "value": v,
                                "percentage": 0,
                                "datetime": "2020-05-01T00:00:00.000+02:00",
                            }
                        ],
                    }
                }
                for t, g, v in [
                    ("Coal", "No-Renovable", -1038.6),
                    ("Wind", "Renovable", 100.0),
                    ("Total generation", "total", 999.0),
                    ("Fuel + Gas", "No-Renovable", 0.0),
                ]
            ]
        }
    )
    bronze = spark.createDataFrame([("generation_mix", T0, payload)], BRONZE_COLS)
    rows = {r.technology: r for r in silver.generation_daily(silver.parse_ree(bronze)).collect()}
    assert set(rows) == {"Coal", "Wind"}
    assert rows["Coal"].generation_mwh == -1038.6 and rows["Coal"].generation_mwh_clipped == 0.0
    assert rows["Wind"].is_renewable and not rows["Coal"].is_renewable


def aemet_bronze(spark, rows, ingested=T0):
    return spark.createDataFrame([("daily_climate", ingested, json.dumps(rows))], BRONZE_COLS)


def test_aemet_parsing_decimal_comma_trace_rain_and_fill(spark):
    rows = [
        {
            "fecha": "2025-01-01",
            "indicativo": "3195",
            "nombre": "MADRID, RETIRO",
            "tmed": "5,8",
            "tmin": "1,5",
            "tmax": "10,2",
            "prec": "Ip",
            "hrMedia": "72",
        },
        {
            "fecha": "2025-01-02",
            "indicativo": "3195",
            "nombre": "MADRID, RETIRO",
            "tmin": "2,0",
            "tmax": "9,0",
            "prec": "Acum",
        },  # tmed missing
    ]
    out = {r.date_local: r for r in silver.parse_aemet(aemet_bronze(spark, rows)).collect()}
    a, b = out[date(2025, 1, 1)], out[date(2025, 1, 2)]
    assert a.tmed == 5.8 and a.prec_mm == 0.0 and a.humidity_pct == 72.0
    assert not a.tmed_was_filled
    assert b.tmed is None and b.tmed_filled == 5.5 and b.tmed_was_filled
    assert b.prec_mm is None


def test_national_temperature_reweights_missing_stations(spark):
    rows = [
        {"fecha": "2025-07-01", "indicativo": "3195", "tmed": "30,0"},  # Madrid, w=6.8
        {"fecha": "2025-07-01", "indicativo": "1082", "tmed": "20,0"},  # Bilbao, w=1.0
        {"fecha": "2025-07-01", "indicativo": "0076"},  # Barcelona: no data -> ignored
    ]
    st = silver.parse_aemet(aemet_bronze(spark, rows))
    r = silver.weather_national_daily(spark, st).collect()[0]
    assert r.n_stations == 2
    assert r.temp_c == pytest.approx((30 * 6.8 + 20 * 1.0) / 7.8)
    assert r.cdd == pytest.approx(r.temp_c - 21) and r.hdd == 0.0


def test_check_unique(spark):
    df = spark.createDataFrame([(1, "a"), (1, "a")], "k int, v string")
    with pytest.raises(silver.DataQualityError):
        silver.check_unique(df, ["k"], "t")
