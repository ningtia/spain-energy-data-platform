"""Silver transformations: Bronze raw payloads -> clean, typed, deduplicated tables.

All logic lives here as plain PySpark functions so it can be unit-tested locally; the
Databricks notebook only reads Bronze, calls these functions and writes the results.

Conventions
- Every timestamp is stored in UTC (`ts_utc`); local Madrid time is derived from it.
  Spain switches between UTC+1 and UTC+2, so local time alone is ambiguous on DST days.
- Session time zone must be UTC (set in the notebook and in tests).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from energy_platform.stations import AEMET_STATIONS

TZ = "Europe/Madrid"

# --------------------------------------------------------------------------------------
# Generic helpers
# --------------------------------------------------------------------------------------


def latest_per_key(df: DataFrame, keys: list[str], order_col: str = "ingested_at") -> DataFrame:
    """Keep one row per key: the most recently ingested version.

    Bronze is append-only, so the same record can appear several times (overlapping chunks,
    daily re-pulls of revised data). The latest download is the most correct one.
    """
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def add_local_time(df: DataFrame, utc_col: str = "ts_utc", prefix: str = "") -> DataFrame:
    local = F.from_utc_timestamp(F.col(utc_col), TZ)
    return df.withColumn(f"{prefix}ts_local", local).withColumn(
        f"{prefix}date_local", F.to_date(local)
    )


# --------------------------------------------------------------------------------------
# REE
# --------------------------------------------------------------------------------------

REE_PAYLOAD_SCHEMA = T.StructType(
    [
        T.StructField(
            "included",
            T.ArrayType(
                T.StructType(
                    [
                        T.StructField("id", T.StringType()),
                        T.StructField(
                            "attributes",
                            T.StructType(
                                [
                                    T.StructField("title", T.StringType()),
                                    T.StructField("type", T.StringType()),
                                    T.StructField(
                                        "values",
                                        T.ArrayType(
                                            T.StructType(
                                                [
                                                    T.StructField("value", T.DoubleType()),
                                                    T.StructField("percentage", T.DoubleType()),
                                                    T.StructField("datetime", T.StringType()),
                                                ]
                                            )
                                        ),
                                    ),
                                ]
                            ),
                        ),
                    ]
                )
            ),
        )
    ]
)

PRICE_INDICATORS = {"Spot market price": "spot", "PVPC": "pvpc"}
# Technologies that are not real generation series (aggregate or always zero).
GENERATION_EXCLUDE = {"Total generation", "Fuel + Gas"}


def parse_ree(bronze: DataFrame) -> DataFrame:
    """Explode Bronze REE payloads into one row per (dataset, indicator, timestamp), deduplicated.

    Output: dataset, indicator, indicator_group, ts_utc, value, ingested_at
    """
    parsed = (
        bronze.select(
            "dataset",
            "ingested_at",
            F.explode(F.from_json("payload_json", REE_PAYLOAD_SCHEMA).included).alias("ind"),
        )
        .select(
            "dataset",
            "ingested_at",
            F.col("ind.attributes.title").alias("indicator"),
            F.col("ind.attributes.type").alias("indicator_group"),
            F.explode("ind.attributes.values").alias("v"),
        )
        .select(
            "dataset",
            "indicator",
            "indicator_group",
            # "2025-01-01T00:00:00.000+01:00" -> absolute instant (stored as UTC)
            F.to_timestamp("v.datetime", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias("ts_utc"),
            F.col("v.value").alias("value"),
            "ingested_at",
        )
    )
    return latest_per_key(parsed, ["dataset", "indicator", "ts_utc"])


def prices_hourly(ree: DataFrame) -> DataFrame:
    """Hourly prices in €/MWh. 15-minute values (2025+) are averaged to the hour.

    Output: price_type, hour_utc, ts_local, date_local, price_eur_mwh, n_intervals
    """
    mapping = F.create_map(*[F.lit(x) for kv in PRICE_INDICATORS.items() for x in kv])
    df = (
        ree.filter(F.col("dataset") == "market_prices")
        .filter(F.col("indicator").isin(list(PRICE_INDICATORS)))
        .withColumn("price_type", mapping[F.col("indicator")])
        .withColumn("hour_utc", F.date_trunc("hour", "ts_utc"))
        .groupBy("price_type", "hour_utc")
        .agg(
            F.avg("value").alias("price_eur_mwh"),
            F.count("*").alias("n_intervals"),
        )
    )
    return add_local_time(df, "hour_utc").select(
        "price_type", "hour_utc", "ts_local", "date_local", "price_eur_mwh", "n_intervals"
    )


def demand_daily(ree: DataFrame) -> DataFrame:
    """Daily national demand. Output: date_local, demand_mwh"""
    df = ree.filter((F.col("dataset") == "demand") & (F.col("indicator") == "Demand"))
    return add_local_time(df).select("date_local", F.col("value").alias("demand_mwh"))


def generation_daily(ree: DataFrame) -> DataFrame:
    """Daily generation per technology (long format).

    Output: date_local, technology, is_renewable, generation_mwh, generation_mwh_clipped
    `generation_mwh_clipped` floors negative values at 0: idle plants consume auxiliary power,
    which shows up as negative net generation and would distort shares.
    """
    df = ree.filter(F.col("dataset") == "generation_mix").filter(
        ~F.col("indicator").isin(list(GENERATION_EXCLUDE))
    )
    return add_local_time(df).select(
        "date_local",
        F.col("indicator").alias("technology"),
        (F.col("indicator_group") == "Renovable").alias("is_renewable"),
        F.col("value").alias("generation_mwh"),
        F.greatest(F.col("value"), F.lit(0.0)).alias("generation_mwh_clipped"),
    )


# --------------------------------------------------------------------------------------
# AEMET
# --------------------------------------------------------------------------------------


def _aemet_number(col: str) -> F.Column:
    """AEMET strings -> double. Decimal comma; 'Ip' (trace of rain, < 0.1 mm) -> 0.0;
    'Acum'/'Varias'/blank -> null."""
    c = F.trim(F.col(col))
    return (
        F.when(c == "Ip", F.lit(0.0))
        .when(c.rlike(r"^-?\d+(,\d+)?$"), F.regexp_replace(c, ",", ".").cast("double"))
        .otherwise(F.lit(None).cast("double"))
    )


def parse_aemet(bronze: DataFrame) -> DataFrame:
    """One row per (station, day), typed and deduplicated.

    Output: station_id, station_name, date_local, tmed, tmin, tmax, prec_mm, humidity_pct,
            wind_ms, tmed_filled, tmed_was_filled
    """
    rows = bronze.select(
        "ingested_at",
        F.explode(F.from_json("payload_json", "array<map<string,string>>")).alias("r"),
    ).select(
        "ingested_at",
        F.col("r")["indicativo"].alias("station_id"),
        F.col("r")["nombre"].alias("station_name"),
        F.to_date(F.col("r")["fecha"]).alias("date_local"),
        *[F.col("r")[k].alias(k) for k in ["tmed", "tmin", "tmax", "prec", "hrMedia", "velmedia"]],
    )
    typed = rows.select(
        "ingested_at",
        "station_id",
        "station_name",
        "date_local",
        _aemet_number("tmed").alias("tmed"),
        _aemet_number("tmin").alias("tmin"),
        _aemet_number("tmax").alias("tmax"),
        _aemet_number("prec").alias("prec_mm"),
        _aemet_number("hrMedia").alias("humidity_pct"),
        _aemet_number("velmedia").alias("wind_ms"),
    )
    filled = typed.withColumn(
        "tmed_filled", F.coalesce("tmed", (F.col("tmin") + F.col("tmax")) / 2)
    ).withColumn("tmed_was_filled", F.col("tmed").isNull() & F.col("tmed_filled").isNotNull())
    return latest_per_key(filled, ["station_id", "date_local"]).drop("ingested_at")


# Eurostat degree-day definitions (°C):
#   HDD = 18 - T when T <= 15, else 0        CDD = T - 21 when T >= 24, else 0
HDD_BASE, HDD_THRESHOLD = 18.0, 15.0
CDD_BASE, CDD_THRESHOLD = 21.0, 24.0


def weather_national_daily(spark: SparkSession, stations_daily: DataFrame) -> DataFrame:
    """Population-weighted national temperature + degree days.

    Weights are re-normalised over the stations that have data that day, so one missing
    station does not bias the average towards zero.
    Output: date_local, temp_c, n_stations, hdd, cdd
    """
    weights = spark.createDataFrame(
        [(k, float(v["weight"])) for k, v in AEMET_STATIONS.items()], "station_id string, w double"
    )
    t = F.col("temp_c")
    return (
        stations_daily.join(weights, "station_id")
        .filter(F.col("tmed_filled").isNotNull())
        .groupBy("date_local")
        .agg(
            (F.sum(F.col("tmed_filled") * F.col("w")) / F.sum("w")).alias("temp_c"),
            F.count("*").alias("n_stations"),
        )
        .withColumn("hdd", F.when(t <= HDD_THRESHOLD, F.lit(HDD_BASE) - t).otherwise(0.0))
        .withColumn("cdd", F.when(t >= CDD_THRESHOLD, t - F.lit(CDD_BASE)).otherwise(0.0))
    )


# --------------------------------------------------------------------------------------
# Data quality checks (fail loudly instead of writing bad data)
# --------------------------------------------------------------------------------------


class DataQualityError(AssertionError):
    pass


def check_unique(df: DataFrame, keys: list[str], name: str) -> None:
    dups = df.groupBy(*keys).count().filter("count > 1").count()
    if dups:
        raise DataQualityError(f"{name}: {dups} duplicate keys on {keys}")


def check_hours_per_day(prices: DataFrame, name: str) -> None:
    """Every local day must have 23, 24 or 25 hours (DST days have 23/25).

    The first and last day of each series are skipped: they can be partial by construction.
    """
    counts = prices.groupBy("price_type", "date_local").count()
    edges = prices.groupBy("price_type").agg(
        F.min("date_local").alias("first_day"), F.max("date_local").alias("last_day")
    )
    bad = (
        counts.join(edges, "price_type")
        .filter(
            (F.col("date_local") > F.col("first_day")) & (F.col("date_local") < F.col("last_day"))
        )
        .filter(~F.col("count").isin(23, 24, 25))
        .select("price_type", "date_local", "count")
    )
    n = bad.count()
    if n:
        sample = [tuple(r) for r in bad.limit(5).collect()]
        raise DataQualityError(f"{name}: {n} days with unexpected hour counts, e.g. {sample}")
