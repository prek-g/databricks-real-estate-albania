import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *
import math
from pyspark.sql.window import Window

@dlt.view (
    name = "original_table"
)

@dlt.expect_all_or_drop({"rule" : "listing_id IS NOT NULL"})

def original_table():
    df = (spark.readStream
        .format("delta")
        .load("/Volumes/workspace/bronze/bronze_volume/real_estate/merrjep/query/")
    )
    return df


@dlt.table(
    name = "trans1_table"
)

def trans1_table():
    df = dlt.read_stream("original_table")

    df = (
        df.filter(~(col("price").isNull() & col("area_m2").isNull()))
        .filter(~(col("listing_type").isin("Jepet me qera", "Kërkohet me qera")))
        .withColumn("price", when(col("currency")=="LEK",col("price")*0.010).otherwise(col("price")))
        .withColumn("currency", when(col("currency")=="LEK",lit("EUR")).otherwise(col("currency")))
        .withColumn("rooms", ceil(regexp_replace(col("rooms"), ",", ".").cast(DoubleType())).cast(IntegerType()))
        .withColumn("area_m2", regexp_replace(col("area_m2"), " m2","").cast(DoubleType()))
    )

    return df

@dlt.table(
    name = "trans2_table"
)
def trans2_table():
    df = dlt.read("trans1_table")

    month_map = {
    'jan': '01',
    'shk': '02',
    'mar': '03',
    'pri': '04',
    'maj': '05',
    'qer': '06',
    'korr': '07',
    'gush': '08',
    'sht': '09',
    'tet': '10',
    'nën': '11',
    'dhj': '12'
    }

    expr_col = trim(col("published_date"))
    for alb, num in month_map.items():
        expr_col = regexp_replace(expr_col, alb, num)

    # Use try_to_date to tolerate invalid input

    df =  df.withColumn("published_date", to_date(expr_col, "MM dd yyyy"))

    bounds = df.select(
        percentile_approx("price", [0.25, 0.75]).alias("p_quant"),
        percentile_approx("area_m2", [0.25, 0.75]).alias("a_quant")
    ).select(
        (lit(20000)).alias("p_low"),
        (col("p_quant")[1] + 5.0 * (col("p_quant")[1] - col("p_quant")[0])).alias("p_high"),
        (col("a_quant")[0] - 0.15 * (col("a_quant")[1] - col("a_quant")[0])).alias("a_low"),
        (col("a_quant")[1] + 5.0 * (col("a_quant")[1] - col("a_quant")[0])).alias("a_high")
    )

    df = df.crossJoin(broadcast(bounds)) \
            .filter((col("price").between(col("p_low"), col("p_high"))) & 
                     (col("area_m2").between(col("a_low"), col("a_high")))) \
            .drop("p_low", "p_high", "a_low", "a_high")
            
    return df

@dlt.table(name="joined_table")
def joined_table():
    df = dlt.read("trans2_table")
    
    price_sqm = df.groupBy("city").agg(ceil(avg("price")/avg("area_m2")).alias("price_per_sqm"))

    df = df.join(price_sqm, on="city", how="left") \
           .withColumn("price", when(col("price").isNull(), ceil(col("price_per_sqm")*col("area_m2"))).otherwise(col("price"))) \
           .withColumn("area_m2", when(col("area_m2").isNull(), ceil(col("price")/col("price_per_sqm"))).otherwise(col("area_m2")))

    boundaries = df.select(
        percentile_approx("price_per_sqm", [0.25, 0.75]).alias("sqm_quant")
    ).select(
        (col("sqm_quant")[0] - 6.0*(col("sqm_quant")[1] - col("sqm_quant")[0])).alias("sqm_low"),
        (col("sqm_quant")[1] + 6.0*(col("sqm_quant")[1] - col("sqm_quant")[0])).alias("sqm_high")
        )

    df = df.crossJoin(broadcast(boundaries))\
        .filter(col("price_per_sqm").between(col("sqm_low"), col("sqm_high")))\
        .drop("sqm_low", "sqm_high")
        
    return df

@dlt.table(
    name = "real_estate"
)
def real_estate():
    df = spark.readStream.table("joined_table")
    return df
    