from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def add_risk_scoring(df: DataFrame) -> DataFrame:
    history_eligible = F.col("tenure_in_months") >= F.lit(3)

    prior_data_avg = (
        F.col("data_usage_gb_3m").cast("double") - F.col("data_usage_gb_1m").cast("double")
    ) / F.lit(2.0)
    data_trend = F.when(
        prior_data_avg.isNull() | (prior_data_avg == 0.0),
        F.lit(None).cast("double"),
    ).otherwise(F.col("data_usage_gb_1m").cast("double") / prior_data_avg)

    eligible_trend = F.when(history_eligible, data_trend).otherwise(F.lit(None).cast("double"))
    drop_25 = history_eligible & eligible_trend.isNotNull() & (eligible_trend < F.lit(0.75))
    drop_50 = history_eligible & eligible_trend.isNotNull() & (eligible_trend < F.lit(0.50))
    drop_75 = history_eligible & eligible_trend.isNotNull() & (eligible_trend < F.lit(0.25))

    many_calls = F.col("customer_service_calls_1m") >= F.lit(2)

    behaviour_state = (
        F.when(many_calls & drop_50, F.lit("Severe"))
        .when(many_calls & drop_25, F.lit("Both"))
        .when(((many_calls & ~drop_25) | (~many_calls & drop_25)), F.lit("One signal"))
        .otherwise(F.lit("Calm"))
    )

    support_pts = (
        F.when(F.col("customer_service_calls_1m") >= F.lit(5), F.lit(25))
        .when(F.col("customer_service_calls_1m") == F.lit(4), F.lit(20))
        .when(F.col("customer_service_calls_1m") == F.lit(3), F.lit(15))
        .when(F.col("customer_service_calls_1m") == F.lit(2), F.lit(10))
        .otherwise(F.lit(0))
    )
    support_code = (
        F.when(F.col("customer_service_calls_1m") >= F.lit(5), F.lit("CS_5P(+25)"))
        .when(F.col("customer_service_calls_1m") == F.lit(4), F.lit("CS_4(+20)"))
        .when(F.col("customer_service_calls_1m") == F.lit(3), F.lit("CS_3(+15)"))
        .when(F.col("customer_service_calls_1m") == F.lit(2), F.lit("CS_2(+10)"))
        .otherwise(F.lit(""))
    )

    purchases_pts = (
        F.when(history_eligible & (F.col("purchases_3m") == F.lit(0)), F.lit(20))
        .otherwise(F.lit(0))
    )
    purchases_reason = F.when(purchases_pts > 0, F.lit("NO_PURCHASES_3M(+20)")).otherwise(F.lit(""))

    data_drop_pts = (
        F.when(drop_75, F.lit(30))
        .when(drop_50, F.lit(20))
        .when(drop_25, F.lit(15))
        .otherwise(F.lit(0))
    )
    data_drop_reason = (
        F.when(drop_75, F.lit("DATA_DROP_75(+30)"))
        .when(drop_50, F.lit("DATA_DROP_50(+20)"))
        .when(drop_25, F.lit("DATA_DROP_25(+15)"))
        .otherwise(F.lit(""))
    )

    contract_pts = (
        F.when(F.col("contract") == F.lit("Month-to-Month"), F.lit(5))
        .otherwise(F.lit(0))
    )
    contract_reason = F.when(contract_pts > 0, F.lit("CONTRACT_M2M(+5)")).otherwise(F.lit(""))

    offer_pts = (
        F.when(F.col("offer") == F.lit("Offer E"), F.lit(10))
        .otherwise(F.lit(0))
    )
    offer_reason = F.when(offer_pts > 0, F.lit("OFFER_E(+10)")).otherwise(F.lit(""))

    t = F.col("tenure_in_months")
    tenure_beh_pts = (
        F.when((t >= 0) & (t <= 6),
               F.when(behaviour_state == "Severe", F.lit(35))
               .when(behaviour_state == "Both", F.lit(25))
               .when(behaviour_state == "One signal", F.lit(15))
               .otherwise(F.lit(5)))
        .when((t >= 7) & (t <= 12),
               F.when(behaviour_state == "Severe", F.lit(25))
               .when(behaviour_state == "Both", F.lit(20))
               .when(behaviour_state == "One signal", F.lit(10))
               .otherwise(F.lit(0)))
        .when((t >= 13) & (t <= 24),
               F.when(behaviour_state == "Severe", F.lit(20))
               .when(behaviour_state == "Both", F.lit(15))
               .when(behaviour_state == "One signal", F.lit(5))
               .otherwise(F.lit(0)))
        .when((t >= 25) & (t <= 48),
               F.when(behaviour_state == "Severe", F.lit(15))
               .when(behaviour_state == "Both", F.lit(10))
               .when(behaviour_state == "One signal", F.lit(0))
               .otherwise(F.lit(-5)))
        .otherwise(
               F.when(behaviour_state == "Severe", F.lit(10))
               .when(behaviour_state == "Both", F.lit(5))
               .when(behaviour_state == "One signal", F.lit(0))
               .otherwise(F.lit(-10)))
    )

    tenure_beh_reason = F.when(
        tenure_beh_pts > 0,
        F.concat(F.lit("TENURE_BEH(+"), tenure_beh_pts.cast("string"), F.lit(")")),
    ).when(
        tenure_beh_pts < 0,
        F.concat(F.lit("TENURE_BEH("), tenure_beh_pts.cast("string"), F.lit(")")),
    ).otherwise(F.lit(""))

    referrals_pts = (
        F.when(F.col("number_of_referrals") >= F.lit(4), F.lit(-20))
        .otherwise(F.lit(0))
    )
    referrals_reason = F.when(referrals_pts < 0, F.lit("REFERRALS_4P(-20)")).otherwise(F.lit(""))

    tech_support_pts = (
        F.when(
            (F.col("premium_tech_support") == F.lit("Yes"))
            & (F.col("contract") == F.lit("Month-to-Month")),
            F.lit(-10),
        ).otherwise(F.lit(0))
    )
    tech_support_reason = F.when(tech_support_pts < 0, F.lit("TECH_SUPPORT_M2M(-10)")).otherwise(F.lit(""))

    raw_sum = (
        support_pts
        + purchases_pts
        + data_drop_pts
        + contract_pts
        + offer_pts
        + tenure_beh_pts
        + referrals_pts
        + tech_support_pts
    )

    risk_score_expr = F.greatest(F.lit(0), raw_sum).cast("int")

    risk_level_expr = (
        F.when(risk_score_expr >= F.lit(80), F.lit("critical"))
        .when(risk_score_expr >= F.lit(60), F.lit("high"))
        .when(risk_score_expr >= F.lit(30), F.lit("medium"))
        .otherwise(F.lit("low"))
    )

    return (
        df.withColumn("_support_code", support_code)
        .withColumn("_purchases_reason", purchases_reason)
        .withColumn("_data_drop_reason", data_drop_reason)
        .withColumn("_contract_reason", contract_reason)
        .withColumn("_offer_reason", offer_reason)
        .withColumn("_tenure_beh_reason", tenure_beh_reason)
        .withColumn("_referrals_reason", referrals_reason)
        .withColumn("_tech_support_reason", tech_support_reason)
        .withColumn(
            "risk_reasons",
            F.concat_ws(
                ";",
                F.expr(
                    "filter(array("
                    "_support_code, _purchases_reason, _data_drop_reason, "
                    "_contract_reason, _offer_reason, _tenure_beh_reason, "
                    "_referrals_reason, _tech_support_reason), x -> x is not null and length(x) > 0)"
                ),
            ),
        )
        .drop(
            "_support_code",
            "_purchases_reason",
            "_data_drop_reason",
            "_contract_reason",
            "_offer_reason",
            "_tenure_beh_reason",
            "_referrals_reason",
            "_tech_support_reason",
        )
        .withColumn("risk_score", risk_score_expr)
        .withColumn("risk_level", risk_level_expr)
    )

