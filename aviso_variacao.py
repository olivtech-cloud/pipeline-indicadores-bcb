# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

TABELA = "workspace.default.indicadores_bcb"
LIMITE = 4.0

w = Window.orderBy("data")
ultimo = (
    spark.table(TABELA)
    .withColumn("dolar_anterior", F.lag("dolar").over(w))
    .withColumn("variacao_pct", F.round((F.col("dolar") / F.col("dolar_anterior") - 1) * 100, 2))
    .orderBy(F.col("data").desc())
    .first()
)

if ultimo["variacao_pct"] is not None and abs(ultimo["variacao_pct"]) >= LIMITE:
    raise Exception(
        f"AVISO DE VARIAÇÃO: dólar variou {ultimo['variacao_pct']}% em {ultimo['data']}. "
        "Os dados JÁ foram salvos na tabela. Conferir em outra fonte."
    )
else:
    print(f"Variação diária dentro do esperado ({ultimo['variacao_pct']}% em {ultimo['data']})")