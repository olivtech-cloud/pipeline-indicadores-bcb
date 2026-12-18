# Databricks notebook source
import requests
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pyspark.sql import functions as F
from pyspark.sql.window import Window

HOJE = datetime.now(ZoneInfo("America/Sao_Paulo")).date()

def buscar_periodo(codigo, nome, inicio, fim):
    url = (f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
           f"?formato=json&dataInicial={inicio:%d/%m/%Y}&dataFinal={fim:%d/%m/%Y}")
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    dados = r.json()
    assert len(dados) > 0, f"Série {codigo} veio vazia"
    return (spark.createDataFrame(dados)
            .withColumn("data", F.to_date("data", "dd/MM/yyyy"))
            .withColumn(nome, F.col("valor").cast("double"))
            .drop("valor")
            .filter(F.col("data") <= F.lit(HOJE)))   # nunca guardar o futuro

def mesclar(df, tabela):
    df.createOrReplaceTempView("novos")
    spark.sql(f"""MERGE INTO {tabela} t USING novos n ON t.data = n.data
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

# 1) atualizar a Selic meta a partir da última data guardada (com folga de 30 dias)
ultima_meta = spark.table("workspace.default.selic_meta").agg(F.max("data")).first()[0]
mesclar(buscar_periodo(432, "selic_meta", ultima_meta - timedelta(days=30), HOJE),
        "workspace.default.selic_meta")

# 2) atualizar o IPCA (janela de 14 meses, pra revisões e mês novo)
mesclar(buscar_periodo(433, "ipca_mensal", HOJE - timedelta(days=420), HOJE),
        "workspace.default.ipca_mensal")

# 3) reconstruir a gold
base = spark.table("workspace.default.indicadores_bcb")
meta = spark.table("workspace.default.selic_meta")

w12 = Window.orderBy("data").rowsBetween(-11, 0)
ipca = (spark.table("workspace.default.ipca_mensal")
    .withColumn("meses", F.count("ipca_mensal").over(w12))
    .withColumn("fator", F.exp(F.sum(F.log(1 + F.col("ipca_mensal") / 100)).over(w12)))
    .withColumn("ipca_12m", F.when(F.col("meses") == 12, F.round((F.col("fator") - 1) * 100, 2)))
    .select(F.col("data").alias("mes_ipca"), "ipca_12m"))

cruzado = (base.join(meta, on="data", how="inner")
    .withColumn("mes_ipca", F.add_months(F.trunc("data", "MM"), -1))
    .join(ipca, on="mes_ipca", how="left")
    .withColumn("juro_real",
        F.round(((1 + F.col("selic_meta") / 100) / (1 + F.col("ipca_12m") / 100) - 1) * 100, 2))
    .select("data", "dolar", "selic_meta", "ipca_12m", "juro_real"))

# checagem: a gold não pode perder dias da base
assert cruzado.count() == base.count(), "A gold perdeu dias em relação à base"
cruzado.write.format("delta").mode("overwrite").saveAsTable("workspace.gold.indicadores_diarios")

ultimo = cruzado.agg(F.max("data")).first()[0]
mesmo_periodo = cruzado.filter(
    (F.month("data") < ultimo.month) |
    ((F.month("data") == ultimo.month) & (F.dayofmonth("data") <= ultimo.day)))

(mesmo_periodo.groupBy(F.year("data").alias("ano"))
    .agg(F.count("*").alias("dias"),
         F.round(F.avg("dolar"), 2).alias("dolar_medio"),
         F.round(F.avg("selic_meta"), 2).alias("selic_meta_media"),
         F.round(F.avg("juro_real"), 2).alias("juro_real_medio"))
    .write.format("delta").mode("overwrite").saveAsTable("workspace.gold.resumo_anual"))

print("Hoje (Brasília):", HOJE)
spark.sql("""
SELECT 'indicadores_bcb' AS tabela, COUNT(*) AS linhas, MAX(data) AS ultima FROM workspace.default.indicadores_bcb
UNION ALL SELECT 'selic_meta', COUNT(*), MAX(data) FROM workspace.default.selic_meta
UNION ALL SELECT 'gold.indicadores_diarios', COUNT(*), MAX(data) FROM workspace.gold.indicadores_diarios
""").show(truncate=False)