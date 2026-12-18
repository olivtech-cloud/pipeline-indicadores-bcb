# Databricks notebook source
import requests
from pyspark.sql import functions as F

TABELA = "workspace.default.indicadores_bcb"

def buscar_serie(codigo, nome, ultimos=20):
    url = f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados/ultimos/{ultimos}?formato=json"
    r = requests.get(url, timeout=30)
    r.raise_for_status()
    df = spark.createDataFrame(r.json())
    return (
        df.withColumn("data", F.to_date("data", "dd/MM/yyyy"))
          .withColumn(nome, F.col("valor").cast("double"))
          .drop("valor")
    )

# 1) carregar
df_selic = buscar_serie(11, "selic")
df_dolar = buscar_serie(1, "dolar")
df_novos = df_selic.join(df_dolar, on="data", how="inner")

# 2) checar qualidade (se algo falhar, o notebook para com erro)
total = df_novos.count()
assert total > 0, "Nenhuma linha veio da API"
assert df_novos.filter(F.col("selic").isNull() | F.col("dolar").isNull()).count() == 0, "Há nulos"
assert total == df_novos.select("data").distinct().count(), "Há datas duplicadas"
assert df_novos.filter(F.col("dolar") <= 0).count() == 0, "Dólar com valor inválido"

# 3) salvar: cria na 1ª vez, MERGE nas seguintes
if spark.catalog.tableExists(TABELA):
    df_novos.createOrReplaceTempView("novos")
    spark.sql(f"""
        MERGE INTO {TABELA} t USING novos n ON t.data = n.data
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
else:
    df_novos.write.format("delta").saveAsTable(TABELA)

print(spark.sql(f"SELECT COUNT(*) AS linhas, MIN(data) AS primeira, MAX(data) AS ultima FROM {TABELA}").first())

# COMMAND ----------

spark.sql("""
SELECT COUNT(*) AS linhas, COUNT(DISTINCT data) AS datas_distintas, MAX(data) AS ultima
FROM workspace.default.indicadores_bcb
""").show()

# COMMAND ----------

spark.sql("""
SELECT COUNT(*) AS linhas, COUNT(DISTINCT data) AS datas_distintas, MAX(data) AS ultima
FROM workspace.default.indicadores_bcb
""").show()