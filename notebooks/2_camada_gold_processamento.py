nome_storage_account = ""
container_name = ""
access_key = ""

path_silver_clientes = f"abfss://{container_name}@{nome_storage_account}.dfs.core.windows.net/silver/clientes_churn"
path_silver_uso = f"abfss://{container_name}@{nome_storage_account}.dfs.core.windows.net/silver/utilizacao_servico"

df_silver_clientes = spark.read.format("delta") \
    .option(f"fs.azure.account.key.{nome_storage_account}.dfs.core.windows.net", access_key) \
    .load(path_silver_clientes)

df_silver_uso = spark.read.format("delta") \
    .option(f"fs.azure.account.key.{nome_storage_account}.dfs.core.windows.net", access_key) \
    .load(path_silver_uso)

df_gold_churn = df_silver_clientes.join(
    df_silver_uso,
    on="id_cliente",
    how="inner"
)

print("Resultado consolidado para o time de Negócio/Data Science:")
display(df_gold_churn)

path_gold_churn = f"abfss://{container_name}@{nome_storage_account}.dfs.core.windows.net/gold/fato_clientes_churn"

df_gold_churn.write.format("delta") \
    .mode("overwrite") \
    .option(f"fs.azure.account.key.{nome_storage_account}.dfs.core.windows.net", access_key) \
    .save(path_gold_churn)

print("Tabela Fato de Churn salva na camada Gold com sucesso!")