nome_storage_account = ""
container_name = ""
access_key = ""

path_bronze_clientes = f"abfss://{container_name}@{nome_storage_account}.dfs.core.windows.net/bronze/clientes_churn_raw.csv"

df_clientes = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option(f"fs.azure.account.key.{nome_storage_account}.dfs.core.windows.net", access_key) \
    .load(path_bronze_clientes)

display(df_clientes)

path_bronze_uso = f"abfss://{container_name}@{nome_storage_account}.dfs.core.windows.net/bronze/utilizacao_servico_raw.csv"

df_uso = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option(f"fs.azure.account.key.{nome_storage_account}.dfs.core.windows.net", access_key) \
    .load(path_bronze_uso)

display(df_uso)

path_silver_clientes = f"abfss://{container_name}@{nome_storage_account}.dfs.core.windows.net/silver/clientes_churn"
path_silver_uso = f"abfss://{container_name}@{nome_storage_account}.dfs.core.windows.net/silver/utilizacao_servico"

df_clientes.write.format("delta") \
    .mode("overwrite") \
    .option(f"fs.azure.account.key.{nome_storage_account}.dfs.core.windows.net", access_key) \
    .save(path_silver_clientes)

df_uso.write.format("delta") \
    .mode("overwrite") \
    .option(f"fs.azure.account.key.{nome_storage_account}.dfs.core.windows.net", access_key) \
    .save(path_silver_uso)

print("Tabelas convertidas e salvas na camada Silver com sucesso!")