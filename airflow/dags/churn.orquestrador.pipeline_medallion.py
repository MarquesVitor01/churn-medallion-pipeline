from datetime import datetime, timedelta
import time
from airflow import DAG
from airflow.decorators import task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

DEFAULT_ARGS = {
    'owner': 'vitor_data_eng',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id='churn.orquestrador.pipeline_medallion',
    default_args=DEFAULT_ARGS,
    description='Orquestrador Mestre: Dispara as ingestões Bronze e simula o Databricks.',
    schedule=None,
    catchup=False,
    tags=['analytics', 'databricks', 'orquestrador'], 
) as dag:

    disparar_ingestao_clientes = TriggerDagRunOperator(
        task_id='disparar_ingestao_clientes',
        trigger_dag_id='crm.bronze.ingestao_clientes',
        wait_for_completion=True,
        poke_interval=15
    )

    disparar_ingestao_uso = TriggerDagRunOperator(
        task_id='disparar_ingestao_uso',
        trigger_dag_id='telemetria.bronze.ingestao_uso',
        wait_for_completion=True,
        poke_interval=15
    )

    @task(task_id='processar_camada_silver')
    def rodar_databricks_silver():
        """Sinaliza ao Databricks para rodar o notebook '1_camada_silver_processamento'"""
        print("Enviando comando via API para o Cluster Databricks...")
        print("Executando Spark Notebook Silver com dados reais salvos na Bronze...")
        time.sleep(5)
        print("Databricks confirmou: Camada Silver processada com sucesso!")

    @task(task_id='processar_camada_gold')
    def rodar_databricks_gold():
        """Sinaliza ao Databricks para rodar o notebook '2_camada_gold_processamento'"""
        print("Executando Spark SQL Gold para unificar as tabelas Delta de Churn...")
        time.sleep(5)
        print("Databricks confirmou: Tabela Fato Gold updated na Azure!")

    [disparar_ingestao_clientes, disparar_ingestao_uso] >> rodar_databricks_silver() >> rodar_databricks_gold()