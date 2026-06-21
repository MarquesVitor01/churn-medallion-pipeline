from datetime import datetime, timedelta
import pandas as pd
import io
import random
from airflow import DAG
from airflow.decorators import task
from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

default_args = {
    'owner': 'vitor_data_eng',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='telemetria.bronze.ingestao_uso',
    default_args=default_args,
    description='Gera dados de uso diário dos clientes e envia para a camada Bronze',
    schedule=None,
    catchup=False,
    tags=['azure', 'bronze', 'uso'],
) as dag:

    @task()
    def gerar_dados_uso():
        """Simula logs de uso do sistema pelos mesmos clientes"""
        print("Gerando dados sintéticos de utilização do serviço...")
        
        dados = {
            'id_cliente': [1001, 1002, 1003, 1004, 1005],
            'sessoes_por_mes': [25, 2, 45, 1, 18],          
            'minutos_utilizados': [1500, 10, 3200, 5, 900],
            'suporte_fechado_satisfacao': [5, 1, 4, 2, 4], 
            'data_atualizacao': [datetime.now().strftime('%Y-%m-%d')] * 5
        }
        
        df = pd.DataFrame(dados)
        
        csv_buffer = io.StringIO()
        df.to_csv(csv_buffer, index=False)
        return csv_buffer.getvalue()

    @task()
    def fazer_upload_uso_azure(csv_content: str):
        """Envia o arquivo de uso para uma pasta diferente dentro da camada Bronze"""
        CONTAINER_NAME = 'vortex'  
        FILE_PATH = 'bronze/utilizacao_servico_raw.csv'
        
        print(f"Conectando à Azure e enviando arquivo para: {FILE_PATH}...")
        
        hook = WasbHook(wasb_conn_id='azure_blob_default')
        
        hook.load_string(
            string_data=csv_content,
            container_name=CONTAINER_NAME,
            blob_name=FILE_PATH,
            overwrite=True
        )
        print("Upload dos dados de uso concluído com sucesso!")

    conteudo_csv = gerar_dados_uso()
    fazer_upload_uso_azure(conteudo_csv)