from datetime import datetime, timedelta
import pandas as pd
import io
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
    dag_id='crm.bronze.ingestao_clientes',
    default_args=default_args,
    description='Gera dados sintéticos de clientes e faz a ingestão na camada Bronze ADLS Gen2',
    schedule=None,
    catchup=False,
    tags=['azure', 'bronze', 'churn'],
) as dag:

    @task()
    def gerar_dados_clientes():
        """Simula a geração de dados brutos de clientes (CRM)"""
        print("Gerando dados sintéticos de comportamento de clientes...")
        
        dados = {
            'id_cliente': [1001, 1002, 1003, 1004, 1005],
            'nome': ['Carlos Silva', 'Ana Souza', 'Marcos Lima', 'Julia Costa', 'Roberto Alves'],
            'tempo_contrato_meses': [12, 3, 24, 1, 36],
            'total_gasto_rs': [1200.50, 150.00, 3400.20, 89.90, 5000.00],
            'interacoes_suporte': [1, 5, 0, 4, 2],
            'cancelou': [0, 1, 0, 1, 0], # 1 significa Churn
            'data_registro': [datetime.now().strftime('%Y-%m-%d')] * 5
        }
        
        df = pd.DataFrame(dados)
        
        csv_buffer = io.StringIO()
        df.to_csv(csv_buffer, index=False)
        return csv_buffer.getvalue()

    @task()
    def fazer_upload_azure(csv_content: str):
        """Usa o WasbHook do Airflow para gravar o arquivo no ADLS Gen2"""
        CONTAINER_NAME = 'vortex'  
        FILE_PATH = 'bronze/clientes_churn_raw.csv'
        
        print(f"Conectando à Azure e enviando arquivo para: {FILE_PATH}...")
        
        hook = WasbHook(wasb_conn_id='azure_blob_default')
        
        hook.load_string(
            string_data=csv_content,
            container_name=CONTAINER_NAME,
            blob_name=FILE_PATH,
            overwrite=True
        )
        print("Upload concluído com sucesso!")

    conteudo_csv = gerar_dados_clientes()
    fazer_upload_azure(conteudo_csv)