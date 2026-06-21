# Churn Medallion Pipeline 🌪️💼

Pipeline fim-a-fim de Engenharia de Dados para previsão e análise de Churn de clientes. O projeto implementa uma arquitetura **Data Lakehouse (Medallion)** utilizando **Apache Airflow 3.0** para orquestração e **Databricks (PySpark/Delta Lake)** para o processamento de dados em larga escala, armazenando tudo nativamente no **Azure Data Lake Storage Gen2**.

---

## 🏗️ Arquitetura do Projeto

O fluxo de dados segue os princípios da arquitetura de medalhão, garantindo qualidade, governança e isolamento das etapas de processamento:

```mermaid
graph LR
    %% Configuração de Estilos e Cores
    classDef crm fill:#4A90E2,stroke:#357ABD,stroke-width:2px,color:#fff;
    classDef telemetria fill:#5C6BC0,stroke:#3F51B5,stroke-width:2px,color:#fff;
    classDef airflow fill:#E0F2FE,stroke:#0284C7,stroke-width:2px,color:#0369A1;
    classDef azure fill:#FEF3C7,stroke:#D97706,stroke-width:2px,color:#92400E;
    classDef databricks fill:#FFEDD5,stroke:#EA580C,stroke-width:2px,color:#9A3412;

    %% Nós do Fluxo
    CRM["🗂️ CRM (Clientes)"]:::crm
    TEL["📊 Telemetria (Uso)"]:::telemetria
  
    AF1["💨 Airflow Ingestão"]:::airflow
    AF2["💨 Airflow Ingestão"]:::airflow
  
    BRONZE["💾 ADLS Gen2: Bronze (CSV)"]:::azure
    SILVER["✨ Databricks: Silver (Delta)"]:::databricks
    GOLD["🏆 Databricks: Gold (Fato Churn)"]:::databricks

    %% Conexões e Direcionamento
    CRM --> AF1 --> BRONZE
    TEL --> AF2 --> BRONZE
    BRONZE --> SILVER --> GOLD
```

1. **Camada Bronze (Raw):** O Apache Airflow gera os dados sintéticos de comportamento (CRM) e utilização do sistema (Telemetria) e faz o upload dos arquivos brutos `.csv` para o container `vortex` na Azure.
2. **Camada Silver (Cleaned):** O Databricks faz a leitura dos CSVs brutos, aplica tipagem estrita, limpeza e remove inconsistências, salvando os dados isolados no formato otimizado **Delta Lake**.
3. **Camada Gold (Analytics):** O Databricks executa um Spark SQL Join unificando o histórico cadastral com as métricas de uso, gerando uma tabela Fato consolidada pronta para consumo por times de Data Science e Dashboards (Power BI).

---

## 📂 Estrutura do Repositório

```text
churn-medallion-pipeline/
├── airflow/
│   ├── dags/
│   │   ├── crm.bronze.ingestao_clientes.py       # Ingestão de dados cadastrais (CRM)
│   │   ├── telemetria.bronze.ingestao_uso.py      # Ingestão de dados de uso diário (Logs)
│   │   └── churn.orquestrador.pipeline_medallion.py # Orquestrador Mestre (Gatilho)
│   └── docker-compose.yaml                        # Infraestrutura local do Airflow 3.0
├── databricks/
│   ├── 1_camada_silver_processamento.py           # Notebook Spark de limpeza (Silver)
│   └── 2_camada_gold_processamento.py             # Notebook Spark de modelagem (Gold)
├── .gitignore
└── README.md
```
