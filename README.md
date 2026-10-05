README.md
# Pipeline CDC: PostgreSQL -> Debezium -> Kafka -> PyFlink -> Alarik Data Lake

## Integrantes
- Bruno

## Arquitetura
- **Banco Operacional:** PostgreSQL 17 (Replicação Lógica / pgoutput)
- **CDC:** Debezium Connector
- **Mensageria:** Apache Kafka (KafBat UI)
- **Processamento Contínuo:** Apache Flink (PyFlink com janelas de 30s)
- **Data Lake (S3-compatible):** Alarik
  - **Bronze:** Eventos CDC brutos em Parquet (Snappy), particionados por data (`dt=YYYY-MM-DD`).
  - **Silver:** Reconstrução de estado (deduplicação por LSN, descarte de deleções `op=d`), salvando apenas os dados consolidados da tabela.

## Como Executar
1. Inicializar o ambiente Docker (`docker compose up -d`).
2. Criar tabela e publicação (`sql/01_tabela.sql` e `sql/02_replicacao.sql`).
3. Carregar dados iniciais (`python gerar_dados.py`).
4. Criar o conector no Kafka Connect com a configuração em `debezium/connector.json`.
5. Submeter o job no Flink (`docker exec -it flink-jobmanager flink run -d -py /opt/flink/g1_pipeline.py`).
6. Executar operações incrementais (`sql/03_operacoes.sql`).
7. Rodar a camada Silver (`python silver_clientes.py`).