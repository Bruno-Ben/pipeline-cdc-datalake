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

1. **Subir a infraestrutura Docker:**
   ```bash
   docker compose up -d
   ```

2. **Instalar dependências adicionais no cluster Flink:**
   ```bash
   docker exec -it flink-jobmanager pip install boto3
   docker exec -it flink-taskmanager pip install boto3
   ```

3. **Criar a tabela e a replicação lógica no PostgreSQL:**
   ```bash
   docker cp sql/01_tabela.sql postgres:/tmp/01_tabela.sql
   docker cp sql/02_replicacao.sql postgres:/tmp/02_replicacao.sql
   docker exec -it postgres psql -U admin -d bigdata -f /tmp/01_tabela.sql
   docker exec -it postgres psql -U admin -d bigdata -f /tmp/02_replicacao.sql
   ```

4. **Gerar a carga inicial de dados (1.000 registros):**
   ```bash
   pip install -r requirements.txt
   python gerar_dados.py
   ```

5. **Criar o conector Debezium no Kafka Connect:**
   - Aceder ao KafBat UI (`http://localhost:8085`) em **Kafka Connect** -> **Create Connector**.
   - Criar o conector utilizando a configuração presente em `debezium/connector.json`.

6. **Submeter o job PyFlink (Kafka -> Camada Bronze):**
   ```bash
   docker cp g1_pipeline.py flink-jobmanager:/opt/flink/g1_pipeline.py
   docker exec -it flink-jobmanager flink run -d -py /opt/flink/g1_pipeline.py
   ```

7. **Executar operações incrementais de teste:**
   ```bash
   python gerar_operacoes.py
   docker cp sql/03_operacoes.sql postgres:/tmp/03_operacoes.sql
   docker exec -it postgres psql -U admin -d bigdata -f /tmp/03_operacoes.sql
   ```

8. **Processar a Camada Silver e validar:**
   ```bash
   python silver_clientes.py
   docker exec -it postgres psql -U admin -d bigdata -c "SELECT COUNT(*), ROUND(SUM(total_gasto), 2) FROM public.clientes_lake;"
   ```
