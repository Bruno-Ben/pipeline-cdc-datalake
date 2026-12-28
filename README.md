# Pipeline de Dados em Tempo Real (PostgreSQL → Kafka → Data Lake)

Captura automaticamente inserções, atualizações e exclusões feitas em um banco **PostgreSQL**, processa esses eventos em tempo real e salva os resultados organizados em um Data Lake compatível com S3.

## Como o fluxo funciona
1. **PostgreSQL + Debezium:** detecta cada mudança na tabela `clientes_lake` e publica um evento no **Apache Kafka**.
2. **Camada Bronze (`g1_pipeline.py`):** o **PyFlink** lê os eventos do Kafka em janelas de 30 segundos e salva os registros brutos em arquivos Parquet.
3. **Camada Silver (`silver_clientes.py`):** lê a camada Bronze, mantém apenas a versão mais recente de cada cliente, remove os deletados e grava a tabela final pronta para consulta.

## Arquivos principais
- `sql/`: criação da tabela, replicação e operações de teste.
- `debezium/connector.json`: configuração do conector do PostgreSQL.
- `gerar_dados.py` e `gerar_operacoes.py`: scripts para popular e simular alterações no banco.
- `g1_pipeline.py`: processamento contínuo para a camada Bronze.
- `silver_clientes.py`: consolidação da camada Silver (lê `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID` e `AWS_SECRET_ACCESS_KEY` das variáveis de ambiente).
