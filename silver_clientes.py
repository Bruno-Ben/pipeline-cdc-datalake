import io
import os
from datetime import datetime
import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# 1. Configurações e Credenciais
# Lê de variáveis de ambiente ou utiliza os valores padrão do ambiente
S3_ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://localhost:9000")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "OQJMFP859AQZ6YSCVKIC")
AWS_SECRET_ACCESS_KEY = os.getenv(
    "AWS_SECRET_ACCESS_KEY", "qrjp4DK1R388qQuf8ck+nv492ynTKfuQhU2ODSr9"
)
BUCKET_NAME = "datalake"
PREFIX_BRONZE = "bronze/cdc/clientes_lake/"

# 6 colunas originais da tabela no PostgreSQL
COLUNAS_TABELA = [
    "id",
    "nome_completo",
    "dt_cadastro",
    "dt_ultima_compra",
    "total_gasto",
    "qtd_compra",
]


def main():
  print("[1/5] Conectando ao Alarik (S3)...")
  s3 = boto3.client(
      "s3",
      endpoint_url=S3_ENDPOINT,
      aws_access_key_id=AWS_ACCESS_KEY_ID,
      aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
      region_name="us-east-1",
      config=boto3.session.Config(s3={"addressing_style": "path"}),
  )

  print(
      f"[2/5] Listando arquivos no prefixo '{PREFIX_BRONZE}' com paginação..."
  )
  paginator = s3.get_paginator("list_objects_v2")
  arquivos_parquet = []

  for page in paginator.paginate(Bucket=BUCKET_NAME, Prefix=PREFIX_BRONZE):
    if "Contents" in page:
      for obj in page["Contents"]:
        key = obj["Key"]
        if key.endswith(".parquet"):
          arquivos_parquet.append(key)

  if not arquivos_parquet:
    print("Nenhum arquivo Parquet encontrado na camada Bronze. Encerrando.")
    return

  print(f" -> Encontrados {len(arquivos_parquet)} arquivo(s) Parquet.")

  print("[3/5] Lendo e concatenando os arquivos da Bronze...")
  dfs = []
  for key in arquivos_parquet:
    obj = s3.get_object(Bucket=BUCKET_NAME, Key=key)
    buf = io.BytesIO(obj["Body"].read())
    df_part = pd.read_parquet(buf)
    dfs.append(df_part)

  df_bronze = pd.concat(dfs, ignore_index=True)
  print(f" -> Total de eventos CDC carregados: {len(df_bronze)}")

  print("[4/5] Reconstruindo o estado atual (Deduplicação por LSN)...")
  # Ordena cronologicamente por LSN e ts_ms
  df_ordenado = df_bronze.sort_values(
      by=["lsn", "ts_ms"], ascending=True, na_position="first"
  )

  # Para cada ID, mantém apenas o último evento CDC ocorrido
  df_ultimo_estado = df_ordenado.drop_duplicates(subset=["id"], keep="last")

  # Descartar os IDs cujo último evento foi remoção ('d')
  df_silver = df_ultimo_estado[df_ultimo_estado["op"] != "d"].copy()

  # Garantir tipos de dados corretos e selecionar apenas as 6 colunas
  df_silver["id"] = df_silver["id"].astype(int)
  df_silver["qtd_compra"] = df_silver["qtd_compra"].fillna(0).astype(int)
  df_silver["total_gasto"] = df_silver["total_gasto"].fillna(0.0).astype(float)

  df_silver = df_silver[COLUNAS_TABELA].sort_values(by="id")

  print("[5/5] Gravando a camada Silver no Alarik...")
  dt_hoje = datetime.now().strftime("%Y-%m-%d")
  chave_silver = f"silver/clientes_lake/dt={dt_hoje}/clientes.parquet"

  tabela_silver = pa.Table.from_pandas(df_silver, preserve_index=False)
  buf_silver = io.BytesIO()
  pq.write_table(tabela_silver, buf_silver, compression="snappy")

  s3.put_object(
      Bucket=BUCKET_NAME, Key=chave_silver, Body=buf_silver.getvalue()
  )

  print(f"\nSucesso! Arquivo gravado em: {chave_silver}")
  print("=" * 60)
  print("RESULTADOS DA VALIDAÇÃO (CAMADA SILVER):")
  print(f"  Total de Linhas (COUNT) : {len(df_silver)}")
  print(f"  Soma Total Gasto (SUM)  : R$ {df_silver['total_gasto'].sum():.2f}")
  print("=" * 60)
  print("Agora execute no PostgreSQL para comparar:")
  print(
      "  SELECT COUNT(*), ROUND(SUM(total_gasto), 2) FROM"
      " public.clientes_lake;\n"
  )


if __name__ == "__main__":
  main()