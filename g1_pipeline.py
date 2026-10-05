import io
import json
import os
import time
from datetime import date, datetime, timedelta
import zoneinfo

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from pyflink.common import SimpleStringSchema, Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.datastream.window import TumblingProcessingTimeWindows, Time


class GravaParquetS3(ProcessWindowFunction):
    def open(self, ctx):
        # Leitura estrita de credenciais das variáveis de ambiente
        self.s3 = boto3.client(
            "s3",
            endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://alarik:8080"),
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
            region_name=os.getenv("AWS_REGION", "us-east-1"),
            config=boto3.session.Config(s3={"addressing_style": "path"})
        )

    def process(self, key, context, elementos):
        eventos = list(elementos)
        if not eventos:
            return

        # Monta a tabela PyArrow em memória
        tabela = pa.Table.from_pylist(eventos)

        # Serializa para Parquet com compressão snappy
        buf = io.BytesIO()
        pq.write_table(tabela, buf, compression="snappy")

        epoch_ms = int(time.time() * 1000)
        chave = f"bronze/cdc/clientes_lake/dt={key}/eventos-{epoch_ms}.parquet"

        # Envia o ficheiro para o bucket datalake no Alarik
        self.s3.put_object(
            Bucket="datalake",
            Key=chave,
            Body=buf.getvalue()
        )

        yield chave


def converter_date(val):
    if val is None:
        return None
    if isinstance(val, int):
        return (date(1970, 1, 1) + timedelta(days=val)).isoformat()
    return str(val)


def converter_timestamp(val):
    if val is None:
        return None
    if isinstance(val, (int, float)):
        # Converte microssegundos para timestamp no fuso de São Paulo
        dt_utc = datetime.fromtimestamp(val / 1_000_000.0, tz=zoneinfo.ZoneInfo("UTC"))
        dt_sp = dt_utc.astimezone(zoneinfo.ZoneInfo("America/Sao_Paulo"))
        return dt_sp.strftime("%Y-%m-%d %H:%M:%S")
    return str(val)


def extrair_evento(payload_str):
    try:
        data = json.loads(payload_str)
        payload = data.get("payload", data)

        op = payload.get("op")
        ts_ms = payload.get("ts_ms")
        source = payload.get("source", {})
        lsn = source.get("lsn")

        # Trata payload c/u/r vs d (delete)
        if op == "d":
            registro = payload.get("before", {})
        else:
            registro = payload.get("after", {})

        if not registro:
            return None

        # Data do evento para a partição (America/Sao_Paulo)
        if ts_ms:
            dt_obj = datetime.fromtimestamp(ts_ms / 1000.0, tz=zoneinfo.ZoneInfo("America/Sao_Paulo"))
            dt = dt_obj.strftime("%Y-%m-%d")
        else:
            dt = datetime.now(zoneinfo.ZoneInfo("America/Sao_Paulo")).strftime("%Y-%m-%d")

        return {
            "op": str(op) if op else None,
            "lsn": int(lsn) if lsn is not None else None,
            "ts_ms": int(ts_ms) if ts_ms is not None else None,
            "id": int(registro["id"]) if registro.get("id") is not None else None,
            "nome_completo": str(registro["nome_completo"]) if registro.get("nome_completo") is not None else None,
            "dt_cadastro": converter_date(registro.get("dt_cadastro")),
            "dt_ultima_compra": converter_timestamp(registro.get("dt_ultima_compra")),
            "total_gasto": float(registro["total_gasto"]) if registro.get("total_gasto") is not None else None,
            "qtd_compra": int(registro["qtd_compra"]) if registro.get("qtd_compra") is not None else None,
            "dt": dt
        }
    except Exception:
        return None


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    kafka_props = {
        "bootstrap.servers": "kafka:9092",
        "group.id": "g1_bronze_consumer"
    }

    # Tópico verificado no KafBat UI
    topico_kafka = "cdc.public.clientes_lake"

    kafka_consumer = FlinkKafkaConsumer(
        topics=topico_kafka,
        deserialization_schema=SimpleStringSchema(),
        properties=kafka_props
    )
    kafka_consumer.set_start_from_earliest()

    ds = env.add_source(kafka_consumer)

    # Filtragem e enriquecimento
    ds_processed = ds.map(extrair_evento).filter(lambda x: x is not None)

    # Janela de 30 segundos particionada por dt
    ds_processed \
        .key_by(lambda x: x["dt"]) \
        .window(TumblingProcessingTimeWindows.of(Time.seconds(30))) \
        .process(GravaParquetS3(), output_type=Types.STRING()) \
        .print()

    env.execute("G1_Pipeline_Bronze_Lake")


if __name__ == "__main__":
    main()