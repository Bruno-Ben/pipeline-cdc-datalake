import random
from faker import Faker
import psycopg2
from psycopg2.extras import execute_values

fake = Faker("pt_BR")

connection = psycopg2.connect(
    host="localhost",
    port=5434,
    dbname="bigdata",
    user="admin",
    password="admin"
)
cursor = connection.cursor()

records = []
for _ in range(1000):
    nome_completo = fake.name()
    dt_cadastro = fake.date_between(start_date="-3y", end_date="today")
    
    qtd_compra = random.choice([0, random.randint(1, 50)])
    
    if qtd_compra == 0:
        total_gasto = 0.0
        dt_ultima_compra = None
    else:
        total_gasto = round(random.uniform(20.0, 200.0) * qtd_compra, 2)
        dt_ultima_compra = fake.date_time_between(start_date=dt_cadastro, end_date="now")
    
    records.append((nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra))

insert_query = """
INSERT INTO public.clientes_lake (nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra)
VALUES %s
"""

execute_values(cursor, insert_query, records)
connection.commit()

cursor.close()
connection.close()