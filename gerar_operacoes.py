import os
import random
from datetime import datetime, timedelta
from faker import Faker

fake = Faker("pt_BR")


def main():
  os.makedirs("sql", exist_ok=True)
  arquivo_sql = "sql/03_operacoes.sql"

  queries = []
  queries.append("-- =============================================")
  queries.append("-- ETAPA 5: OPERAÇÕES INCREMENTAIS CDC")
  queries.append("-- =============================================\n")

  # -------------------------------------------------------------
  # 1. NO MÍNIMO 50 INSERTS (Faremos 60)
  # -------------------------------------------------------------
  queries.append("-- 1. INSERTs (60 novos registros)")
  for _ in range(60):
    nome = fake.name().replace("'", "''")
    dt_cad = fake.date_between(start_date="-2y", end_date="-30d")
    qtd = random.randint(0, 20)
    if qtd == 0:
      total = 0.0
      dt_ult = "NULL"
    else:
      total = round(random.uniform(50.0, 5000.0), 2)
      dias_depois = random.randint(0, 25)
      dt_ult_val = dt_cad + timedelta(days=dias_depois)
      dt_ult = f"'{dt_ult_val} 14:30:00'"

    sql_ins = (
        f"INSERT INTO public.clientes_lake (nome_completo, dt_cadastro,"
        " dt_ultima_compra, total_gasto, qtd_compra) VALUES ('{nome}',"
        f" '{dt_cad}', {dt_ult}, {total:.2f}, {qtd});"
    )
    queries.append(sql_ins)

  # -------------------------------------------------------------
  # 2. CASOS ESPECIAIS OBRIGATÓRIOS
  # -------------------------------------------------------------
  queries.append("\n-- 2. CASOS ESPECIAIS")
  # ID 10 atualizado múltiplas vezes
  queries.append(
      "-- ID 10: Atualizado 3 vezes seguidas (deve prevalecer o último estado)"
  )
  queries.append(
      "UPDATE public.clientes_lake SET total_gasto = total_gasto + 10.00,"
      " qtd_compra = qtd_compra + 1, dt_ultima_compra = CURRENT_TIMESTAMP"
      " WHERE id = 10;"
  )
  queries.append(
      "UPDATE public.clientes_lake SET total_gasto = total_gasto + 25.50,"
      " qtd_compra = qtd_compra + 1, dt_ultima_compra = CURRENT_TIMESTAMP"
      " WHERE id = 10;"
  )
  queries.append(
      "UPDATE public.clientes_lake SET total_gasto = total_gasto + 50.00,"
      " qtd_compra = qtd_compra + 1, dt_ultima_compra = CURRENT_TIMESTAMP"
      " WHERE id = 10;"
  )

  # ID 15 atualizado e depois excluído
  queries.append("-- ID 15: Atualizado e posteriormente deletado")
  queries.append(
      "UPDATE public.clientes_lake SET total_gasto = total_gasto + 100.00,"
      " qtd_compra = qtd_compra + 2, dt_ultima_compra = CURRENT_TIMESTAMP"
      " WHERE id = 15;"
  )

  # -------------------------------------------------------------
  # 3. NO MÍNIMO 100 UPDATES (Faremos 110 adicionais entre IDs 20 e 150)
  # -------------------------------------------------------------
  queries.append("\n-- 3. UPDATEs normais (110 registros)")
  for cliente_id in range(20, 130):
    gasto_extra = round(random.uniform(15.0, 300.0), 2)
    sql_up = (
        f"UPDATE public.clientes_lake SET total_gasto = total_gasto +"
        f" {gasto_extra}, qtd_compra = qtd_compra + 1, dt_ultima_compra ="
        f" CURRENT_TIMESTAMP WHERE id = {cliente_id};"
    )
    queries.append(sql_up)

  # -------------------------------------------------------------
  # 4. NO MÍNIMO 30 DELETES (Faremos 35 registros: ID 15 + IDs 800 a 833)
  # -------------------------------------------------------------
  queries.append("\n-- 4. DELETEs (35 registros)")
  queries.append("DELETE FROM public.clientes_lake WHERE id = 15;")
  for del_id in range(800, 834):
    queries.append(
        f"DELETE FROM public.clientes_lake WHERE id = {del_id};"
    )

  with open(arquivo_sql, "w", encoding="utf-8") as f:
    f.write("\n".join(queries) + "\n")

  print(f"Arquivo gerado com sucesso em '{arquivo_sql}'!")
  print("Contagem de operações:")
  print("  - INSERTs: 60")
  print("  - UPDATEs: 114 (incluindo múltiplas atualizações)")
  print("  - DELETEs: 35 (incluindo o id atualizado antes de ser excluído)")


if __name__ == "__main__":
  main()