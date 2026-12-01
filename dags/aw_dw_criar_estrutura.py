"""
### aw_dw_criar_estrutura

DAG de execução manual que cria (ou recria de forma idempotente) a estrutura do
Data Warehouse: schemas, tabelas de controle, staging, dimensões, fato, membros
"Não informado", dimensões tempo e canal, a view de vendas válidas e as views
dos 10 indicadores (KPIs). Também aplica as migrações de bancos já existentes.
"""
from __future__ import annotations

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import dag

DW_CONN_ID = "aw_dw"
KPIS = [
    "kpis/01_receita_liquida.sql",
    "kpis/02_crescimento_yoy.sql",
    "kpis/03_ticket_medio.sql",
    "kpis/04_margem_bruta.sql",
    "kpis/05_top_produtos.sql",
    "kpis/06_taxa_desconto.sql",
    "kpis/07_receita_territorio.sql",
    "kpis/08_ranking_vendedores.sql",
    "kpis/09_mix_canal.sql",
    "kpis/10_prazo_envio.sql",
]


@dag(
    dag_id="aw_dw_criar_estrutura",
    description="Cria schemas, tabelas e views de KPIs do DW AdventureWorks",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    template_searchpath=["/opt/airflow/sql"],
    default_args={"owner": "dw"},
    tags=["adventureworks", "dw", "setup"],
    doc_md=__doc__,
)
def aw_dw_criar_estrutura():
    def sql_task(task_id: str, sql):
        return SQLExecuteQueryOperator(task_id=task_id, conn_id=DW_CONN_ID, sql=sql)

    (
        sql_task("criar_schemas_controle", "ddl/01_schemas_controle.sql")
        >> sql_task("criar_staging", "ddl/02_staging.sql")
        >> sql_task("criar_dimensoes", "ddl/03_dimensoes.sql")
        >> sql_task("criar_fato", "ddl/04_fato.sql")
        >> sql_task("inserir_membros_desconhecidos", "ddl/05_membros_desconhecidos.sql")
        >> sql_task("popular_dim_tempo", "load/dim_tempo.sql")
        >> sql_task("popular_dim_canal", "load/dim_canal.sql")
        >> sql_task("criar_view_vendas_validas", "ddl/06_vendas_validas.sql")
        >> sql_task("criar_views_kpis", KPIS)
    )


aw_dw_criar_estrutura()
