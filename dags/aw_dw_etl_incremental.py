"""
### aw_dw_etl_incremental

Pipeline ETL **incremental** que popula o Data Warehouse (Star Schema) a partir do
OLTP AdventureWorks.

Estratégia incremental: *high-water mark* por entidade, baseada na coluna
`modifieddate` do OLTP e armazenada em `etl_control.watermark`.

Fluxo:
1. `preparar_dim_tempo` - garante a dimensão tempo (idempotente);
2. `extracao.*` - extrai do OLTP somente linhas com `modifieddate > watermark`
   e grava o delta nas tabelas `staging.stg_*` (COPY);
3. `carga_dimensoes.*` - upsert nas dimensões (SCD1; `dim_produto` em SCD2);
4. `carregar_fato_vendas` - lookup de chaves substitutas e upsert na fato;
5. `validar_qualidade` - verificações de integridade da carga;
6. `atualizar_watermarks` - avança os watermarks e grava o log (só após sucesso).
"""
from __future__ import annotations

import io
import logging
from contextlib import closing
from pathlib import Path

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import TaskGroup, dag, get_current_context, task

log = logging.getLogger(__name__)

SQL_DIR = Path("/opt/airflow/sql")
OLTP_CONN_ID = "aw_oltp"
DW_CONN_ID = "aw_dw"

DIMENSOES = ["cliente", "produto", "territorio", "vendedor", "promocao"]
ENTIDADES = DIMENSOES + ["vendas"]


@task
def extrair(entidade: str) -> dict:
    """Extrai o delta de uma entidade do OLTP para a staging do DW."""
    tabela_stg = f"staging.stg_{entidade}"
    oltp = PostgresHook(postgres_conn_id=OLTP_CONN_ID)
    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)

    watermark = dw.get_first(
        "SELECT ultimo_valor FROM etl_control.watermark WHERE entidade = %s",
        parameters=(entidade,),
    )[0]
    log.info("Entidade %s - watermark atual: %s", entidade, watermark)

    consulta = (SQL_DIR / "extract" / f"{entidade}.sql").read_text(encoding="utf-8")
    consulta = consulta.strip().rstrip(";")

    # 1) Extrai do OLTP em CSV (memória) usando COPY ... TO STDOUT
    buffer = io.StringIO()
    with closing(oltp.get_conn()) as conn_src, conn_src.cursor() as cur:
        consulta_final = cur.mogrify(consulta, {"watermark": watermark}).decode("utf-8")
        cur.copy_expert(
            f"COPY (\n{consulta_final}\n) TO STDOUT WITH (FORMAT csv, HEADER true)", buffer
        )
    buffer.seek(0)
    colunas = buffer.readline().strip()

    # 2) Carrega o delta na staging (TRUNCATE + COPY na mesma transação)
    with closing(dw.get_conn()) as conn_dw:
        with conn_dw.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {tabela_stg}")
            cur.copy_expert(f"COPY {tabela_stg} ({colunas}) FROM STDIN WITH (FORMAT csv)", buffer)
            cur.execute(f"SELECT count(*), max(dt_modificacao_origem) FROM {tabela_stg}")
            linhas, novo_watermark = cur.fetchone()
        conn_dw.commit()

    log.info("Entidade %s - %s linha(s) extraída(s); maior modifieddate: %s",
             entidade, linhas, novo_watermark)
    return {
        "entidade": entidade,
        "linhas": linhas,
        "watermark_anterior": watermark.isoformat() if watermark else None,
        "watermark_novo": novo_watermark.isoformat() if novo_watermark else None,
    }


@task
def validar_qualidade() -> None:
    """Regras de qualidade: falha a DAG (e não avança watermark) se houver inconsistência."""
    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)
    regras = {
        "itens da staging ausentes na fato": """
            SELECT count(*) FROM staging.stg_vendas s
            LEFT JOIN dw.fato_vendas f ON f.item_pedido_id = s.item_pedido_id
            WHERE f.item_pedido_id IS NULL""",
        "itens da carga sem produto (sk_produto = -1)": """
            SELECT count(*) FROM dw.fato_vendas f
            JOIN staging.stg_vendas s ON s.item_pedido_id = f.item_pedido_id
            WHERE f.sk_produto = -1""",
        "itens da carga sem cliente (sk_cliente = -1)": """
            SELECT count(*) FROM dw.fato_vendas f
            JOIN staging.stg_vendas s ON s.item_pedido_id = f.item_pedido_id
            WHERE f.sk_cliente = -1""",
        "itens da carga sem data do pedido": """
            SELECT count(*) FROM dw.fato_vendas f
            JOIN staging.stg_vendas s ON s.item_pedido_id = f.item_pedido_id
            WHERE f.sk_data_pedido = -1""",
        "produtos com mais de uma versão atual (SCD2)": """
            SELECT count(*) FROM (SELECT produto_id FROM dw.dim_produto
                                  WHERE registro_atual GROUP BY produto_id
                                  HAVING count(*) > 1) x""",
        "itens com valor líquido negativo": """
            SELECT count(*) FROM dw.fato_vendas WHERE valor_liquido < 0""",
    }
    falhas = []
    for descricao, sql in regras.items():
        qtd = dw.get_first(sql)[0]
        log.info("Regra '%s': %s ocorrência(s)", descricao, qtd)
        if qtd:
            falhas.append(f"{descricao}: {qtd}")
    if falhas:
        raise ValueError("Falha na validação de qualidade -> " + "; ".join(falhas))


@task
def atualizar_watermarks(resultados: list[dict]) -> None:
    """Avança o watermark de cada entidade e registra o log da execução."""
    run_id = get_current_context()["run_id"]
    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)
    with closing(dw.get_conn()) as conn, conn.cursor() as cur:
        for r in resultados:
            if r["watermark_novo"]:
                cur.execute(
                    """UPDATE etl_control.watermark
                       SET ultimo_valor = GREATEST(ultimo_valor, %s::timestamp),
                           atualizado_em = now()
                       WHERE entidade = %s""",
                    (r["watermark_novo"], r["entidade"]),
                )
            cur.execute(
                """INSERT INTO etl_control.log_execucao
                   (run_id, entidade, linhas_extraidas, watermark_anterior, watermark_novo)
                   VALUES (%s, %s, %s, %s, %s)""",
                (run_id, r["entidade"], r["linhas"], r["watermark_anterior"],
                 r["watermark_novo"] or r["watermark_anterior"]),
            )
            log.info("%s: %s linha(s) | watermark %s -> %s", r["entidade"], r["linhas"],
                     r["watermark_anterior"], r["watermark_novo"] or "(sem alteração)")
        conn.commit()


@dag(
    dag_id="aw_dw_etl_incremental",
    description="ETL incremental AdventureWorks (OLTP) -> DW Star Schema",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=1,
    template_searchpath=[str(SQL_DIR)],
    default_args={"owner": "dw", "retries": 1, "retry_delay": pendulum.duration(minutes=2)},
    tags=["adventureworks", "dw", "incremental"],
    doc_md=__doc__,
)
def aw_dw_etl_incremental():
    inicio = EmptyOperator(task_id="inicio")
    fim = EmptyOperator(task_id="fim")

    preparar = SQLExecuteQueryOperator(
        task_id="preparar_dim_tempo", conn_id=DW_CONN_ID, sql="load/dim_tempo.sql"
    )

    with TaskGroup(group_id="extracao") as tg_extracao:
        extracoes = {e: extrair.override(task_id=f"extrair_{e}")(e) for e in ENTIDADES}

    with TaskGroup(group_id="carga_dimensoes"):
        cargas_dim = {
            d: SQLExecuteQueryOperator(
                task_id=f"carregar_dim_{d}", conn_id=DW_CONN_ID, sql=f"load/dim_{d}.sql"
            )
            for d in DIMENSOES
        }

    carga_fato = SQLExecuteQueryOperator(
        task_id="carregar_fato_vendas", conn_id=DW_CONN_ID, sql="load/fato_vendas.sql"
    )

    validacao = validar_qualidade()
    watermarks = atualizar_watermarks([extracoes[e] for e in ENTIDADES])

    # Dependências
    inicio >> preparar >> tg_extracao
    for d in DIMENSOES:
        extracoes[d] >> cargas_dim[d]
    for upstream in [*cargas_dim.values(), extracoes["vendas"]]:
        upstream >> carga_fato
    carga_fato >> validacao >> watermarks >> fim


aw_dw_etl_incremental()
