"""
### aw_dw_etl_incremental

Pipeline ETL **incremental** que popula o Data Warehouse (Star Schema) a partir do
OLTP AdventureWorks.

Estratégia incremental: *high-water mark* (checkpoint) por entidade, baseada na
coluna `modifieddate` do OLTP e armazenada em `etl_control.watermark`. Como essa
coluna não registra exclusões, as chaves de todos os itens da origem também são
lidas a cada execução para remover da fato o que foi apagado no OLTP.

Grupos de tarefas:
1. `preparacao` - verifica a origem (OLTP), a estrutura do DW e os checkpoints do ETL;
2. `extracao` - extrai do OLTP somente linhas com `modifieddate > watermark`
   e grava o delta nas tabelas `staging.stg_*` (COPY), além das chaves dos itens;
3. `dimensoes` - upsert nas dimensões (SCD1; `dim_produto` em SCD2), dimensão data e canal;
4. `fato` - lookup das chaves substitutas, upsert na fato e remoção dos itens excluídos;
5. `qualidade` - valida datas, cabeçalhos/itens dos pedidos e checkpoints;
6. `atualizar_watermarks` - avança os checkpoints e grava a auditoria (só após a validação);
7. `gerar_evidencias` - resume a execução (modo, linhas extraídas/gravadas/excluídas e totais do DW).
"""
from __future__ import annotations

import io
import logging
from contextlib import closing
from pathlib import Path

import pendulum
from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import TaskGroup, dag, get_current_context, task

log = logging.getLogger(__name__)

SQL_DIR = Path("/opt/airflow/sql")
OLTP_CONN_ID = "aw_oltp"
DW_CONN_ID = "aw_dw"

DIMENSOES = ["vendedor", "cliente", "produto", "territorio", "promocao"]
ENTIDADES = ["vendedor", "cliente", "vendas", "produto", "territorio", "promocao"]

# Tabela de destino de cada entidade (usada na auditoria de linhas gravadas)
DESTINO = {
    "vendedor": "dw.dim_vendedor",
    "cliente": "dw.dim_cliente",
    "vendas": "dw.fato_vendas",
    "produto": "dw.dim_produto",
    "territorio": "dw.dim_territorio",
    "promocao": "dw.dim_promocao",
}
WATERMARK_INICIAL = "1900-01-01"

# Proteção contra exclusão em massa: se a comparação de chaves indicar que mais
# do que isto da fato sumiu da origem, a DAG para em vez de apagar.
LIMITE_EXCLUSAO_PCT = 5

# --- Verificações da preparação (SQLCheckOperator falha se alguma coluna vier falsa) ---
SQL_VERIFICAR_ORIGEM = """
SELECT (SELECT count(*) FROM sales.salesorderheader) > 0 AS existem_pedidos,
       (SELECT count(*) FROM sales.salesorderdetail) > 0 AS existem_itens,
       (SELECT count(*) FROM production.product)     > 0 AS existem_produtos,
       (SELECT count(*) FROM sales.customer)         > 0 AS existem_clientes
"""

SQL_VERIFICAR_DW = """
SELECT count(*) FILTER (WHERE table_schema = 'dw')      = 8 AS tabelas_dw_ok,
       count(*) FILTER (WHERE table_schema = 'staging') = 7 AS tabelas_staging_ok,
       (SELECT count(*) FROM dw.dim_canal WHERE sk_canal IN (1, 2)) = 2 AS canais_cadastrados
FROM information_schema.tables
WHERE table_type = 'BASE TABLE'
  AND table_schema IN ('dw', 'staging')
"""

SQL_VERIFICAR_ETL = """
SELECT count(*) = 6                        AS checkpoints_cadastrados,
       bool_and(ultimo_valor IS NOT NULL)  AS checkpoints_preenchidos,
       bool_and(ultimo_valor <= now())     AS checkpoints_nao_futuros
FROM etl_control.watermark
"""

# --- Validações de qualidade ---
SQL_VALIDAR_DATAS = """
SELECT count(*) FILTER (WHERE f.sk_data_pedido = -1) = 0
           AS todos_itens_com_data_pedido,
       count(*) FILTER (WHERE f.sk_data_envio <> -1 AND f.sk_data_envio < f.sk_data_pedido) = 0
           AS envio_nao_anterior_ao_pedido,
       count(*) FILTER (WHERE f.sk_data_vencimento < f.sk_data_pedido) = 0
           AS vencimento_nao_anterior_ao_pedido
FROM dw.fato_vendas f
JOIN staging.stg_vendas s ON s.item_pedido_id = f.item_pedido_id
"""

SQL_VALIDAR_CABECALHOS = """
SELECT
  (SELECT count(*) FROM staging.stg_vendas s
     LEFT JOIN dw.fato_vendas f ON f.item_pedido_id = s.item_pedido_id
    WHERE f.item_pedido_id IS NULL) = 0                          AS todos_itens_carregados,
  (SELECT count(*) FROM (SELECT DISTINCT pedido_id FROM staging.stg_vendas) p
     WHERE NOT EXISTS (SELECT 1 FROM dw.fato_vendas f
                        WHERE f.pedido_id = p.pedido_id)) = 0    AS todos_pedidos_com_itens,
  (SELECT count(*) FROM dw.fato_vendas f
     JOIN staging.stg_vendas s ON s.item_pedido_id = f.item_pedido_id
    WHERE f.sk_produto = -1 OR f.sk_cliente = -1 OR f.sk_canal = -1) = 0 AS itens_com_dimensoes_validas,
  (SELECT count(*) FROM (
       SELECT pedido_id FROM dw.fato_vendas
       GROUP BY pedido_id
       HAVING count(DISTINCT (sk_data_pedido, sk_data_vencimento, sk_data_envio, sk_cliente,
                              sk_territorio, sk_vendedor, sk_canal, status_pedido)) > 1) x) = 0
                                                                 AS itens_do_pedido_com_mesmo_cabecalho,
  (SELECT count(*) FROM dw.fato_vendas f
     WHERE NOT EXISTS (SELECT 1 FROM staging.stg_chaves_vendas k
                        WHERE k.item_pedido_id = f.item_pedido_id)) = 0 AS fato_sem_itens_excluidos,
  (SELECT count(*) FROM (SELECT produto_id FROM dw.dim_produto
                          WHERE registro_atual GROUP BY produto_id
                         HAVING count(*) > 1) x) = 0             AS scd2_uma_versao_atual
"""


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
def extrair_chaves_vendas() -> int:
    """Copia todas as chaves de itens da origem para a staging (base da detecção de exclusões)."""
    oltp = PostgresHook(postgres_conn_id=OLTP_CONN_ID)
    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)
    consulta = (SQL_DIR / "extract" / "chaves_vendas.sql").read_text(encoding="utf-8").strip().rstrip(";")

    buffer = io.StringIO()
    with closing(oltp.get_conn()) as conn_src, conn_src.cursor() as cur:
        cur.copy_expert(f"COPY (\n{consulta}\n) TO STDOUT WITH (FORMAT csv)", buffer)
    buffer.seek(0)

    with closing(dw.get_conn()) as conn_dw:
        with conn_dw.cursor() as cur:
            cur.execute("TRUNCATE TABLE staging.stg_chaves_vendas")
            cur.copy_expert(
                "COPY staging.stg_chaves_vendas (item_pedido_id, pedido_id) FROM STDIN WITH (FORMAT csv)",
                buffer,
            )
            cur.execute("SELECT count(*) FROM staging.stg_chaves_vendas")
            linhas = cur.fetchone()[0]
        conn_dw.commit()
    log.info("Chaves de itens na origem: %s", linhas)
    return linhas


@task
def remover_excluidos() -> int:
    """Remove da fato os itens que não existem mais na origem (com trava de segurança)."""
    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)
    with closing(dw.get_conn()) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM staging.stg_chaves_vendas")
        chaves = cur.fetchone()[0]
        if chaves == 0:
            raise ValueError("Nenhuma chave da origem na staging: exclusão cancelada por segurança.")

        cur.execute("""
            SELECT count(*), (SELECT count(*) FROM dw.fato_vendas)
            FROM dw.fato_vendas f
            WHERE NOT EXISTS (SELECT 1 FROM staging.stg_chaves_vendas k
                               WHERE k.item_pedido_id = f.item_pedido_id)""")
        a_excluir, total = cur.fetchone()
        if total and 100.0 * a_excluir / total > LIMITE_EXCLUSAO_PCT:
            raise ValueError(
                f"{a_excluir} de {total} itens sumiram da origem (mais de {LIMITE_EXCLUSAO_PCT}%): "
                "exclusão cancelada por segurança. Confira a origem antes de rodar de novo."
            )

        cur.execute("""
            DELETE FROM dw.fato_vendas f
            WHERE NOT EXISTS (SELECT 1 FROM staging.stg_chaves_vendas k
                               WHERE k.item_pedido_id = f.item_pedido_id)""")
        excluidas = cur.rowcount
        conn.commit()
    log.info("Itens removidos da fato por exclusão na origem: %s", excluidas)
    return excluidas


@task
def validar_checkpoints(resultados: list[dict]) -> None:
    """Confere se os novos checkpoints são coerentes antes de avançá-los."""
    falhas = []
    for r in resultados:
        anterior, novo = r["watermark_anterior"], r["watermark_novo"]
        if r["linhas"] and not novo:
            falhas.append(f"{r['entidade']}: linhas extraídas sem data de modificação")
        if novo and anterior and novo <= anterior:
            falhas.append(f"{r['entidade']}: checkpoint não avança ({anterior} -> {novo})")
        log.info("Checkpoint %s: %s -> %s (%s linha(s))", r["entidade"], anterior,
                 novo or "(sem alteração)", r["linhas"])
    if falhas:
        raise ValueError("Falha na validação de checkpoints -> " + "; ".join(falhas))


@task
def atualizar_watermarks(resultados: list[dict], linhas_excluidas: int) -> None:
    """Avança o watermark de cada entidade e registra a auditoria da execução."""
    contexto = get_current_context()
    run_id = contexto["run_id"]
    # Início da execução em UTC sem fuso (mesmo padrão do now() do banco, que roda em UTC)
    inicio = pendulum.instance(contexto["dag_run"].start_date).in_timezone("UTC").naive()

    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)
    with closing(dw.get_conn()) as conn, conn.cursor() as cur:
        for r in resultados:
            entidade = r["entidade"]
            modo = "completa" if (r["watermark_anterior"] or "").startswith(WATERMARK_INICIAL) else "incremental"
            cur.execute(
                f"""SELECT count(*) FROM {DESTINO[entidade]}
                    WHERE dt_carga >= %s OR dt_atualizacao >= %s""",
                (inicio, inicio),
            )
            gravadas = cur.fetchone()[0]
            excluidas = linhas_excluidas if entidade == "vendas" else 0

            if r["watermark_novo"]:
                cur.execute(
                    """UPDATE etl_control.watermark
                       SET ultimo_valor = GREATEST(ultimo_valor, %s::timestamp),
                           atualizado_em = now()
                       WHERE entidade = %s""",
                    (r["watermark_novo"], entidade),
                )
            cur.execute(
                """INSERT INTO etl_control.log_execucao
                   (run_id, entidade, linhas_extraidas, watermark_anterior, watermark_novo,
                    modo, linhas_gravadas, linhas_excluidas)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                (run_id, entidade, r["linhas"], r["watermark_anterior"],
                 r["watermark_novo"] or r["watermark_anterior"], modo, gravadas, excluidas),
            )
            log.info("%s (%s): %s extraída(s), %s gravada(s), %s excluída(s) | watermark %s -> %s",
                     entidade, modo, r["linhas"], gravadas, excluidas,
                     r["watermark_anterior"], r["watermark_novo"] or "(sem alteração)")
        conn.commit()


@task
def gerar_evidencias() -> dict:
    """Resume a execução: modo, linhas extraídas/gravadas/excluídas por entidade e totais do DW."""
    run_id = get_current_context()["run_id"]
    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)

    carga = dw.get_records(
        """SELECT entidade, modo, linhas_extraidas, linhas_gravadas, linhas_excluidas
           FROM etl_control.log_execucao WHERE run_id = %s ORDER BY entidade""",
        parameters=(run_id,),
    )
    totais = dict(dw.get_records("""
        SELECT 'fato_vendas', count(*) FROM dw.fato_vendas
        UNION ALL SELECT 'dim_cliente', count(*) FROM dw.dim_cliente
        UNION ALL SELECT 'dim_produto', count(*) FROM dw.dim_produto
        UNION ALL SELECT 'dim_territorio', count(*) FROM dw.dim_territorio
        UNION ALL SELECT 'dim_vendedor', count(*) FROM dw.dim_vendedor
        UNION ALL SELECT 'dim_promocao', count(*) FROM dw.dim_promocao
        UNION ALL SELECT 'dim_canal', count(*) FROM dw.dim_canal
        UNION ALL SELECT 'dim_tempo', count(*) FROM dw.dim_tempo
    """))

    log.info("===== EVIDÊNCIAS DA EXECUÇÃO %s =====", run_id)
    for entidade, modo, extraidas, gravadas, excluidas in carga:
        log.info("Carga      | %-10s | %-11s | extraídas: %s | gravadas: %s | excluídas: %s",
                 entidade, modo, extraidas, gravadas, excluidas)
    for tabela, qtd in totais.items():
        log.info("Total DW   | %-14s | %s linha(s)", tabela, qtd)
    return {
        "run_id": run_id,
        "carga": [
            {"entidade": e, "modo": m, "extraidas": x, "gravadas": g, "excluidas": d}
            for e, m, x, g, d in carga
        ],
        "totais_dw": totais,
    }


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
    with TaskGroup(group_id="preparacao") as tg_preparacao:
        SQLCheckOperator(task_id="verificar_origem", conn_id=OLTP_CONN_ID, sql=SQL_VERIFICAR_ORIGEM)
        SQLCheckOperator(task_id="verificar_dw", conn_id=DW_CONN_ID, sql=SQL_VERIFICAR_DW)
        SQLCheckOperator(task_id="verificar_etl", conn_id=DW_CONN_ID, sql=SQL_VERIFICAR_ETL)

    with TaskGroup(group_id="extracao") as tg_extracao:
        extracoes = {e: extrair.override(task_id=f"extrair_{e}")(e) for e in ENTIDADES}
        chaves = extrair_chaves_vendas()

    with TaskGroup(group_id="dimensoes") as tg_dimensoes:
        cargas_dim = {
            d: SQLExecuteQueryOperator(
                task_id=f"carregar_dim_{d}", conn_id=DW_CONN_ID, sql=f"load/dim_{d}.sql"
            )
            for d in DIMENSOES
        }
        carga_dim_data = SQLExecuteQueryOperator(
            task_id="carregar_dim_data", conn_id=DW_CONN_ID, sql="load/dim_tempo.sql"
        )
        carga_dim_canal = SQLExecuteQueryOperator(
            task_id="carregar_dim_canal", conn_id=DW_CONN_ID, sql="load/dim_canal.sql"
        )

    with TaskGroup(group_id="fato") as tg_fato:
        carga_fato = SQLExecuteQueryOperator(
            task_id="carregar_fato_vendas", conn_id=DW_CONN_ID, sql="load/fato_vendas.sql"
        )
        excluidas = remover_excluidos()
        carga_fato >> excluidas

    resultados = [extracoes[e] for e in ENTIDADES]
    with TaskGroup(group_id="qualidade") as tg_qualidade:
        SQLCheckOperator(task_id="validar_datas", conn_id=DW_CONN_ID, sql=SQL_VALIDAR_DATAS)
        SQLCheckOperator(task_id="validar_cabecalhos", conn_id=DW_CONN_ID, sql=SQL_VALIDAR_CABECALHOS)
        validar_checkpoints.override(task_id="validar_checkpoints")(resultados)

    watermarks = atualizar_watermarks(resultados, excluidas)
    evidencias = gerar_evidencias()

    # Dependências
    tg_preparacao >> tg_extracao
    tg_preparacao >> [carga_dim_data, carga_dim_canal]
    for d in DIMENSOES:
        extracoes[d] >> cargas_dim[d]
    [tg_dimensoes, extracoes["vendas"], chaves] >> carga_fato
    tg_fato >> tg_qualidade >> watermarks >> evidencias


aw_dw_etl_incremental()
