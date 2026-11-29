# Data Warehouse AdventureWorks: Star Schema + ETL incremental com Apache Airflow

Projeto individual (Produto 2). Um Data Warehouse dimensional (Star Schema) construído no PostgreSQL a partir do OLTP **AdventureWorks**, populado por uma pipeline **ETL incremental** orquestrada no **Apache Airflow 3**, com **10 indicadores (KPIs)** implementados em SQL.

## Arquitetura

```
AdventureWorks OLTP (PostgreSQL)          Apache Airflow 3                      Data Warehouse (PostgreSQL)
 sales / production / person   --->  DAG aw_dw_etl_incremental  --->  staging.stg_*  -->  dw.dim_* / dw.fato_vendas
        (modifieddate)                (watermark por entidade)         etl_control.watermark / log_execucao
                                                                       dw.vw_kpi01..10 (indicadores)
```

## Modelo estrela

```mermaid
erDiagram
    dim_tempo      ||--o{ fato_vendas : "data pedido/vencimento/envio"
    dim_cliente    ||--o{ fato_vendas : sk_cliente
    dim_produto    ||--o{ fato_vendas : sk_produto
    dim_territorio ||--o{ fato_vendas : sk_territorio
    dim_vendedor   ||--o{ fato_vendas : sk_vendedor
    dim_promocao   ||--o{ fato_vendas : sk_promocao
    fato_vendas {
        bigint sk_venda PK
        int item_pedido_id "NK - granularidade: item do pedido"
        int quantidade
        numeric valor_bruto
        numeric valor_desconto
        numeric valor_liquido
        numeric custo_total
        numeric margem_bruta
        numeric valor_frete_rateado
        int dias_para_envio
    }
```

O diagrama completo está em [`docs/diagrama_estrela.puml`](docs/diagrama_estrela.puml) e o dicionário de dados em [`docs/dicionario_dados.md`](docs/dicionario_dados.md).

## Estrutura do repositório

| Caminho | Conteúdo |
|---|---|
| `docker-compose.yml` | PostgreSQL 16 + Apache Airflow 3.1 (standalone, LocalExecutor) |
| `docker/postgres/init/` | Criação dos bancos `adventureworks`, `dw_adventureworks`, `airflow` e do DW |
| `scripts/carregar_adventureworks.ps1` | Carga do OLTP AdventureWorks no PostgreSQL |
| `sql/ddl/` | Criação do DW: schemas, controle, staging, dimensões, fato, membros -1 |
| `sql/extract/` | Consultas de extração incremental (OLTP, filtro por watermark) |
| `sql/load/` | Transformação e carga (SCD1, SCD2 e upsert da fato) |
| `sql/kpis/` | Views dos 10 indicadores |
| `sql/padroes/` | Consultas de reconhecimento de padrões (sazonalidade, recorrência, cesta, ABC) |
| `sql/simulacao/` | Script que altera o OLTP para demonstrar a carga incremental |
| `dags/` | DAGs `aw_dw_criar_estrutura` e `aw_dw_etl_incremental` |
| `docs/` | Diagrama, dicionário de dados e artigo |

## Como executar

Pré-requisitos: Docker Desktop e Git.

```powershell
# 1. Subir PostgreSQL e Airflow
docker compose up -d

# 2. Carregar o OLTP AdventureWorks (baixa os scripts e CSVs, ~5 min)
powershell -ExecutionPolicy Bypass -File scripts\carregar_adventureworks.ps1

# 3. Abrir o Airflow: http://localhost:8080
#    - Ativar e disparar a DAG "aw_dw_criar_estrutura" (cria views de KPIs)
#    - Ativar e disparar a DAG "aw_dw_etl_incremental" (1ª execução = carga completa)

# 4. Demonstrar a carga incremental
Get-Content sql\simulacao\simular_alteracoes_oltp.sql | docker exec -i aw_postgres psql -U postgres -d adventureworks
#    - Disparar novamente "aw_dw_etl_incremental" e comparar o log:
docker exec aw_postgres psql -U postgres -d dw_adventureworks -c "SELECT run_id, entidade, linhas_extraidas, watermark_anterior, watermark_novo FROM etl_control.log_execucao ORDER BY id;"

# 5. Consultar indicadores
docker exec aw_postgres psql -U postgres -d dw_adventureworks -c "SELECT * FROM dw.vw_kpi09_mix_canal ORDER BY ano, canal_venda;"
```

## Estratégia incremental (resumo)

1. Cada entidade (cliente, produto, território, vendedor, promoção, vendas) tem um **watermark** em `etl_control.watermark` (inicia em 1900-01-01, o que faz da 1ª execução uma carga completa).
2. A extração seleciona apenas linhas com `GREATEST(modifieddate das tabelas envolvidas) > watermark`. Na fato, um item volta a ser extraído se ele **ou o cabeçalho do pedido** mudarem.
3. O delta vai para `staging` (TRUNCATE + COPY) e é aplicado no DW por **upsert** (`INSERT ... ON CONFLICT`): SCD1 nas dimensões, **SCD2** em `dim_produto` e upsert pela chave natural `item_pedido_id` na fato.
4. O watermark só avança **depois** da validação de qualidade. Se algo falhar, a próxima execução reprocessa o mesmo delta, e como as cargas são idempotentes não há duplicação.

## Indicadores

| # | KPI | View |
|---|---|---|
| 1 | Receita líquida mensal | `dw.vw_kpi01_receita_liquida` |
| 2 | Crescimento da receita YoY | `dw.vw_kpi02_crescimento_yoy` |
| 3 | Ticket médio por pedido | `dw.vw_kpi03_ticket_medio` |
| 4 | Margem bruta % por categoria | `dw.vw_kpi04_margem_bruta` |
| 5 | Top 10 produtos por receita | `dw.vw_kpi05_top_produtos` |
| 6 | Taxa média de desconto | `dw.vw_kpi06_taxa_desconto` |
| 7 | Participação da receita por território | `dw.vw_kpi07_receita_territorio` |
| 8 | Ranking de vendedores | `dw.vw_kpi08_ranking_vendedores` |
| 9 | Mix de canal (Online x Revenda) | `dw.vw_kpi09_mix_canal` |
| 10 | Prazo médio de envio e entrega no prazo | `dw.vw_kpi10_prazo_envio` |
