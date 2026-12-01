# Data Warehouse AdventureWorks com Apache Airflow

Data Warehouse em **PostgreSQL** no modelo **estrela (Star Schema)**, populado a partir do banco OLTP **AdventureWorks (versão para PostgreSQL)** por um ETL **incremental com área de staging**, orquestrado no **Apache Airflow 3** em grupos de tarefas paralelas. O projeto calcula dez indicadores de vendas em SQL.

## Arquitetura

```
PostgreSQL (origem: adventureworks, coluna modifieddate em todas as tabelas)
   │  EXTRAÇÃO (Python): só linhas alteradas desde o watermark, via COPY
   ▼
Banco DW (dw_adventureworks) · schema staging + schema etl_control (watermarks e log)
   │  CARGA (SQL): SCD1, SCD2 em produto, chaves substitutas, membros "Não informado"
   ▼
Banco DW (dw_adventureworks) · schema dw: 1 fato + 6 dimensões  ──►  views de indicadores
```

A origem só é lida no grupo de extração, com uma consulta por entidade que traz apenas as linhas com `modifieddate` posterior ao último watermark. O delta é copiado para a staging com `COPY`, e todo o trabalho pesado roda depois, dentro do DW. A origem, o DW e os metadados do Airflow ficam em bancos separados, no mesmo servidor PostgreSQL 16, executado em Docker junto com o Airflow.

## Estrutura do repositório

| Caminho | Conteúdo |
|---|---|
| `dags/aw_dw_criar_estrutura.py` | DAG de preparação: cria schemas, tabelas, dimensão tempo e views dos indicadores |
| `dags/aw_dw_etl_incremental.py` | DAG do ETL (21 tarefas em 5 grupos e duas tarefas finais) |
| `docker-compose.yml` | PostgreSQL 16 e Apache Airflow 3.1 (standalone, LocalExecutor) |
| `.env.example` | Modelo do `.env` com portas, usuários e senhas |
| `docker/postgres/init/` | Executado na primeira inicialização: cria os bancos `adventureworks`, `dw_adventureworks` e `airflow` e a estrutura do DW |
| `scripts/carregar_adventureworks.ps1` | Baixa e carrega o OLTP AdventureWorks no banco de origem |
| `sql/ddl/` | Banco DW: schemas `etl_control` e `staging`, dimensões, fato e membros "Não informado" |
| `sql/extract/*.sql` | Extração incremental: uma consulta por entidade, filtrada pelo watermark |
| `sql/load/*.sql` | Carga staging → DW: uma dimensão por arquivo e a fato |
| `sql/kpis/*.sql` | Dez indicadores: cada view é um SELECT sobre a fato e as dimensões |
| `sql/padroes/reconhecimento_padroes.sql` | Análises de sazonalidade, recorrência de clientes, cesta de compras e curva ABC |
| `sql/simulacao/simular_alteracoes_oltp.sql` | Altera a origem para demonstrar a carga incremental |
| `sql/manutencao/reset_carga.sql` | Zera a carga do DW para recomeçar do zero |
| `docs/diagrama_estrela.puml` | Diagrama do modelo estrela (PlantUML) |
| `docs/dicionario_dados.md` | Dicionário de dados (DW e staging) |
| `docs/artigo_*.docx` | Artigo acadêmico |
| `docs/tutorial_execucao.pdf` | Tutorial em PDF: o que cada parte faz e como executar |
| `EXECUCAO.md` | Passo a passo de execução |

## Modelo estrela

Grão da fato: **um item de pedido de venda** (`sales.salesorderdetail`).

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
        int item_pedido_id "chave natural"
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

Dimensões: `dim_tempo` (papel múltiplo: pedido, vencimento, envio), `dim_produto` (com subcategoria e categoria desnormalizadas e histórico SCD2), `dim_cliente`, `dim_territorio`, `dim_vendedor` e `dim_promocao`. Número do pedido, canal de venda e status ficam na fato como dimensões degeneradas. Detalhes em [docs/dicionario_dados.md](docs/dicionario_dados.md).

## Carga incremental com staging

1. Todas as tabelas de origem têm a coluna **`modifieddate`**, atualizada a cada alteração. Ela é usada para detectar o que mudou.
2. As tabelas são divididas em **seis entidades** (vendedor, cliente, vendas, produto, território e promoção), cada uma com seu próprio **watermark** em `etl_control.watermark`. O valor inicial é 1900-01-01, então a primeira execução faz a carga completa.
3. **Extração**: cada entidade busca as linhas cujo maior `modifieddate` entre as tabelas envolvidas é posterior ao watermark e grava o delta em `staging.stg_*` (`TRUNCATE` + `COPY`). Mudanças indiretas também entram: alterar o cabeçalho de um pedido (por exemplo, o status) reextrai todos os seus itens.
4. **Carga**: um arquivo SQL por destino aplica a staging ao DW com upsert (`INSERT ... ON CONFLICT`): SCD Tipo 1 nas dimensões, com comparação de hash para evitar atualizações sem mudança; **SCD Tipo 2** em `dim_produto`, que cria uma nova versão quando preço, custo ou classificação mudam; e upsert pela chave natural `item_pedido_id` na fato.
5. **Membros "Não informado"** (chave −1): pedidos online não têm vendedor e pedidos não enviados não têm data de envio. Em vez de chaves nulas, a fato aponta para o membro −1.
6. O watermark só avança **depois** das validações de qualidade. Se algo falhar, a próxima execução relê o mesmo intervalo, e a carga pode ser repetida sem duplicar dados.

## DAG no Airflow

Cinco grupos (TaskGroups), com tarefas paralelas dentro de cada grupo, e duas tarefas finais:

`preparacao` (3) → `extracao` (6) → `dimensoes` (6) → `fato` (1) → `qualidade` (3) → `atualizar_watermarks` → `gerar_evidencias`

| Grupo | Tarefas |
|---|---|
| `preparacao` | `verificar_origem`, `verificar_dw`, `verificar_etl`: conferem a origem, as tabelas do DW e os watermarks |
| `extracao` | `extrair_vendedor`, `_cliente`, `_vendas`, `_produto`, `_territorio`, `_promocao` |
| `dimensoes` | `carregar_dim_vendedor`, `_cliente`, `_data`, `_produto`, `_territorio`, `_promocao` |
| `fato` | `carregar_fato_vendas` |
| `qualidade` | `validar_datas`, `validar_cabecalhos`, `validar_checkpoints` |

Cada dimensão começa assim que a sua extração termina; a fato espera todas as dimensões. A tarefa `gerar_evidencias` escreve no log as linhas extraídas por entidade e o total de cada tabela do DW. A DAG roda diariamente à meia-noite e também pode ser disparada manualmente.

## Senhas e Connections

O código não contém senhas: as DAGs usam apenas os IDs das Connections `aw_oltp` (origem) e `aw_dw` (Data Warehouse). Elas são criadas pelo Docker Compose como variáveis de ambiente do Airflow (`AIRFLOW_CONN_AW_OLTP` e `AIRFLOW_CONN_AW_DW`), montadas a partir do `.env`. O `.env` fica fora do Git; o modelo é o [`.env.example`](.env.example), e sem as senhas preenchidas o `docker compose` não sobe.

| Acesso | Endereço | Padrão do `.env.example` |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| PostgreSQL | `localhost:5432` | `postgres` / `postgres` |

As portas ficam abertas só para o próprio computador (`127.0.0.1`).

## Indicadores

| Nº | Indicador | View |
|---|---|---|
| 1 | Receita líquida mensal | `dw.vw_kpi01_receita_liquida` |
| 2 | Crescimento da receita (YoY) | `dw.vw_kpi02_crescimento_yoy` |
| 3 | Ticket médio por canal | `dw.vw_kpi03_ticket_medio` |
| 4 | Margem bruta por categoria | `dw.vw_kpi04_margem_bruta` |
| 5 | Top 10 produtos por receita | `dw.vw_kpi05_top_produtos` |
| 6 | Taxa de desconto | `dw.vw_kpi06_taxa_desconto` |
| 7 | Participação da receita por território | `dw.vw_kpi07_receita_territorio` |
| 8 | Ranking de vendedores | `dw.vw_kpi08_ranking_vendedores` |
| 9 | Mix de canal (Online x Revenda) | `dw.vw_kpi09_mix_canal` |
| 10 | Prazo de envio e entrega no prazo | `dw.vw_kpi10_prazo_envio` |

## Como executar

Veja [EXECUCAO.md](EXECUCAO.md) ou o [tutorial em PDF](docs/tutorial_execucao.pdf). Resumo:

```powershell
Copy-Item .env.example .env
docker compose up -d                                                         # http://localhost:8080
powershell -ExecutionPolicy Bypass -File scripts\carregar_adventureworks.ps1
```

Depois, entre no Airflow, dispare a DAG `aw_dw_criar_estrutura` uma vez e ative a DAG `aw_dw_etl_incremental`.
