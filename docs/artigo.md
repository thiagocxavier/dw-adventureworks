# DATA WAREHOUSE DIMENSIONAL PARA A BASE ADVENTUREWORKS: MODELAGEM STAR SCHEMA E ETL INCREMENTAL ORQUESTRADO COM APACHE AIRFLOW

**[NOME DO ESTUDANTE]**¹
**[NOME DO PROFESSOR]**²

¹ Graduando(a) em [CURSO] pelo Centro Universitário Salesiano (Unisales). E-mail: [e-mail].
² Professor(a) orientador(a) do Centro Universitário Salesiano (Unisales).

---

**RESUMO**

Este artigo descreve o projeto e a implementação de um Data Warehouse (DW) para a base transacional AdventureWorks, com foco na área de vendas. O modelo de dados original (OLTP), normalizado e distribuído em diversos schemas, foi analisado e transformado em um modelo multidimensional no padrão Star Schema, composto por uma tabela fato com granularidade de item de pedido e seis dimensões. O DW foi implementado no PostgreSQL e populado por uma pipeline ETL (Extract, Transform, Load) orquestrada no Apache Airflow, com carga incremental baseada em *watermarks* sobre a coluna de data de modificação dos registros de origem, *upsert* idempotente e histórico de produtos por dimensão de alteração lenta do tipo 2 (SCD2). Foram definidos e implementados em SQL dez indicadores de desempenho, entre eles receita líquida, crescimento anual, ticket médio, margem bruta e prazo de envio. Os resultados mostram que a solução processa somente os dados novos ou alterados e torna o cálculo dos indicadores simples e reprodutível.

**Palavras-chave:** Data Warehouse. Star Schema. ETL incremental. Apache Airflow. AdventureWorks.

---

## 1 INTRODUÇÃO

Sistemas transacionais (OLTP, *Online Transaction Processing*) são projetados para registrar operações do dia a dia com integridade e alta concorrência e, por isso, adotam modelos normalizados. Essa organização, adequada para gravar dados, torna as consultas analíticas custosas: responder a uma pergunta simples, como "qual foi a margem por categoria de produto em cada ano?", exige juntar muitas tabelas e recalcular valores a cada consulta.

O Data Warehouse resolve esse problema com uma base orientada a assunto, integrada, histórica e não volátil, voltada ao apoio à decisão (INMON, 2005). A modelagem dimensional proposta por Kimball e Ross (2013) organiza o DW em tabelas fato, que guardam as medidas numéricas do processo de negócio, e tabelas dimensão, que guardam o contexto descritivo. No padrão Star Schema, cada dimensão se liga diretamente à fato, o que simplifica as consultas e favorece o desempenho.

Popular um DW exige processos ETL. Recarregar toda a base a cada execução fica inviável à medida que o volume cresce, então a carga incremental, que processa apenas os registros novos ou modificados, é prática recomendada (KIMBALL; CASERTA, 2004). Para orquestrar essas etapas, o Apache Airflow permite definir pipelines como código, na forma de grafos acíclicos dirigidos (DAGs), com agendamento, dependências, novas tentativas e monitoramento (HARENSLAK; DE RUITER, 2021).

O objetivo deste trabalho é projetar e implementar um DW para o processo de vendas da base AdventureWorks, da Microsoft, que simula uma fabricante de bicicletas. Para isso, foram realizadas as seguintes etapas: (i) análise do modelo OLTP; (ii) definição de dez indicadores; (iii) modelagem Star Schema; (iv) implementação no PostgreSQL; (v) desenvolvimento de ETL incremental no Apache Airflow; e (vi) cálculo dos indicadores em SQL.

## 2 DESENVOLVIMENTO

### 2.1 Análise do modelo OLTP

A versão OLTP da AdventureWorks, portada para o PostgreSQL, tem cerca de 70 tabelas distribuídas em cinco schemas: `sales`, `production`, `person`, `humanresources` e `purchasing`. O processo de vendas está centrado em `sales.salesorderheader` (cabeçalho do pedido, com datas, cliente, vendedor, território, frete e impostos) e `sales.salesorderdetail` (itens do pedido, com produto, quantidade, preço e desconto). Em torno delas, o contexto está normalizado em vários níveis. O produto, por exemplo, depende de `productsubcategory`, que depende de `productcategory`. O cliente pode ser pessoa (`person.person`) ou loja (`sales.store`), e seu endereço exige quatro junções (`businessentityaddress`, `address`, `stateprovince`, `countryregion`).

Duas características do OLTP foram decisivas para o projeto. A primeira é que todas as tabelas têm a coluna `modifieddate`, atualizada a cada alteração, o que permite a detecção de mudanças (*Change Data Capture* baseado em carimbo de tempo). A segunda é a existência de `production.productcosthistory`, que guarda o custo padrão vigente em cada período e permite calcular a margem com o custo correto da época da venda.

### 2.2 Indicadores definidos

O Quadro 1 apresenta os dez indicadores definidos para a análise de vendas.

**Quadro 1 – Indicadores (KPIs) do Data Warehouse**

| # | Indicador | Fórmula | Pergunta de negócio |
|---|---|---|---|
| 1 | Receita líquida | Σ valor_liquido | Quanto foi faturado por mês/ano? |
| 2 | Crescimento YoY | (receita mês − receita mesmo mês ano anterior) / receita mesmo mês ano anterior | A empresa está crescendo? |
| 3 | Ticket médio | Σ valor_liquido / nº de pedidos distintos | Quanto vale, em média, um pedido em cada canal? |
| 4 | Margem bruta (%) | Σ (valor_liquido − custo_total) / Σ valor_liquido | Quais categorias são mais rentáveis? |
| 5 | Top 10 produtos | RANK() sobre Σ valor_liquido por produto | Quais produtos concentram a receita? |
| 6 | Taxa de desconto | Σ valor_desconto / Σ valor_bruto | Quanto de receita é cedido em promoções? |
| 7 | Receita por território | Σ valor_liquido território / Σ total | Onde estão os mercados mais relevantes? |
| 8 | Ranking de vendedores | DENSE_RANK() anual sobre Σ valor_liquido | Quem são os vendedores de melhor desempenho? |
| 9 | Mix de canal | Σ receita canal / Σ receita ano | Qual a participação do canal online? |
| 10 | Prazo de envio e OTD | média(envio − pedido); % pedidos com envio ≤ vencimento | A logística cumpre os prazos? |

Fonte: elaborado pelo autor (2026).

### 2.3 Modelo multidimensional proposto

O modelo segue o padrão Star Schema (Figura 1). A tabela `dw.fato_vendas` fica no centro, ligada diretamente a seis dimensões: `dim_tempo` (com papéis de data do pedido, de vencimento e de envio), `dim_cliente`, `dim_produto`, `dim_territorio`, `dim_vendedor` e `dim_promocao`.

**Figura 1 – Modelo multidimensional (Star Schema)**

> [INSERIR IMAGEM gerada a partir de `docs/diagrama_estrela.puml`]

Fonte: elaborado pelo autor (2026).

**Granularidade.** A granularidade da fato é **uma linha por item de pedido de venda**, correspondente a `sales.salesorderdetail`. Essa é a menor granularidade disponível. Ela permite analisar produto e promoção, que variam dentro do mesmo pedido, e qualquer nível mais agregado (pedido, cliente, mês) pode ser obtido por soma (KIMBALL; ROSS, 2013).

**Medidas.** As medidas são aditivas: quantidade, valor bruto, desconto, valor líquido, custo total, margem bruta, frete e imposto rateados. O preço unitário e o percentual de desconto são guardados como atributos não aditivos. O frete e o imposto, registrados no cabeçalho, foram rateados proporcionalmente ao valor líquido de cada item para respeitar a granularidade sem gerar dupla contagem.

**Dimensões degeneradas.** O número do pedido, o canal de venda (Online/Revenda) e o status ficaram na própria fato como dimensões degeneradas, porque não têm atributos adicionais que justifiquem uma tabela própria.

**Dicionário de dados.** O Quadro 2 resume o dicionário. A versão completa, com tipos e origem de cada coluna, está no repositório (`docs/dicionario_dados.md`).

**Quadro 2 – Dicionário de dados resumido**

| Tabela | Chave | Principais atributos / medidas | Origem OLTP | Tipo de histórico |
|---|---|---|---|---|
| fato_vendas | sk_venda; NK item_pedido_id | quantidade, valor_bruto, valor_desconto, valor_liquido, custo_total, margem_bruta, valor_frete_rateado, valor_imposto_rateado, dias_para_envio | salesorderheader + salesorderdetail + productcosthistory | upsert por NK |
| dim_tempo | sk_tempo (AAAAMMDD) | data, dia, mês, nome_mes, trimestre, semestre, ano, fim_de_semana | gerada (2005–2030) | estática |
| dim_cliente | sk_cliente; NK cliente_id | tipo_cliente, nome_cliente, cidade, estado, país | customer, person, store, address | SCD1 |
| dim_produto | sk_produto; NK produto_id | nome, cor, linha, subcategoria, categoria, modelo, custo_padrao, preco_lista, vigência, versão | product, productsubcategory, productcategory, productmodel | SCD2 |
| dim_territorio | sk_territorio; NK territorio_id | nome, país, grupo | salesterritory, countryregion | SCD1 |
| dim_vendedor | sk_vendedor; NK vendedor_id | nome, cargo, cota, comissão, território | salesperson, employee, person | SCD1 |
| dim_promocao | sk_promocao; NK promocao_id | descrição, tipo, categoria, % desconto, vigência | specialoffer | SCD1 |

Fonte: elaborado pelo autor (2026).

### 2.4 Justificativa técnica das decisões de modelagem

a) **Star Schema em vez de Snowflake.** As hierarquias categoria → subcategoria → produto e país → estado → cidade foram achatadas nas dimensões. A redundância introduzida é pequena (centenas de produtos) e, em troca, cada consulta analítica precisa de apenas uma junção por dimensão.

b) **Chaves substitutas.** Todas as dimensões usam chaves inteiras geradas no DW (`sk_*`), separadas das chaves naturais do OLTP. Isso isola o DW de mudanças na origem e é pré-requisito para o versionamento SCD2.

c) **SCD2 em produto.** Preço de lista, custo e classificação do produto mudam com o tempo, e as análises de margem precisam refletir o produto como ele era na data da venda. A fato associa cada item à versão vigente na data do pedido. Nas demais dimensões adotou-se SCD1, porque as análises propostas usam apenas a visão atual desses atributos.

d) **Membros "Não informado" (sk = -1).** Pedidos online não têm vendedor, e pedidos ainda não enviados não têm data de envio. Em vez de chaves nulas, a fato aponta para o membro -1, o que mantém as junções internas corretas e torna as lacunas explícitas.

e) **Dimensão tempo com papéis múltiplos.** Uma única `dim_tempo` atende às datas de pedido, vencimento e envio (*role-playing dimension*), o que viabiliza o KPI de prazo de envio sem duplicar tabelas.

f) **Custo histórico.** O custo unitário é extraído de `productcosthistory` conforme a data do pedido, e não do custo atual do produto, para não distorcer a margem de períodos passados.

### 2.5 Processo ETL e estratégia de carga incremental

O ambiente roda em contêineres Docker: um servidor PostgreSQL 16 hospeda o banco de origem (`adventureworks`), o DW (`dw_adventureworks`) e os metadados do Airflow, e o Apache Airflow 3.1 executa as DAGs. O DW tem três schemas: `staging` (área de preparação), `dw` (modelo dimensional) e `etl_control` (metadados da carga).

A estratégia incremental adotada é a de ***high-water mark*** por entidade:

1. A tabela `etl_control.watermark` guarda, para cada entidade (cliente, produto, território, vendedor, promoção e vendas), o maior `modifieddate` já processado. O valor inicial é 1900-01-01, de modo que a primeira execução corresponde à carga completa.
2. Cada consulta de extração filtra `GREATEST(modifieddate das tabelas envolvidas) > watermark`. Assim, um cliente é reextraído se o registro de cliente, de pessoa ou de loja tiver mudado. Na fato, um item é reextraído se ele próprio ou o cabeçalho do pedido mudarem, por exemplo numa alteração de status ou de data de envio.
3. O delta é transferido via `COPY` para a staging, que é truncada a cada execução.
4. A transformação aplica o delta ao DW com *upsert* (`INSERT ... ON CONFLICT`): SCD1 nas dimensões, com comparação de *hash* dos atributos para evitar atualizações sem mudança real; SCD2 em produto; e atualização por chave natural na fato.
5. O watermark só avança depois que as regras de qualidade passam. Se houver falha, a execução seguinte reprocessa o mesmo intervalo, e como as cargas são idempotentes não há duplicidade.

O Quadro 3 mostra o trecho central da extração incremental da fato.

**Quadro 3 – Extração incremental de itens de pedido (trecho de `sql/extract/vendas.sql`)**

```sql
SELECT d.salesorderid AS pedido_id, d.salesorderdetailid AS item_pedido_id,
       h.orderdate::date AS data_pedido, h.shipdate::date AS data_envio, ...
       COALESCE(ch.standardcost, p.standardcost) AS custo_unitario,
       GREATEST(d.modifieddate, h.modifieddate) AS dt_modificacao_origem
FROM sales.salesorderdetail d
JOIN sales.salesorderheader h ON h.salesorderid = d.salesorderid
...
WHERE GREATEST(d.modifieddate, h.modifieddate) > %(watermark)s
```

Fonte: elaborado pelo autor (2026).

### 2.6 Pipeline no Apache Airflow

Foram desenvolvidas duas DAGs. A `aw_dw_criar_estrutura`, de execução manual, cria de forma idempotente os schemas, tabelas, membros -1, a dimensão tempo e as views dos indicadores (Figura 2). A `aw_dw_etl_incremental`, agendada diariamente (`@daily`, `catchup=False`, `max_active_runs=1`), executa a carga (Figura 3).

**Figura 2 – DAG `aw_dw_criar_estrutura` (Graph view)**

> [INSERIR PRINT do Airflow]

**Figura 3 – DAG `aw_dw_etl_incremental` (Graph view)**

> [INSERIR PRINT do Airflow]

**Figura 4 – Histórico de execuções (Grid view) com a carga inicial e a carga incremental**

> [INSERIR PRINT do Airflow]

Fonte: elaborado pelo autor (2026).

As tarefas da DAG incremental e suas dependências são:

| Tarefa | Operador | Função | Depende de |
|---|---|---|---|
| `inicio` | EmptyOperator | Marca o início do fluxo | — |
| `preparar_dim_tempo` | SQLExecuteQueryOperator | Garante a dimensão tempo (idempotente) | inicio |
| `extracao.extrair_{entidade}` (6 tarefas) | @task (Python + PostgresHook) | Lê o watermark, extrai o delta do OLTP e grava na staging via COPY | preparar_dim_tempo |
| `carga_dimensoes.carregar_dim_{dim}` (5 tarefas) | SQLExecuteQueryOperator | Upsert SCD1/SCD2 da dimensão | extração da mesma entidade |
| `carregar_fato_vendas` | SQLExecuteQueryOperator | Lookup das chaves substitutas, cálculo das métricas e upsert da fato | todas as dimensões + extrair_vendas |
| `validar_qualidade` | @task | Verifica itens não carregados, chaves -1 indevidas, versões SCD2 duplicadas e valores negativos | carregar_fato_vendas |
| `atualizar_watermarks` | @task | Avança os watermarks e grava `etl_control.log_execucao` | validar_qualidade + extrações (XCom) |
| `fim` | EmptyOperator | Marca o término | atualizar_watermarks |

As extrações rodam em paralelo, e cada dimensão é carregada assim que sua extração termina. A fato espera todas as dimensões, o que garante que as chaves substitutas já existam no momento do *lookup*. As tarefas têm uma nova tentativa automática (`retries=1`), e as conexões com origem e destino são definidas fora do código, como *Connections* do Airflow (`aw_oltp` e `aw_dw`).

**Comprovação da carga incremental.** Após a carga inicial, o script `sql/simulacao/simular_alteracoes_oltp.sql` foi executado no OLTP. Ele insere um novo pedido com dois itens, reajusta o preço de um produto, altera o nome de um cliente e cancela um pedido antigo. A Tabela 1 compara as duas execuções a partir de `etl_control.log_execucao`.

**Tabela 1 – Linhas extraídas por execução**

| Entidade | Execução 1 (carga inicial) | Execução 2 (incremental) |
|---|---|---|
| vendas | [preencher] | [preencher] |
| produto | [preencher] | [preencher] |
| cliente | [preencher] | [preencher] |
| territorio | [preencher] | [preencher] |
| vendedor | [preencher] | [preencher] |
| promocao | [preencher] | [preencher] |

Fonte: dados da pesquisa (2026). Consulta: `SELECT run_id, entidade, linhas_extraidas FROM etl_control.log_execucao ORDER BY id;`

Na segunda execução são esperadas apenas as linhas afetadas pela simulação: os dois itens novos, mais os itens do pedido cancelado, um produto e um cliente. Em `dim_produto`, o produto reajustado deve passar a ter duas versões, com a anterior encerrada (`registro_atual = false`).

### 2.7 Implementação SQL dos indicadores

Cada indicador foi implementado como uma *view* no schema `dw` (`sql/kpis/01` a `10`). O Quadro 4 mostra como exemplo o KPI 4 (margem bruta) e o KPI 9 (mix de canal), que usa funções de janela.

**Quadro 4 – Implementação dos KPIs 4 e 9**

```sql
CREATE OR REPLACE VIEW dw.vw_kpi04_margem_bruta AS
SELECT t.ano, p.categoria,
       round(sum(f.valor_liquido), 2) AS receita_liquida,
       round(100.0 * sum(f.margem_bruta) / NULLIF(sum(f.valor_liquido), 0), 2) AS margem_bruta_pct
FROM dw.fato_vendas f
JOIN dw.dim_tempo   t ON t.sk_tempo   = f.sk_data_pedido
JOIN dw.dim_produto p ON p.sk_produto = f.sk_produto
GROUP BY t.ano, p.categoria;

CREATE OR REPLACE VIEW dw.vw_kpi09_mix_canal AS
SELECT t.ano, f.canal_venda,
       round(sum(f.valor_liquido), 2) AS receita_liquida,
       round(100.0 * sum(f.valor_liquido)
             / sum(sum(f.valor_liquido)) OVER (PARTITION BY t.ano), 2) AS participacao_receita_pct
FROM dw.fato_vendas f
JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_data_pedido
GROUP BY t.ano, f.canal_venda;
```

Fonte: elaborado pelo autor (2026).

### 2.8 Resultados dos indicadores

> [PREENCHER com os resultados reais das views após a execução. Sugestão: uma tabela compacta por KPI, ou uma tabela-resumo com o valor consolidado de cada indicador.]

**Tabela 2 – Resumo dos indicadores**

| KPI | Resultado | Interpretação |
|---|---|---|
| 1 Receita líquida total | [preencher] | [preencher] |
| 2 Crescimento YoY (ex.: 2013 x 2012) | [preencher] | [preencher] |
| 3 Ticket médio Online / Revenda | [preencher] | [preencher] |
| 4 Margem bruta por categoria | [preencher] | [preencher] |
| 5 Produto líder e participação | [preencher] | [preencher] |
| 6 Taxa média de desconto | [preencher] | [preencher] |
| 7 Território com maior participação | [preencher] | [preencher] |
| 8 Vendedor líder no último ano completo | [preencher] | [preencher] |
| 9 Participação do canal online | [preencher] | [preencher] |
| 10 Prazo médio de envio / % no prazo | [preencher] | [preencher] |

Fonte: dados da pesquisa (2026).

**Reconhecimento de padrões.** O arquivo `sql/padroes/reconhecimento_padroes.sql` complementa os KPIs com quatro análises: (i) índice sazonal mensal (receita do mês / média mensal do ano); (ii) distribuição de clientes por recorrência de compra; (iii) análise de cesta, com os pares de subcategorias mais comprados juntos e seu suporte; e (iv) curva ABC de produtos. [DESCREVER os padrões encontrados, por exemplo: meses de pico, concentração da receita em poucos produtos (Pareto), contraste entre o grande número de pedidos online de baixo valor e os pedidos de revenda de alto valor, e as combinações frequentes de bicicletas com acessórios.]

### 2.9 Repositório do projeto

Código-fonte das DAGs, scripts de criação do DW, scripts SQL dos indicadores e documentação técnica: **[INSERIR LINK DO GITHUB]**.

## 3 CONSIDERAÇÕES FINAIS

Este trabalho apresentou o projeto e a implementação de um Data Warehouse dimensional para o processo de vendas da AdventureWorks. A análise do modelo OLTP orientou a definição de uma tabela fato na granularidade de item de pedido e de seis dimensões desnormalizadas no padrão Star Schema, o que reduziu consultas que no OLTP exigiriam mais de dez junções a consultas com uma junção por dimensão.

A pipeline construída no Apache Airflow cumpre a carga incremental exigida: o uso de *watermarks* sobre `modifieddate`, combinado com staging, *upsert* idempotente e avanço do watermark condicionado à validação de qualidade, faz com que cada execução processe apenas dados novos ou modificados e possa ser reexecutada com segurança em caso de falha. O tratamento de SCD2 em produto e o uso do custo histórico preservam a fidelidade das análises de margem ao longo do tempo. Os dez indicadores, implementados como *views* SQL, ficam disponíveis para consumo direto por ferramentas de BI.

Como limitações, a detecção de mudanças por carimbo de tempo não captura exclusões físicas no OLTP e depende de a aplicação de origem manter `modifieddate` atualizado. Como trabalhos futuros, sugere-se: adotar *Change Data Capture* baseado em log (por exemplo, replicação lógica do PostgreSQL com Debezium) para capturar exclusões; criar fatos adicionais, como compras e estoque, com dimensões conformadas, compondo uma arquitetura em barramento; e construir um painel analítico sobre as *views* dos indicadores.

## REFERÊNCIAS

APACHE SOFTWARE FOUNDATION. **Apache Airflow Documentation**. Versão 3.1. [S. l.], 2025. Disponível em: https://airflow.apache.org/docs/. Acesso em: [data].

HARENSLAK, Bas; DE RUITER, Julian. **Data pipelines with Apache Airflow**. Shelter Island: Manning, 2021.

INMON, William H. **Building the data warehouse**. 4. ed. Indianapolis: Wiley, 2005.

KIMBALL, Ralph; CASERTA, Joe. **The data warehouse ETL toolkit**: practical techniques for extracting, cleaning, conforming, and delivering data. Indianapolis: Wiley, 2004.

KIMBALL, Ralph; ROSS, Margy. **The data warehouse toolkit**: the definitive guide to dimensional modeling. 3. ed. Indianapolis: Wiley, 2013.

MICROSOFT. **AdventureWorks sample databases**. [S. l.], 2024. Disponível em: https://learn.microsoft.com/sql/samples/adventureworks-install-configure. Acesso em: [data].

POSTGRESQL GLOBAL DEVELOPMENT GROUP. **PostgreSQL 16 Documentation**. [S. l.], 2024. Disponível em: https://www.postgresql.org/docs/16/. Acesso em: [data].
