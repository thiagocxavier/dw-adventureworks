# Dicionário de dados: DW AdventureWorks (schema `dw`)

Convenções: **PK** = chave primária, **FK** = chave estrangeira, **NK** = chave natural (vinda do OLTP), **DD** = dimensão degenerada. Toda dimensão tem o membro `-1` ("Não informado"). As colunas de auditoria (`hash_atributos`, `dt_modificacao_origem`, `dt_carga`, `dt_atualizacao`) existem em todas as dimensões e na fato e não aparecem repetidas abaixo.

## dw.fato_vendas

**Granularidade:** uma linha por item de pedido de venda (`sales.salesorderdetail`).

| Coluna | Tipo | Descrição | Origem / regra |
|---|---|---|---|
| sk_venda | bigint | PK substituta | identity |
| item_pedido_id | integer | NK do item, usada no upsert | salesorderdetail.salesorderdetailid |
| pedido_id | integer | DD: número interno do pedido | salesorderdetail.salesorderid |
| numero_pedido | varchar(25) | DD: código do pedido | 'SO' + salesorderid |
| status_pedido | varchar(20) | DD: status descritivo | salesorderheader.status (1..6) |
| sk_canal | smallint | FK → dim_canal | salesorderheader.onlineorderflag |
| sk_data_pedido | integer | FK → dim_tempo | orderdate |
| sk_data_vencimento | integer | FK → dim_tempo | duedate |
| sk_data_envio | integer | FK → dim_tempo (-1 se não enviado) | shipdate |
| sk_cliente | integer | FK → dim_cliente | customerid |
| sk_produto | integer | FK → dim_produto (versão vigente na data do pedido) | productid + orderdate |
| sk_territorio | integer | FK → dim_territorio | salesorderheader.territoryid |
| sk_vendedor | integer | FK → dim_vendedor (-1 nas vendas online) | salespersonid |
| sk_promocao | integer | FK → dim_promocao | specialofferid |
| quantidade | integer | Quantidade vendida | orderqty |
| preco_unitario | numeric(19,4) | Preço unitário praticado | unitprice |
| percentual_desconto | numeric(10,4) | Desconto unitário (0–1) | unitpricediscount |
| valor_bruto | numeric(19,4) | quantidade × preço | calculado |
| valor_desconto | numeric(19,4) | valor_bruto × % desconto | calculado |
| valor_liquido | numeric(19,4) | valor_bruto − valor_desconto (= LineTotal) | calculado |
| custo_unitario | numeric(19,4) | Custo padrão vigente na data do pedido | productcosthistory (fallback product.standardcost) |
| custo_total | numeric(19,4) | quantidade × custo_unitario | calculado |
| margem_bruta | numeric(19,4) | valor_liquido − custo_total | calculado |
| valor_frete_rateado | numeric(19,4) | Frete do pedido rateado pela participação do item no subtotal | freight × valor_liquido / subtotal |
| valor_imposto_rateado | numeric(19,4) | Imposto do pedido rateado | taxamt × valor_liquido / subtotal |
| dias_para_envio | integer | Dias entre pedido e envio | shipdate − orderdate |

Regras `CHECK` da fato: `quantidade > 0`, `preco_unitario >= 0`, `percentual_desconto` entre 0 e 1, `valor_liquido >= 0` e `valor_liquido = valor_bruto − valor_desconto` (tolerância de 0,0001).

## dw.vw_vendas (view)

Base de todos os indicadores: `fato_vendas` + `canal_venda` (nome vindo de `dim_canal`), **sem pedidos com status Cancelado ou Rejeitado**.

## dw.dim_tempo

| Coluna | Tipo | Descrição |
|---|---|---|
| sk_tempo | integer | PK no formato AAAAMMDD (-1 = não informado) |
| data | date | Data do calendário |
| dia / mes / ano | smallint | Componentes da data |
| dia_semana | smallint | 1 = segunda … 7 = domingo (ISO) |
| nome_dia_semana / nome_mes | varchar | Nomes em português |
| semana_ano / trimestre / semestre | smallint | Agrupamentos de calendário |
| ano_mes | char(7) | 'AAAA-MM' |
| fim_de_semana | boolean | Sábado ou domingo |

## dw.dim_cliente (SCD tipo 1)

| Coluna | Tipo | Descrição | Origem |
|---|---|---|---|
| sk_cliente | integer | PK substituta | identity |
| cliente_id | integer | NK | sales.customer.customerid |
| tipo_cliente | varchar(30) | Pessoa Física / Loja (Revenda) | customer.storeid |
| nome_cliente | varchar(150) | Nome da loja ou da pessoa | store.name / person.firstname+lastname |
| cidade / estado / pais | varchar(60) | Endereço principal | address, stateprovince, countryregion |

## dw.dim_produto (SCD tipo 2)

| Coluna | Tipo | Descrição | Origem |
|---|---|---|---|
| sk_produto | integer | PK substituta (uma por versão) | identity |
| produto_id | integer | NK | production.product.productid |
| nome_produto / numero_produto | varchar | Identificação | product.name / productnumber |
| cor / tamanho / classe / estilo | varchar | Atributos físicos | product |
| linha_produto | varchar(20) | Road, Mountain, Touring, Standard | product.productline |
| subcategoria / categoria | varchar(60) | Hierarquia achatada (sem snowflake) | productsubcategory / productcategory |
| modelo | varchar(60) | Modelo do produto | productmodel.name |
| custo_padrao / preco_lista | numeric(19,4) | Custo e preço de tabela da versão | product.standardcost / listprice |
| fabricacao_propria | boolean | Fabricado internamente | product.makeflag |
| dias_fabricacao | integer | Lead time de fabricação | product.daystomanufacture |
| data_inicio_venda / data_fim_venda | date | Período de comercialização | sellstartdate / sellenddate |
| data_inicio_vigencia / data_fim_vigencia | date | Validade da versão (SCD2) | controle do DW |
| versao | integer | Número sequencial da versão | controle do DW |
| registro_atual | boolean | Versão corrente | controle do DW |

## dw.dim_territorio (SCD tipo 1)

| Coluna | Tipo | Descrição | Origem |
|---|---|---|---|
| sk_territorio | integer | PK substituta | identity |
| territorio_id | integer | NK | sales.salesterritory.territoryid |
| nome_territorio | varchar(60) | Nome do território | salesterritory.name |
| codigo_pais / pais | varchar | País | countryregioncode / countryregion.name |
| grupo | varchar(60) | North America, Europe, Pacific | salesterritory."group" |

## dw.dim_vendedor (SCD tipo 1)

| Coluna | Tipo | Descrição | Origem |
|---|---|---|---|
| sk_vendedor | integer | PK substituta (-1 = venda online, sem vendedor) | identity |
| vendedor_id | integer | NK | sales.salesperson.businessentityid |
| nome_vendedor | varchar(150) | Nome completo | person.person |
| cargo / data_contratacao / genero | varchar/date/char | Dados funcionais | humanresources.employee |
| cota_vendas | numeric(19,4) | Cota de vendas atual | salesperson.salesquota |
| percentual_comissao | numeric(10,4) | Comissão | salesperson.commissionpct |
| territorio_vendedor | varchar(60) | Território atual do vendedor | salesterritory.name |

## dw.dim_promocao (SCD tipo 1)

| Coluna | Tipo | Descrição | Origem |
|---|---|---|---|
| sk_promocao | integer | PK substituta | identity |
| promocao_id | integer | NK | sales.specialoffer.specialofferid |
| descricao | varchar(255) | Descrição da oferta | specialoffer.description |
| tipo_promocao / categoria_promocao | varchar(60) | Tipo (ex.: Volume Discount) e categoria (Reseller/Customer) | specialoffer.type / category |
| percentual_desconto | numeric(10,4) | Desconto da oferta | specialoffer.discountpct |
| data_inicio / data_fim | date | Vigência da oferta | startdate / enddate |
| qtd_minima / qtd_maxima | integer | Faixa de quantidade | minqty / maxqty |

## dw.dim_canal (estática)

| Coluna | Tipo | Descrição | Origem |
|---|---|---|---|
| sk_canal | smallint | PK: 1 = Online, 2 = Revenda, −1 = Não informado | fixa |
| nome_canal | varchar(20) | Nome do canal | salesorderheader.onlineorderflag (true = Online) |
| descricao | varchar(100) | Descrição do canal | fixa |

## Schema `staging`

Uma tabela `stg_<entidade>` por entidade, com o delta da última execução, e `stg_chaves_vendas` com **todas** as chaves de itens existentes na origem (`item_pedido_id`, `pedido_id`), usada para detectar exclusões.

## Schema `etl_control`

| Tabela | Finalidade |
|---|---|
| watermark | Maior `modifieddate` já processado por entidade (cliente, produto, territorio, vendedor, promocao, vendas) |
| log_execucao | Auditoria: uma linha por entidade por execução, com run_id, modo (`completa` / `incremental`), linhas extraídas, linhas gravadas no destino, linhas excluídas da fato e watermarks anterior e novo |
