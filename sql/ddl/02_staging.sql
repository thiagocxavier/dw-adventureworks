-- =====================================================================
-- 02 - Tabelas de staging (espelham a saída das consultas em sql/extract)
-- São truncadas a cada execução e recebem apenas o delta (novos/alterados).
-- =====================================================================
CREATE TABLE IF NOT EXISTS staging.stg_cliente (
    cliente_id             integer,
    tipo_cliente           text,
    nome_cliente           text,
    cidade                 text,
    estado                 text,
    pais                   text,
    dt_modificacao_origem  timestamp
);

CREATE TABLE IF NOT EXISTS staging.stg_produto (
    produto_id             integer,
    nome_produto           text,
    numero_produto         text,
    cor                    text,
    tamanho                text,
    linha_produto          text,
    classe                 text,
    estilo                 text,
    subcategoria           text,
    categoria              text,
    modelo                 text,
    custo_padrao           numeric(19,4),
    preco_lista            numeric(19,4),
    fabricacao_propria     boolean,
    dias_fabricacao        integer,
    data_inicio_venda      date,
    data_fim_venda         date,
    dt_modificacao_origem  timestamp,
    hash_atributos         char(32)      -- calculado na carga (SCD tipo 2)
);

CREATE TABLE IF NOT EXISTS staging.stg_territorio (
    territorio_id          integer,
    nome_territorio        text,
    codigo_pais            text,
    pais                   text,
    grupo                  text,
    dt_modificacao_origem  timestamp
);

CREATE TABLE IF NOT EXISTS staging.stg_vendedor (
    vendedor_id            integer,
    nome_vendedor          text,
    cargo                  text,
    data_contratacao       date,
    genero                 text,
    cota_vendas            numeric(19,4),
    percentual_comissao    numeric(10,4),
    territorio_vendedor    text,
    dt_modificacao_origem  timestamp
);

CREATE TABLE IF NOT EXISTS staging.stg_promocao (
    promocao_id            integer,
    descricao              text,
    tipo_promocao          text,
    categoria_promocao     text,
    percentual_desconto    numeric(10,4),
    data_inicio            date,
    data_fim               date,
    qtd_minima             integer,
    qtd_maxima             integer,
    dt_modificacao_origem  timestamp
);

-- Todas as chaves de itens existentes hoje na origem (sem filtro de watermark).
-- Usada para detectar itens excluídos no OLTP e removê-los da fato.
CREATE TABLE IF NOT EXISTS staging.stg_chaves_vendas (
    item_pedido_id         integer PRIMARY KEY,
    pedido_id              integer NOT NULL
);

CREATE TABLE IF NOT EXISTS staging.stg_vendas (
    pedido_id              integer,
    item_pedido_id         integer,
    data_pedido            date,
    data_vencimento        date,
    data_envio             date,
    status                 smallint,
    canal_online           boolean,
    cliente_id             integer,
    vendedor_id            integer,
    territorio_id          integer,
    produto_id             integer,
    promocao_id            integer,
    quantidade             integer,
    preco_unitario         numeric(19,4),
    percentual_desconto    numeric(10,4),
    custo_unitario         numeric(19,4),
    subtotal_pedido        numeric(19,4),
    frete_pedido           numeric(19,4),
    imposto_pedido         numeric(19,4),
    dt_modificacao_origem  timestamp
);
