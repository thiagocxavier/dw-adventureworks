-- =====================================================================
-- 04 - Tabela fato
-- Granularidade: 1 linha = 1 item (produto) de um pedido de venda
--               (sales.salesorderdetail no OLTP).
-- =====================================================================
CREATE TABLE IF NOT EXISTS dw.fato_vendas (
    sk_venda               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- dimensões degeneradas / chave natural
    item_pedido_id         integer       NOT NULL UNIQUE,  -- salesorderdetailid
    pedido_id              integer       NOT NULL,         -- salesorderid
    numero_pedido          varchar(25)   NOT NULL,
    canal_venda            varchar(10)   NOT NULL,         -- 'Online' | 'Revenda'
    status_pedido          varchar(20)   NOT NULL,
    -- chaves estrangeiras para as dimensões
    sk_data_pedido         integer       NOT NULL REFERENCES dw.dim_tempo (sk_tempo),
    sk_data_vencimento     integer       NOT NULL REFERENCES dw.dim_tempo (sk_tempo),
    sk_data_envio          integer       NOT NULL REFERENCES dw.dim_tempo (sk_tempo),
    sk_cliente             integer       NOT NULL REFERENCES dw.dim_cliente (sk_cliente),
    sk_produto             integer       NOT NULL REFERENCES dw.dim_produto (sk_produto),
    sk_territorio          integer       NOT NULL REFERENCES dw.dim_territorio (sk_territorio),
    sk_vendedor            integer       NOT NULL REFERENCES dw.dim_vendedor (sk_vendedor),
    sk_promocao            integer       NOT NULL REFERENCES dw.dim_promocao (sk_promocao),
    -- métricas
    quantidade             integer       NOT NULL,
    preco_unitario         numeric(19,4) NOT NULL,
    percentual_desconto    numeric(10,4) NOT NULL,
    valor_bruto            numeric(19,4) NOT NULL,  -- quantidade * preço
    valor_desconto         numeric(19,4) NOT NULL,  -- valor_bruto * % desconto
    valor_liquido          numeric(19,4) NOT NULL,  -- valor_bruto - valor_desconto
    custo_unitario         numeric(19,4) NOT NULL,
    custo_total            numeric(19,4) NOT NULL,
    margem_bruta           numeric(19,4) NOT NULL,  -- valor_liquido - custo_total
    valor_frete_rateado    numeric(19,4) NOT NULL,
    valor_imposto_rateado  numeric(19,4) NOT NULL,
    dias_para_envio        integer,
    -- auditoria
    dt_modificacao_origem  timestamp,
    dt_carga               timestamp     NOT NULL DEFAULT now(),
    dt_atualizacao         timestamp
);

CREATE INDEX IF NOT EXISTS ix_fato_vendas_data_pedido ON dw.fato_vendas (sk_data_pedido);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_cliente     ON dw.fato_vendas (sk_cliente);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_produto     ON dw.fato_vendas (sk_produto);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_territorio  ON dw.fato_vendas (sk_territorio);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_vendedor    ON dw.fato_vendas (sk_vendedor);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_promocao    ON dw.fato_vendas (sk_promocao);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_pedido      ON dw.fato_vendas (pedido_id);
