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
    sk_canal               smallint      NOT NULL REFERENCES dw.dim_canal (sk_canal),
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

-- ---------------------------------------------------------------------
-- Migração de bancos criados antes da dimensão canal:
-- troca a coluna de texto canal_venda pela chave sk_canal.
-- (DROP ... CASCADE remove as views de KPIs; a DAG aw_dw_criar_estrutura as recria.)
-- ---------------------------------------------------------------------
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_schema = 'dw' AND table_name = 'fato_vendas' AND column_name = 'canal_venda') THEN
        ALTER TABLE dw.fato_vendas ADD COLUMN IF NOT EXISTS sk_canal smallint;
        UPDATE dw.fato_vendas f
        SET sk_canal = COALESCE(c.sk_canal, -1)
        FROM (SELECT DISTINCT canal_venda FROM dw.fato_vendas) x
        LEFT JOIN dw.dim_canal c ON c.nome_canal = x.canal_venda
        WHERE f.canal_venda = x.canal_venda;
        ALTER TABLE dw.fato_vendas ALTER COLUMN sk_canal SET NOT NULL;
        ALTER TABLE dw.fato_vendas
            ADD CONSTRAINT fato_vendas_sk_canal_fkey FOREIGN KEY (sk_canal) REFERENCES dw.dim_canal (sk_canal);
        ALTER TABLE dw.fato_vendas DROP COLUMN canal_venda CASCADE;
    END IF;
END $$;

-- ---------------------------------------------------------------------
-- Regras de integridade das métricas (criadas só se ainda não existirem)
-- ---------------------------------------------------------------------
DO $$
DECLARE
    regra record;
BEGIN
    FOR regra IN
        SELECT * FROM (VALUES
            ('ck_fato_quantidade_positiva', 'quantidade > 0'),
            ('ck_fato_preco_nao_negativo',  'preco_unitario >= 0'),
            ('ck_fato_desconto_entre_0_1',  'percentual_desconto BETWEEN 0 AND 1'),
            ('ck_fato_liquido_nao_negativo','valor_liquido >= 0'),
            ('ck_fato_liquido_consistente', 'abs(valor_liquido - (valor_bruto - valor_desconto)) <= 0.0001')
        ) AS r(nome, expressao)
    LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = regra.nome) THEN
            EXECUTE format('ALTER TABLE dw.fato_vendas ADD CONSTRAINT %I CHECK (%s)', regra.nome, regra.expressao);
        END IF;
    END LOOP;
END $$;

CREATE INDEX IF NOT EXISTS ix_fato_vendas_data_pedido ON dw.fato_vendas (sk_data_pedido);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_cliente     ON dw.fato_vendas (sk_cliente);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_produto     ON dw.fato_vendas (sk_produto);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_territorio  ON dw.fato_vendas (sk_territorio);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_vendedor    ON dw.fato_vendas (sk_vendedor);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_promocao    ON dw.fato_vendas (sk_promocao);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_canal       ON dw.fato_vendas (sk_canal);
CREATE INDEX IF NOT EXISTS ix_fato_vendas_pedido      ON dw.fato_vendas (pedido_id);
