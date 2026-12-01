-- Carga incremental da fato_vendas (UPSERT pela chave natural item_pedido_id).
-- 1) Resolve chaves substitutas (lookup nas dimensões; -1 quando ausente)
-- 2) Calcula as métricas derivadas
-- 3) Insere itens novos e atualiza itens alterados
INSERT INTO dw.fato_vendas AS f (
    item_pedido_id, pedido_id, numero_pedido, status_pedido,
    sk_data_pedido, sk_data_vencimento, sk_data_envio,
    sk_cliente, sk_produto, sk_territorio, sk_vendedor, sk_promocao, sk_canal,
    quantidade, preco_unitario, percentual_desconto,
    valor_bruto, valor_desconto, valor_liquido,
    custo_unitario, custo_total, margem_bruta,
    valor_frete_rateado, valor_imposto_rateado, dias_para_envio,
    dt_modificacao_origem
)
SELECT
    s.item_pedido_id,
    s.pedido_id,
    'SO' || s.pedido_id,
    CASE s.status
        WHEN 1 THEN 'Em processamento'
        WHEN 2 THEN 'Aprovado'
        WHEN 3 THEN 'Em espera'
        WHEN 4 THEN 'Rejeitado'
        WHEN 5 THEN 'Enviado'
        WHEN 6 THEN 'Cancelado'
        ELSE 'Desconhecido'
    END,
    COALESCE(tp.sk_tempo, -1),
    COALESCE(tv.sk_tempo, -1),
    COALESCE(te.sk_tempo, -1),
    COALESCE(c.sk_cliente, -1),
    COALESCE(p.sk_produto, -1),
    COALESCE(t.sk_territorio, -1),
    COALESCE(v.sk_vendedor, -1),
    COALESCE(pr.sk_promocao, -1),
    COALESCE(ca.sk_canal, -1),
    s.quantidade,
    s.preco_unitario,
    s.percentual_desconto,
    m.valor_bruto,
    m.valor_desconto,
    m.valor_liquido,
    s.custo_unitario,
    m.custo_total,
    m.valor_liquido - m.custo_total,
    CASE WHEN s.subtotal_pedido > 0
         THEN round(m.valor_liquido / s.subtotal_pedido * s.frete_pedido, 4) ELSE 0 END,
    CASE WHEN s.subtotal_pedido > 0
         THEN round(m.valor_liquido / s.subtotal_pedido * s.imposto_pedido, 4) ELSE 0 END,
    s.data_envio - s.data_pedido,
    s.dt_modificacao_origem
FROM staging.stg_vendas s
CROSS JOIN LATERAL (
    SELECT round(s.quantidade * s.preco_unitario, 4)                                AS valor_bruto,
           round(s.quantidade * s.preco_unitario * s.percentual_desconto, 4)        AS valor_desconto,
           round(s.quantidade * s.preco_unitario * (1 - s.percentual_desconto), 4)  AS valor_liquido,
           round(s.quantidade * s.custo_unitario, 4)                                AS custo_total
) m
LEFT JOIN dw.dim_tempo      tp ON tp.data = s.data_pedido
LEFT JOIN dw.dim_tempo      tv ON tv.data = s.data_vencimento
LEFT JOIN dw.dim_tempo      te ON te.data = s.data_envio
LEFT JOIN dw.dim_cliente    c  ON c.cliente_id    = s.cliente_id
LEFT JOIN dw.dim_territorio t  ON t.territorio_id = s.territorio_id
LEFT JOIN dw.dim_vendedor   v  ON v.vendedor_id   = s.vendedor_id
LEFT JOIN dw.dim_promocao   pr ON pr.promocao_id  = s.promocao_id
LEFT JOIN dw.dim_canal      ca ON ca.nome_canal   = CASE WHEN s.canal_online THEN 'Online' ELSE 'Revenda' END
-- SCD2: versão do produto vigente na data do pedido
LEFT JOIN dw.dim_produto    p  ON p.produto_id = s.produto_id
                              AND s.data_pedido BETWEEN p.data_inicio_vigencia AND p.data_fim_vigencia
ON CONFLICT (item_pedido_id) DO UPDATE SET
    pedido_id             = EXCLUDED.pedido_id,
    numero_pedido         = EXCLUDED.numero_pedido,
    status_pedido         = EXCLUDED.status_pedido,
    sk_canal              = EXCLUDED.sk_canal,
    sk_data_pedido        = EXCLUDED.sk_data_pedido,
    sk_data_vencimento    = EXCLUDED.sk_data_vencimento,
    sk_data_envio         = EXCLUDED.sk_data_envio,
    sk_cliente            = EXCLUDED.sk_cliente,
    sk_produto            = EXCLUDED.sk_produto,
    sk_territorio         = EXCLUDED.sk_territorio,
    sk_vendedor           = EXCLUDED.sk_vendedor,
    sk_promocao           = EXCLUDED.sk_promocao,
    quantidade            = EXCLUDED.quantidade,
    preco_unitario        = EXCLUDED.preco_unitario,
    percentual_desconto   = EXCLUDED.percentual_desconto,
    valor_bruto           = EXCLUDED.valor_bruto,
    valor_desconto        = EXCLUDED.valor_desconto,
    valor_liquido         = EXCLUDED.valor_liquido,
    custo_unitario        = EXCLUDED.custo_unitario,
    custo_total           = EXCLUDED.custo_total,
    margem_bruta          = EXCLUDED.margem_bruta,
    valor_frete_rateado   = EXCLUDED.valor_frete_rateado,
    valor_imposto_rateado = EXCLUDED.valor_imposto_rateado,
    dias_para_envio       = EXCLUDED.dias_para_envio,
    dt_modificacao_origem = EXCLUDED.dt_modificacao_origem,
    dt_atualizacao        = now();
