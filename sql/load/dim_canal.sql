-- Carga da dimensão canal (estática). No OLTP o canal vem de
-- sales.salesorderheader.onlineorderflag: true = Online, false = Revenda.
-- Upsert idempotente: só atualiza se a descrição mudar.
INSERT INTO dw.dim_canal AS d (sk_canal, nome_canal, descricao)
VALUES (1, 'Online',  'Pedido feito pelo site (onlineorderflag = true)'),
       (2, 'Revenda', 'Pedido feito por revendedor / vendedor (onlineorderflag = false)')
ON CONFLICT (sk_canal) DO UPDATE SET
    nome_canal     = EXCLUDED.nome_canal,
    descricao      = EXCLUDED.descricao,
    dt_atualizacao = now()
WHERE (d.nome_canal, d.descricao) IS DISTINCT FROM (EXCLUDED.nome_canal, EXCLUDED.descricao);
