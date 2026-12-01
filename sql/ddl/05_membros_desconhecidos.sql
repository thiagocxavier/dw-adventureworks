-- =====================================================================
-- 05 - Membros "Não informado" (sk = -1)
-- Evitam chaves nulas na fato (ex.: pedidos online não têm vendedor,
-- pedidos ainda não enviados não têm data de envio).
-- =====================================================================
INSERT INTO dw.dim_tempo (sk_tempo, data, dia, dia_semana, nome_dia_semana, semana_ano, mes,
                          nome_mes, ano_mes, trimestre, semestre, ano, fim_de_semana)
VALUES (-1, '1900-01-01', 0, 0, 'Não informado', 0, 0, 'Não informado', '0000-00', 0, 0, 0, false)
ON CONFLICT (sk_tempo) DO NOTHING;

INSERT INTO dw.dim_cliente (sk_cliente, cliente_id, tipo_cliente, nome_cliente, cidade, estado, pais)
VALUES (-1, -1, 'Não informado', 'Não informado', 'Não informado', 'Não informado', 'Não informado')
ON CONFLICT (sk_cliente) DO NOTHING;

INSERT INTO dw.dim_produto (sk_produto, produto_id, nome_produto, subcategoria, categoria,
                            data_inicio_vigencia, data_fim_vigencia, versao, registro_atual)
VALUES (-1, -1, 'Não informado', 'Não informado', 'Não informado', '1900-01-01', '9999-12-31', 1, true)
ON CONFLICT (sk_produto) DO NOTHING;

INSERT INTO dw.dim_territorio (sk_territorio, territorio_id, nome_territorio, codigo_pais, pais, grupo)
VALUES (-1, -1, 'Não informado', 'N/A', 'Não informado', 'Não informado')
ON CONFLICT (sk_territorio) DO NOTHING;

INSERT INTO dw.dim_vendedor (sk_vendedor, vendedor_id, nome_vendedor, cargo, territorio_vendedor)
VALUES (-1, -1, 'Sem vendedor (venda online)', 'Não informado', 'Não informado')
ON CONFLICT (sk_vendedor) DO NOTHING;

INSERT INTO dw.dim_canal (sk_canal, nome_canal, descricao)
VALUES (-1, 'Não informado', 'Canal não informado')
ON CONFLICT (sk_canal) DO NOTHING;

INSERT INTO dw.dim_promocao (sk_promocao, promocao_id, descricao, tipo_promocao, categoria_promocao, percentual_desconto)
VALUES (-1, -1, 'Não informado', 'Não informado', 'Não informado', 0)
ON CONFLICT (sk_promocao) DO NOTHING;
