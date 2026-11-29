-- Popula a dimensão tempo (idempotente). Cobre 2005-2030.
INSERT INTO dw.dim_tempo (sk_tempo, data, dia, dia_semana, nome_dia_semana, semana_ano, mes,
                          nome_mes, ano_mes, trimestre, semestre, ano, fim_de_semana)
SELECT
    to_char(d, 'YYYYMMDD')::integer,
    d::date,
    extract(day FROM d)::smallint,
    extract(isodow FROM d)::smallint,
    (ARRAY['Segunda-feira','Terça-feira','Quarta-feira','Quinta-feira',
           'Sexta-feira','Sábado','Domingo'])[extract(isodow FROM d)::int],
    extract(week FROM d)::smallint,
    extract(month FROM d)::smallint,
    (ARRAY['Janeiro','Fevereiro','Março','Abril','Maio','Junho','Julho',
           'Agosto','Setembro','Outubro','Novembro','Dezembro'])[extract(month FROM d)::int],
    to_char(d, 'YYYY-MM'),
    extract(quarter FROM d)::smallint,
    CASE WHEN extract(month FROM d) <= 6 THEN 1 ELSE 2 END,
    extract(year FROM d)::smallint,
    extract(isodow FROM d) IN (6, 7)
FROM generate_series('2005-01-01'::date, '2030-12-31'::date, interval '1 day') AS g(d)
ON CONFLICT (sk_tempo) DO NOTHING;
