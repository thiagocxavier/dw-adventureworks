# Execução passo a passo

Todos os comandos são para o **PowerShell** do Windows. Rode um de cada vez, dentro da pasta do projeto (`C:\Projeto`).

Enquanto um comando roda, **não clique dentro da janela do PowerShell**: se o título mudar para "Selecionar", o comando fica pausado. Aperte **Esc** para continuar.

## 1. Instalar os programas (só na primeira vez)

| Programa | Para quê | Onde baixar |
|---|---|---|
| **Docker Desktop** | Roda o PostgreSQL e o Airflow | https://www.docker.com/products/docker-desktop |
| **Git** | Baixa e envia o projeto do GitHub | https://git-scm.com/download/win |
| **DBeaver** (opcional) | Ver as tabelas do banco | https://dbeaver.io/download |

O Docker Desktop pede o **WSL 2** na instalação; aceite e reinicie o computador se ele pedir. Não é preciso instalar o PostgreSQL no Windows: ele roda dentro do Docker.

Abra o Docker Desktop e espere aparecer **Engine running** no canto inferior esquerdo.

## 2. Baixar o projeto (só na primeira vez)

```powershell
git clone https://github.com/thiagocxavier/dw-adventureworks.git C:\Projeto
```

```powershell
cd C:\Projeto
```

## 3. Criar o arquivo `.env` (só na primeira vez)

```powershell
Copy-Item .env.example .env
```

| Variável | Padrão | Para quê |
|---|---|---|
| `POSTGRES_PORT` | `5432` | Porta do PostgreSQL no seu computador |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` | `postgres` / `postgres` | Login do banco (DBeaver e Airflow) |
| `AIRFLOW_PORT` | `8080` | Porta do Airflow |
| `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | `admin` / `admin` | Login da tela do Airflow |

Sem o `.env`, o próximo passo para com a mensagem *"Preencha POSTGRES_PASSWORD no .env"*.

## 4. Subir o PostgreSQL e o Airflow

```powershell
docker compose up -d
```

Na primeira vez ele baixa cerca de 3 GB e pode levar de 10 a 20 minutos. Está pronto quando aparecer `Container aw_postgres Healthy` e `Container aw_airflow Started`. Para conferir:

```powershell
docker ps
```

## 5. Carregar o banco de origem AdventureWorks (só na primeira vez)

```powershell
powershell -ExecutionPolicy Bypass -File scripts\carregar_adventureworks.ps1
```

Leva de 5 a 10 minutos. No final aparece `Esperado: 121317 itens de pedido`. Se a tela parar com `:` no final, aperte **q**.

## 6. Rodar as DAGs no Airflow

1. Abra **http://localhost:8080** (pode levar 1 a 2 minutos para abrir) e entre com `admin` / `admin`.
2. Clique em **Dags** no menu da esquerda.
3. Na DAG **`aw_dw_criar_estrutura`**: ative o botão ao lado do nome e clique em **Trigger** (▶). Espere ficar verde.
4. Na DAG **`aw_dw_etl_incremental`**: faça o mesmo. A primeira execução é a **carga completa** (cerca de 121 mil itens de venda).
5. Abra a aba **Graph** da DAG para ver os grupos de tarefas. O resumo da carga fica no log da tarefa **`gerar_evidencias`**.

Para conferir quantas linhas foram carregadas:

```powershell
docker exec aw_postgres psql -U postgres -d dw_adventureworks -c "SELECT entidade, linhas_extraidas FROM etl_control.log_execucao ORDER BY id;"
```

## 7. Demonstrar a carga incremental

1. Simule alterações na origem (um pedido novo, um produto reajustado, um cliente alterado e um pedido cancelado):

```powershell
Get-Content sql\simulacao\simular_alteracoes_oltp.sql | docker exec -i aw_postgres psql -U postgres -d adventureworks
```

2. No Airflow, rode a **`aw_dw_etl_incremental`** de novo (**Trigger**).
3. Veja o log das cargas: a nova execução extrai **só o que mudou** (por exemplo, 14 itens em vez de 121 mil).

```powershell
docker exec aw_postgres psql -U postgres -d dw_adventureworks -c "SELECT run_id, entidade, linhas_extraidas, watermark_anterior, watermark_novo FROM etl_control.log_execucao ORDER BY id;"
```

4. Rode a DAG mais uma vez sem simular nada: ela extrai 0 linhas, o que mostra que não duplica dados.

### Demonstrar a remoção de itens excluídos na origem

1. Apague o pedido mais recente da origem:

```powershell
Get-Content sql\simulacao\simular_exclusao_oltp.sql | docker exec -i aw_postgres psql -U postgres -d adventureworks
```

2. Rode a **`aw_dw_etl_incremental`** de novo. A tarefa **`fato.remover_excluidos`** apaga da fato os itens desse pedido.
3. Veja a auditoria, com o modo e as linhas extraídas, gravadas e excluídas:

```powershell
docker exec aw_postgres psql -U postgres -d dw_adventureworks -c "SELECT run_id, entidade, modo, linhas_extraidas, linhas_gravadas, linhas_excluidas FROM etl_control.log_execucao ORDER BY id DESC LIMIT 12;"
```

## 8. Conferir se origem e DW batem

```powershell
docker exec aw_postgres psql -U postgres -d adventureworks -c "SELECT count(*) AS itens, count(DISTINCT salesorderid) AS pedidos FROM sales.salesorderdetail;"
```

```powershell
docker exec aw_postgres psql -U postgres -d dw_adventureworks -c "SELECT count(*) AS itens, count(DISTINCT pedido_id) AS pedidos FROM dw.fato_vendas;"
```

Os dois devem mostrar os mesmos números. Se houver diferença, rode a DAG de novo para carregar o que falta.

## 9. Consultar os indicadores

Troque `vw_kpi09_mix_canal` por qualquer view da tabela de indicadores do [README](README.md#indicadores):

```powershell
docker exec aw_postgres psql -U postgres -d dw_adventureworks -c "SELECT * FROM dw.vw_kpi09_mix_canal ORDER BY ano, canal_venda;"
```

Análises de padrões (sazonalidade, recorrência, cesta e curva ABC):

```powershell
Get-Content sql\padroes\reconhecimento_padroes.sql | docker exec -i aw_postgres psql -U postgres -d dw_adventureworks
```

## 10. Ver os dados no DBeaver (opcional)

1. **Ctrl+Shift+N** → **PostgreSQL** → **Próximo**.
2. Host `localhost`, Port `5432`, Database `dw_adventureworks`, usuário `postgres`, senha `postgres` (marque **Salvar senha**).
3. Na aba **PostgreSQL**, marque **Mostrar todos os bancos de dados**.
4. **Testar conexão** (aceite baixar o driver) → **Concluir**.
5. As tabelas ficam em **dw_adventureworks → Esquemas → dw → Tabelas**. Para o diagrama estrela: botão direito em **dw → Visualizar Diagrama**.

## Uso do dia a dia

| O que fazer | Comando |
|---|---|
| Ligar (depois de reiniciar o PC) | Abrir o Docker Desktop e rodar `docker compose up -d` |
| Ver se está rodando | `docker ps` |
| Desligar (os dados ficam salvos) | `docker compose down` |
| Ver o log do Airflow | `docker logs aw_airflow` |
| Apagar tudo e começar do zero | `docker compose down -v` e repetir os passos 4 a 6 |
| Enviar alterações ao GitHub | `git add .`, `git commit -m "mensagem"` e `git push` |

## Problemas comuns

| Problema | Solução |
|---|---|
| `'docker' não é reconhecido` | Abra o Docker Desktop e um PowerShell novo |
| `Preencha POSTGRES_PASSWORD no .env` | Faltou o passo 3 (`Copy-Item .env.example .env`) |
| `port is already allocated` | Outro programa usa a porta 5432 ou 8080. Troque `POSTGRES_PORT` ou `AIRFLOW_PORT` no `.env` e rode `docker compose up -d` |
| Comando parado, sem progresso | O título do PowerShell começa com "Selecionar"? Aperte **Esc** |
| Airflow não abre | Espere 2 minutos; se continuar, veja `docker logs aw_airflow` |
| DAG vermelha (failed) | Clique na tarefa vermelha, aba **Logs**, e leia a última mensagem de erro |
| DBeaver: `password authentication failed` | Edite a conexão e digite a senha `postgres` de novo, na porta `5432` (não a de outro PostgreSQL instalado no Windows) |
| DBeaver não conecta em `localhost` | Troque o Host para `127.0.0.1` |
| Mudei a senha no `.env` e o banco não aceita | A senha do banco só muda ao recriá-lo: `docker compose down -v` e refaça os passos 4 a 6 |
