# Lakehouse Fiscal & Macroeconômico (BCB / SGS)

Pipeline de Engenharia de Dados ponta a ponta construído no **Databricks** utilizando **Arquitetura Medalhão (Bronze, Silver e Gold)**, **Unity Catalog**, **Auto Loader**, **Delta Lake (`MERGE INTO` + Change Data Feed)** e **Databricks Asset Bundles (`databricks.yml`)**.

---

## 0. Pergunta de Negócio
> **Como evoluiu a Dívida Bruta do Governo Geral (% do PIB) entre 2006 e hoje, e como ela se relaciona com a inflação (IPCA) no mesmo período?**
>
> Duas tabelas Gold respondem a essa pergunta: `divida_bruta_anual` — a trajetória anual da dívida (média, mínima, máxima, fechamento e variação em p.p.) — e `cruzamento_divida_ipca_mensal` — o cruzamento mensal dívida × IPCA, com inflação acumulada em 12 meses (juros compostos) e o enquadramento frente à banda da meta de inflação (1,5% a 4,5%).

---

## 1. Fonte de Dados e Escopo
Os dados são extraídos diretamente da API pública do **Sistema Gerenciador de Séries Temporais (SGS) do Banco Central do Brasil** (sem necessidade de autenticação/chave):
* **Endpoint base:** `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{serie}/dados?formato=json`
* **Série `13762`:** Dívida Bruta do Governo Geral (% PIB) — Metodologia utilizada a partir de 2008 (periodicidade mensal).
* **Série `433`:** Índice Nacional de Preços ao Consumidor Amplo — IPCA (variação percentual mensal).
* **Autenticação:** nenhuma — a API é 100% pública, sem chave ou token. Portanto não existe segredo a proteger: nenhuma chave no repositório ou no histórico do git.

---

## 2. Arquitetura do Pipeline e Governança (Unity Catalog)


API BCB (SGS) ──► Volume Landing (/Volumes/.../landing/serie=X)
│
▼  [01_bronze_ingestao.ipynb - Auto Loader]
Camada BRONZE (bcb_sgs_serie_13762 / bcb_sgs_serie_433)
│
▼  [02_silver_transformacao.ipynb - DQ + MERGE INTO]
Camada SILVER (indicadores_economicos)
│
▼  [03_gold_analitico.ipynb - SQL Analítico]
Camada GOLD (divida_bruta_anual / cruzamento_divida_ipca_mensal)



* **Catálogo:** `lakehouse_fiscal`
* **Schemas:** `bronze`, `silver`, `gold`
* **Volumes:** `lakehouse_fiscal.bronze.landing` e `lakehouse_fiscal.bronze.checkpoints`

---

## 3. Modelagem, Grão, Chave e Idempotência

| Camada | Tabela(s) | Grão (Granularidade) | Chave Natural / Estratégia de Escrita |
| :--- | :--- | :--- | :--- |
| **Bronze** | `bcb_sgs_serie_13762`<br>`bcb_sgs_serie_433` | 1 registro bruto por observação divulgada na API | Ingestão incremental via **Auto Loader** (`cloudFiles`) com `.trigger(availableNow=True)` e checkpoint isolado por série. |
| **Silver** | `indicadores_economicos` | 1 registro único por `(codigo_serie, data_referencia)` | **`MERGE INTO`** idempotente. Como o BCB realiza revisões retroativas na Dívida Bruta/PIB, o `MERGE` atualiza registros existentes apenas quando há alteração de valor ou status (`target.valor <> source.valor`). O notebook executa o `MERGE` duas vezes seguidas e **falha se a segunda execução mexer em qualquer linha** — a prova de idempotência (0 linhas) sai impressa na saída. |
| **Gold 1** | `divida_bruta_anual` | 1 registro por `ano` | `CREATE OR REPLACE TABLE` consolidando média, mínima, máxima, fechamento anual e variação em p.p. |
| **Gold 2** | `cruzamento_divida_ipca_mensal` | 1 registro por `data_referencia` (mês/ano) | `CREATE OR REPLACE TABLE` cruzando Dívida Bruta (% PIB), IPCA mensal e IPCA acumulado em 12 meses (juros compostos). |

---

## 4. Dashboard (AI/BI)

**[Clique aqui para abrir o dashboard publicado (gráficos renderizados)](https://dbc-bdc8717d-0227.cloud.databricks.com/dashboardsv3/01f1ef8dcee11851a857ddb452033d73?o=7474650799964362)** — ou abra o arquivo `Relatorio Fiscal BCB.lvdash.json` (a definição versionada do dashboard) direto no Databricks.

O arquivo **`Relatorio Fiscal BCB.lvdash.json`** (neste repositório) é um dashboard AI/BI versionado junto com o pipeline, com:

* **4 KPIs:** Dívida Bruta (% PIB) no último fechamento, variação anual (p.p.), IPCA acumulado em 12 meses e meses com IPCA-12m acima do teto da meta;
* **Gráfico 1:** evolução anual da Dívida Bruta (% PIB) — fechamento e média do ano (2006–hoje);
* **Gráfico 2:** IPCA por ano — acumulado no ano e média mensal;
* **Gráfico 3:** variação anual do fechamento da dívida (p.p.);
* **Gráfico 4:** cruzamento mensal Dívida (% PIB) × IPCA-12m em eixo duplo;
* **Gráfico 5:** meses por enquadramento na banda da meta de inflação (1,5%–4,5%);
* **Tabela:** resumo anual completo (fechamento, média, mínima, máxima, variação, meses apurados).

Os datasets do dashboard são *metric views* locais sobre as tabelas Gold e Silver — nenhuma tabela de dados é alterada para servir o dashboard. Para usá-lo: importe o arquivo em **Dashboards → Create dashboard → Upload file**, ou abra-o direto do workspace.

### Recursos de Governança na Silver
* **Contrato explícito:** Schema tipado (`DATE`, `DECIMAL(12,4)`, `TIMESTAMP` padronizado em **UTC**), `PRIMARY KEY` informativa (`NOT ENFORCED`) e `COMMENT` em todas as colunas.
* **Auditoria:** `delta.enableChangeDataFeed = true` habilitado para rastreamento de alterações históricas.

### Resiliência da Extração (Bronze)
* **Retry com backoff exponencial:** até 5 tentativas por janela (de até 10 anos) com espera crescente (2, 4, 8, 16 s), cobrindo falhas transitórias da API.
* **Validação de content-type antes do parse:** o BCB pode responder **HTTP 200 com uma página HTML** ("Requisição inválida!") em vez de JSON durante bloqueios ou indisponibilidades — comportamento já observado na prática. Isso antes estourava um `JSONDecodeError` críptico no `resp.json()`; agora a resposta é barrada com erro explícito contendo a URL consultada, o content-type recebido e um trecho do corpo.
* **Erros acionáveis:** todas as mensagens de falha (inclusive a definitiva após o retry) incluem a URL consultada para diagnóstico rápido.

---

## 5. Regras de Data Quality (Camada Silver)
Antes da carga na Silver, todos os registros passam por 3 validações automatizadas:
1. **Integridade de Chave e Valor (Crítica):** `codigo_serie`, `data_referencia` e `valor` não podem ser nulos. *Ação:* Descarte do registro inválido.
2. **Janela Temporal Válida (Crítica):** `data_referencia` deve estar entre `1990-01-01` e a data corrente. *Ação:* Descarte do registro fora do intervalo.
3. **Faixa Esperada de Negócio (Alerta):** Valores negativos (como meses de deflação no IPCA) ou superiores a `150%` recebem a flag `ALERTA_VARIACAO` na coluna `dq_status`, enquanto os demais recebem `APROVADO`. *Ação:* Preservação do dado com rastreabilidade para consumo analítico.

---

## 6. Orquestração via Asset Bundle (`databricks.yml`)
* **Execução Paralela na Bronze:** `bronze_divida_pib` e `bronze_ipca` executam simultaneamente em pastas e checkpoints isolados.
* **Execução Sequencial na Silver:** `silver_ipca` depende de `silver_divida_pib` (`depends_on`) para evitar conflitos de escrita concorrente (`ConcurrentAppendException`) na tabela Delta compartilhada.
* **Parâmetros Globais do Job:** `ano` (`"todos"` para carga histórica em janelas de até 10 anos ou `"2026"` para carga corrente) e `extrair` (`"sim"` / `"nao"`).
* **Deploy em dev:** `databricks bundle deploy -t dev` cria o job `[dev paulobbz] Pipeline Lakehouse Fiscal BCB` (prefixo automático do modo development) e o vincula aos arquivos-fonte do repo (source-linked): edições nos notebooks valem na próxima run sem redeploy.