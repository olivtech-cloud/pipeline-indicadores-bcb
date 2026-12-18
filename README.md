# pipeline-indicadores-bcb

Pipeline diário com Databricks, Delta Lake e APIs do Banco Central (dólar, Selic e IPCA).

## O problema
Manter, todo dia, um histórico confiável de dólar, Selic e inflação, e entregar tabelas prontas para comparar anos, sem duplicar dados e avisando quando algo parece errado.

## Como funciona
Um job do Databricks (`job_bcb`) roda todo dia às 20h30 (America/Sao_Paulo) com três tarefas:

1. **coletar_indicadores_bcb** (`pipeline_bcb.py`): busca dólar e Selic efetiva na API do Banco Central, converte os tipos, junta as séries pela data, roda checagens de qualidade (tabela não vazia, sem nulos, sem datas duplicadas, dólar maior que zero) e atualiza a tabela Delta com `MERGE`. Com retry.
2. **atualizar_camadas** (`atualizar_camadas.py`): atualiza a Selic meta e o IPCA, reconstrói as tabelas gold e confere que a gold não perdeu dias em relação à base. Depende da coleta. Com retry.
3. **aviso_variacao** (`aviso_variacao.py`): compara o dólar do dia mais recente com o do dia anterior e sinaliza se a variação for de 4% ou mais. Depende da coleta. Sem retry.

Se qualquer tarefa falhar, o job manda um email.

## Camadas
- **Bronze** (`bronze.bcb_raw`): dado cru, como veio da API. Carregada manualmente, ainda não faz parte do job.
- **Silver**: `indicadores_bcb` (dólar e Selic efetiva, dias úteis), `selic_meta` (todos os dias do calendário) e `ipca_mensal` (um valor por mês).
- **Gold**: `indicadores_diarios` (dólar, Selic meta, IPCA acumulado em 12 meses e juro real) e `resumo_anual` (médias por ano, comparando o mesmo período).

## Resultados
Dólar e Selic meta, de 2022 a 2026 (as escalas são diferentes: o dólar fica entre 4,5 e 6,2 e a Selic meta entre 9,25 e 15):

![Dólar e Selic meta](selic%20dolar.jpg)

Dólar, de 2022 a 2026:

![Dólar](dolar.jpg)

Resumo anual, comparando o mesmo período (1º de janeiro até 17/12/2026):

![Resumo anual](resumo%20anual.png)

Em 2022 o juro real aparece vazio porque o IPCA acumulado em 12 meses só existe a partir de dezembro de 2022.

Observação sobre os dados: em 26/10/2026 o dólar subiu 9,19% em um dia, o maior movimento da série. Conferi em outras fontes que o movimento foi real, e não erro de dado. O projeto mostra o que aconteceu, não explica o porquê.

## Decisões
- **`MERGE` em vez de `append` ou `overwrite`:** cada execução traz os 20 últimos dias, então `append` duplicaria linhas e `overwrite` apagaria o histórico. Com `MERGE` o job pode rodar quantas vezes for preciso sem alterar o resultado.
- **Cada série na sua granularidade:** o IPCA é mensal e o dólar é diário. Guardei em tabelas separadas, em vez de repetir o IPCA em todos os dias do mês, o que distorceria médias.
- **Aviso em vez de parar o job:** uma variação grande pode ser real (como a de 26/10). Por isso a checagem de variação só avisa, e as checagens de dado certamente errado (nulos, datas duplicadas) param o notebook.
- **Retry só onde ajuda:** falha de API costuma ser passageira, então a coleta tem retry. O aviso falha de propósito e não tem.
- **Comparação justa entre anos:** o resumo usa o mesmo período em todos os anos, e não o ano inteiro contra um ano incompleto.

## Problemas que encontrei e como resolvi
- A API aceita no máximo 20 valores em `ultimos/N`. Pedi 30 e recebi erro 400 que virou uma tabela com coluna errada. Passei a checar o status da resposta (`raise_for_status`).
- A série da Selic meta traz datas futuras. Passei a filtrar `data <= hoje` antes de gravar e removi as linhas futuras que já tinham entrado.
- O servidor roda em UTC, e à noite o "hoje" dele já é o dia seguinte. Passei a usar a data de Brasília.
- O job apontava para um notebook com o nome errado (`ResourceNotFound`). Corrigi o caminho.
- No serverless, "sem retry" não bastava: a auto-otimização podia tentar de novo. Desliguei na tarefa do aviso.
- A Selic meta e o IPCA ficaram desatualizados porque só a base era atualizada pelo job. Criei a tarefa `atualizar_camadas`.

## Limitações
- O juro real usa o IPCA do mês anterior. Nos primeiros dias de cada mês isso usa um número que ainda não tinha sido divulgado (o IPCA sai por volta do dia 10). É uma simplificação.
- A camada bronze é carregada à mão e sobrescrita a cada carga, e não guarda histórico de cada coleta.
- As tabelas gold são reconstruídas inteiras a cada execução.
- Ainda não há testes automatizados.

## Tecnologias
Python, SQL, PySpark, Databricks (Jobs), Delta Lake, APIs REST (SGS do Banco Central).

## Próximos passos
- Colocar a bronze no job, guardando cada coleta
- Painel com os comparativos
- Cruzar com dados de gastos públicos
