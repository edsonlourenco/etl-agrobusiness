# Projeto ETL Agrobusiness | PySpark | Medallion Architecture

---
title: "Pipeline ETL - Agrobusiness Data Lake"
author: "Edson Lourenço (Fonte de Dados: Bhadra Mohit / Kaggle)"
date: "2026-04-06"
description: "Pipeline de dados focado em informações de fazendas e agricultura, transformando CSVs brutos em tabelas analíticas sobre produtividade de colheita e consumo de água."
stack: 
  - "Python"
  - "PySpark"
  - "Delta Lake"
architecture: "Medallion Architecture (Bronze, Silver, Gold)"
data_catalog: "agrobusiness"
---

Passo a passo didático adaptado para criar um projeto de Engenharia de Dados (ETL com PySpark e Delta Lake) aplicando a abordagem de Desenvolvimento Orientado a Especificações (Spec-Driven Development) com o GitHub Spec-Kit.

Essa abordagem ajuda a tirar a IA do "improviso" (vibe coding), fornecendo um contexto claro de arquitetura de dados antes da geração do código.

### 1. Instalação do Spec-Kit (CLI)
* **Pré-requisito:** Instalar o gerenciador de pacotes do Python chamado `uv`. Você pode encontrar as opções de instalação na documentação do `uv` de acordo com o seu sistema operacional (Mac, Linux ou Windows) e rodar no seu terminal:
  * Como instalar no WIndows: [https://docs.astral.sh/uv/#__tabbed_1_1](https://docs.astral.sh/uv/#__tabbed_1_2)
  * Como instalar no macOS/Linux: [https://docs.astral.sh/uv/#__tabbed_1_1](https://docs.astral.sh/uv/#__tabbed_1_1)
* **Instalação da CLI:** Após ter o `uv` instalado, execute o comando de instalação da CLI do Spec-Kit no seu terminal conforme a documentação oficial do [GitHub Spec Kit](https://github.com/github/spec-kit).
* **Validação:** Digite `specify` no terminal. O logotipo "specify" do GitHub Spec-Kit deve aparecer, confirmando a instalação.

### 2. Criação do Projeto de Dados
* Navegue até a pasta onde deseja criar o repositório do seu Data Lake/ETL.
* Execute o comando: `specify init etl-agrobusiness`.
* Responda às perguntas do assistente:
  1. **IA Assistente:** Escolha `copilot`.
  2. **Script:** Escolha a opção correspondente ao seu terminal (ex: `SH`).
* Abra a pasta do projeto recém-criado no VS Code.
* **Preparação dos Dados:** Crie a pasta `/datalake/landing-zone/` na raiz do projeto e insira o arquivo `agriculture_dataset.csv` fornecido (contendo dados de safra, fertilizantes, uso de água, etc.). Link do dataset: https://www.kaggle.com/datasets/bhadramohit/agriculture-and-farming-dataset?resource=download&select=agriculture_dataset.csv

### 3. Execução no GitHub Copilot (O Processo Didático do ETL)

Abra o chat do GitHub Copilot. Iremos instruir a IA a pensar como um Engenheiro de Dados, passando pelos conceitos da arquitetura de medalhão. Lembre-se de clicar em "Keep" (Manter) após a IA gerar ou modificar os arquivos em cada etapa.

#### Passo A: Definição dos Princípios de Engenharia (Constituição)
Aqui definimos as boas práticas de dados que a IA deve seguir durante todo o projeto.
* **Comando:** `/speckkit.constitution`
* **Prompt:**
  > "Crie princípios focados em Engenharia de Dados, Clean Code e reprodutibilidade. O projeto será um pipeline de ETL em PySpark. O código deve ser modular, focado na idempotência (poder ser reexecutado sem duplicar dados) e seguir rigorosamente as melhores práticas da Medallion Architecture (Bronze, Silver e Gold). Inclua testes automatizados nesta versão inicial."

#### Passo B: Especificação do Pipeline (Transformações e Camadas)
Aqui detalhamos a lógica de negócios e o que acontecerá com o dataset de agricultura em cada etapa.
* **Comando:** `/speckkit.specify`
* **Prompt:**
  > "Construa um pipeline de ETL que processe os dados de uma fazenda a partir de um arquivo CSV localizado em `/datalake/landing-zone/`. 
  > Aplique a Arquitetura Medalhão com as seguintes regras de negócio em PySpark:
  > **Camada Bronze:** Faça a ingestão raw (bruta) do CSV adicionando apenas uma coluna de metadados com o timestamp de ingestão (`ingestion_date`).
  > **Camada Silver:** Limpe os dados da camada Bronze. Renomeie colunas para o padrão snake_case (ex: de 'Farm_Area(acres)' para 'farm_area_acres', 'Yield(tons)' para 'yield_tons', 'Water_Usage(cubic meters)' para 'water_usage_cubic_meters'). Remova registros duplicados e garanta que tipos numéricos sejam convertidos corretamente (Float/Double).
  > **Camada Gold:** Crie agregações de valor para o negócio. Gere uma tabela com a média de produtividade (`yield_tons`) por tipo de cultivo (`crop_type`) e outra tabela com o uso total de água (`water_usage_cubic_meters`) agrupado por tipo de irrigação (`irrigation_type`) e estação (`season`)."

*(A IA entenderá os campos do dataset que englobam os tipos de cultura, métodos de cultivo e métricas econômicas e de sustentabilidade, criando as especificações)*.

#### Passo C: Planejamento Técnico e Arquitetura de Dados
Este passo define as ferramentas, formatos e configurações de infraestrutura que a IA deve programar.
* **Comando:** `/speckkit.plan`
* **Prompt:**
  > "A aplicação deve ser escrita em Python utilizando PySpark. Todos os dados devem ser salvos e lidos estritamente no formato Delta Lake.
  > O metastore local do Delta deve ser configurado no diretório `/lakehouse/` na raiz do projeto.
  > Configure o Spark Session para utilizar um catálogo chamado `agrobusiness`. 
  > Dentro deste catálogo, o pipeline deve estruturar os dados nos seguintes schemas lógicos: `agriculture_bronze`, `agriculture_silver` e `agriculture_gold`."

#### Passo D: Divisão em Tarefas (Plano de Ação)
A IA cruzará a arquitetura técnica com as regras do negócio para planejar os scripts do ETL.
* **Comando:** `/speckkit.task`
* **Prompt:** *(Basta enviar o comando sem texto adicional)*.
*(Nota didática: A IA vai gerar um arquivo `tasks.md` dividindo o projeto em fases, como "Configuração do Spark Session com Delta", "Script de Ingestão Bronze", "Limpeza Silver" e "Agregações Gold". Isso documenta perfeitamente o seu pipeline).*

#### Passo E: Implementação do Código PySpark
A fase onde a IA finalmente executa o plano, criando os scripts do pipeline.
* **Comando:** `/speckkit.implement`
* **Prompt:** *(Nenhum prompt adicional é necessário)*.
*(Nota: O agente irá codificar os scripts `.py` do PySpark. Ele fará as leituras do CSV, aplicará o particionamento do Delta, criará o catálogo `agrobusiness` local e registrará as tabelas nos schemas solicitados. Durante o processo, a IA pode pedir aprovações para executar comandos ou instalar bibliotecas como `pyspark` e `delta-spark`)*.

**Por que essa abordagem é poderosa?**
Ao invés de pedir "crie um script pyspark com esse csv", nós ensinamos o agente de IA *como* queremos o ecossistema de dados. Primeiro garantimos que a IA compreendeu as regras do negócio da fazenda (tipos de safra, clima, métricas), depois cravamos o formato (Delta) e a estruturação dos catálogos (`agrobusiness.agriculture_silver`), para só então permitir que ela escreva o código.
