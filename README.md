# ETL Agrobusiness Project | PySpark | Medallion Architecture

---
title: "ETL Pipeline - Agrobusiness Data Lake"
author: "Edson Lourenço (Data Source: Bhadra Mohit / Kaggle)"
date: "2026-04-06"
description: "Data pipeline focused on farm and agriculture information, transforming raw CSVs into analytical tables on crop productivity and water consumption."
stack: 
  - "Python"
  - "PySpark"
  - "Delta Lake"
architecture: "Medallion Architecture (Bronze, Silver, Gold)"
data_catalog: "agrobusiness"
---

A step-by-step tutorial adapted to build a Data Engineering project (ETL with PySpark and Delta Lake) applying the Spec-Driven Development approach using GitHub Spec-Kit.

This approach helps move AI away from "winging it" (vibe coding) by providing clear data architecture context before any code is generated.

### 1. Installing Spec-Kit (CLI)
* **Prerequisite:** Install the Python package manager called `uv`. You can find installation options in the `uv` documentation for your operating system (Mac, Linux, or Windows) and run it in your terminal:
  * How to install on Windows: [https://docs.astral.sh/uv/#__tabbed_1_1](https://docs.astral.sh/uv/#__tabbed_1_2)
  * How to install on macOS/Linux: [https://docs.astral.sh/uv/#__tabbed_1_1](https://docs.astral.sh/uv/#__tabbed_1_1)
* **CLI Installation:** Once `uv` is installed, run the Spec-Kit CLI installation command in your terminal as described in the official [GitHub Spec Kit](https://github.com/github/spec-kit) documentation.
* **Validation:** Type `specify` in your terminal. The GitHub Spec-Kit "specify" logo should appear, confirming the installation.

### 2. Creating the Data Project
* Navigate to the folder where you want to create your Data Lake/ETL repository.
* Run the command: `specify init etl-agrobusiness`.
* Answer the assistant's questions:
  1. **AI Assistant:** Choose `copilot`.
  2. **Script:** Choose the option that matches your terminal (e.g. `SH`).
* Open the newly created project folder in VS Code.
* **Data Preparation:** Create the `/datalake/landing-zone/` folder at the project root and place the provided `agriculture_dataset.csv` file there (containing crop data, fertilizers, water usage, etc.). Dataset link: https://www.kaggle.com/datasets/bhadramohit/agriculture-and-farming-dataset?resource=download&select=agriculture_dataset.csv

### 3. Running in GitHub Copilot (The ETL Tutorial Process)

Open the GitHub Copilot chat. We will instruct the AI to think like a Data Engineer, walking through the concepts of the Medallion Architecture. Remember to click "Keep" after the AI generates or modifies files at each step.

#### Step A: Defining Engineering Principles (Constitution)
Here we define the data best practices the AI should follow throughout the entire project.
* **Command:** `/speckkit.constitution`
* **Prompt:**
  > "Create principles focused on Data Engineering, Clean Code, and reproducibility. The project will be an ETL pipeline in PySpark. The code must be modular, focused on idempotency (able to be re-run without duplicating data), and strictly follow the best practices of the Medallion Architecture (Bronze, Silver, and Gold). Include automated tests in this initial version."

#### Step B: Pipeline Specification (Transformations and Layers)
Here we detail the business logic and what will happen to the agriculture dataset at each stage.
* **Command:** `/speckkit.specify`
* **Prompt:**
  > "Build an ETL pipeline that processes farm data from a CSV file located at `/datalake/landing-zone/`.
  > Apply the Medallion Architecture with the following business rules in PySpark:
  > **Bronze Layer:** Perform raw ingestion of the CSV, adding only a metadata column with the ingestion timestamp (`ingestion_date`).
  > **Silver Layer:** Cleanse the Bronze layer data. Rename columns to snake_case convention (e.g. from 'Farm_Area(acres)' to 'farm_area_acres', 'Yield(tons)' to 'yield_tons', 'Water_Usage(cubic meters)' to 'water_usage_cubic_meters'). Remove duplicate records and ensure numeric types are correctly cast (Float/Double).
  > **Gold Layer:** Create business-value aggregations. Generate a table with the average productivity (`yield_tons`) by crop type (`crop_type`) and another table with total water usage (`water_usage_cubic_meters`) grouped by irrigation type (`irrigation_type`) and season (`season`)."

*(The AI will understand the dataset fields covering crop types, farming methods, and economic and sustainability metrics, then produce the specifications).*

#### Step C: Technical Planning and Data Architecture
This step defines the tools, formats, and infrastructure settings the AI should program.
* **Command:** `/speckkit.plan`
* **Prompt:**
  > "The application must be written in Python using PySpark. All data must be saved and read strictly in Delta Lake format.
  > The local Delta metastore must be configured in the `/lakehouse/` directory at the project root.
  > Configure the Spark Session to use a catalog called `agrobusiness`.
  > Within this catalog, the pipeline must structure data into the following logical schemas: `agriculture_bronze`, `agriculture_silver`, and `agriculture_gold`."

#### Step D: Breaking Down into Tasks (Action Plan)
The AI will cross-reference the technical architecture with the business rules to plan the ETL scripts.
* **Command:** `/speckkit.task`
* **Prompt:** *(Simply send the command with no additional text).*

*(Tutorial note: The AI will generate a `tasks.md` file breaking the project into phases, such as "Spark Session Setup with Delta", "Bronze Ingestion Script", "Silver Cleansing", and "Gold Aggregations". This perfectly documents your pipeline).*

#### Step E: PySpark Code Implementation
The phase where the AI finally executes the plan, creating the pipeline scripts.
* **Command:** `/speckkit.implement`
* **Prompt:** *(No additional prompt is needed).*

*(Note: The agent will code the PySpark `.py` scripts. It will read the CSV, apply Delta partitioning, create the local `agrobusiness` catalog, and register the tables in the requested schemas. During the process, the AI may ask for approvals to run commands or install libraries such as `pyspark` and `delta-spark`).*

**Why is this approach powerful?**
Instead of asking "create a pyspark script with this csv", we teach the AI agent *how* we want the data ecosystem to work. First we ensure the AI understands the farm business rules (crop types, climate, metrics), then we lock in the format (Delta) and catalog structure (`agrobusiness.agriculture_silver`), and only then do we allow it to write the code.
