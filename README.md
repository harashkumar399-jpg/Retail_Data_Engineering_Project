# Retail Q — Use Case

## 🏢 Background

- Retail businesses generate large volumes of **CRM, inventory, and transaction data**.
- Data exists across **multiple systems and file formats**, making unified analytics difficult.
- Business teams **need quick insights** into sales, customers, products, and inventory.

## ⚠️ Problem

- Retail data is spread across **disconnected sources**, creating **data silos**.
- Traditional pipelines make data processing slow and **difficult to scale**.
- Business users **lack self-service analytics** for retail operations and sales insights.

## 💡 Solution Approach

- Built a **retail analytics platform** on Databricks using **Medallion Architecture** (Bronze → Silver → Gold).
- Integrated **Salesforce, PostgreSQL, and cloud storage data**.
- Created retail **dashboards** and a **Databricks Genie AI interface** for self-service insights.

## 🏗️ Project Architecture

![Project Architecture](images/project_architecture.png)

## 🗂️ Tables Schema

![Tables Schema](images/tables_schema.png)
