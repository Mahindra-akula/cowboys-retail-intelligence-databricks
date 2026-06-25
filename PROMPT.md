# Demo Prompt

We are a Fortune 500 CPG company — think beverages and snacks — selling through 18 retail partners across North America and Europe. Every retail partner sends us a weekly sell-out file — what our products sold at their stores that week. These files land in Azure Blob Storage every Monday morning between 2am and 8am.
The problem: our commercial planning team sits down every Monday at 9am to review last week's performance. Right now they are looking at incomplete data — some partner files have not arrived yet, some have wrong column names, some have revenue in local currency instead of USD, and some partners send the same week's data twice by mistake.
We want a data pipeline that by 8:45am every Monday — before the 9am meeting — gives the commercial team a clean, unified view of sell-out performance by product category, by retail partner, and by country. They use Power BI. They are not technical.
One more thing — our finance team needs to trust these numbers for month-end close. They want to know exactly which partner files were used, what the data quality looked like, and they want to be able to reproduce any number they see in a report as of any past Monday.
Please design and build this

GDPR and data residency:

"Yes — GDPR applies to our European partner data. We have already agreed with our legal team that EU data must stay in Azure West Europe region. North America data is in Azure East US 2. So yes — you will need to handle two storage regions."

How many files per partner:

"One file per partner per week. Eighteen partners, so eighteen files maximum every Monday. Some partners are North America only, some are Europe only, three partners span both regions and send one combined file."

If a file does not arrive:

"Good question. We want the dashboard to show last week's data for that partner with a clear banner — 'File not received for week ending [date] — showing prior week.' Do not leave it blank and do not block the whole dashboard because one partner is missing."

Weekly incremental or full refresh:

"Full weekly snapshot. Each file contains all sell-out data for that partner for the prior week — Monday through Sunday. It is not incremental. Every week is a complete picture of that week."

Historical data:

"We have two years of historical weekly files in Azure Blob Storage already. They are in the same format — mostly. Some older files have slightly different column names because partners changed their systems. We would like the pipeline to handle those too eventually but for now focus on the current week's files."

Currency:

"European partners send revenue in EUR. One Canadian partner sends in CAD. Everyone else is USD. We need everything converted to USD for the unified view. Use a fixed rate for now — we will connect to a live FX API later."

Duplicate files:

"Yes — two partners historically send the same file twice with a slightly different filename. Like partner_week42_v1.csv and partner_week42_v2.csv. We want the latest version used, not both."

The grain of a sell-out file row:

"Each row is one product SKU at one store for the whole week. So store, SKU, units sold, revenue, week ending date. Some partners group by product category instead of SKU — they do not send individual SKU detail."

Key columns:

"Every partner should have: store identifier, product category, revenue, units sold, and week ending date. Column names differ — some call it store_id, some call it outlet_code, some call it location. Revenue might be called sales, revenue, or net_sales. Week ending date might be called week_end, period_end, or report_date."

Finance audit and retention:

"Seven years retention. They want to reproduce any Monday dashboard exactly as it appeared — meaning if we reprocess a file, the historical view should not change. And they want to see which file was used, when it arrived, and what the quality looked like for that specific week."

How far back for time travel:

"Any Monday in the last seven years. But realistically the finance team audits within the current fiscal year — so the last 52 weeks is the practical requirement."

Power BI vs Databricks AI/BI:

"Power BI is a fixed requirement for the commercial team — they are trained on it and it connects to our existing Microsoft ecosystem. But if Databricks AI/BI can sit alongside it for the data engineering team's monitoring dashboards, we are open to that."

OK I will go with a batch initial process within metallic architecture and I will have a job scheduled to kick off at 8:00 AM and start processing the files for the week. 