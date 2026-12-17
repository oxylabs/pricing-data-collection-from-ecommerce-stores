# Pricing Data Collection from E-Commerce Stores

[![Oxylabs promo code](https://raw.githubusercontent.com/oxylabs/product-integrations/refs/heads/master/Affiliate-Universal-1090x275.png)](https://oxylabs.io/pages/gitoxy?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&utm_campaign=banner&groupid=877)

<p align="left">
  <a href="https://oxylabs.io/?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&utm_campaign=banner&groupid=877"><img src="https://img.shields.io/badge/%F0%9F%9A%80_Get_Started-FF6B35?style=for-the-badge" alt="Get started"></a>
  <a href="https://developers.oxylabs.io/products/web-api?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&utm_campaign=banner&groupid=877"><img src="https://img.shields.io/badge/%F0%9F%93%9A_Documentation-4A90E2?style=for-the-badge" alt="Documentation"></a>
  <a href="https://dashboard.oxylabs.io/?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&utm_campaign=banner&groupid=877"><img src="https://img.shields.io/badge/%F0%9F%93%8A_Dashboard-2EA44F?style=for-the-badge" alt="Dashboard"></a>
  <a href="https://discord.gg/Pds3gBmKMH"><img src="https://img.shields.io/badge/%F0%9F%92%AC_Discord-5865F2?style=for-the-badge" alt="Discord"></a>
  <a href="https://www.youtube.com/@oxylabs"><img src="https://img.shields.io/badge/%E2%96%B6%EF%B8%8F_YouTube-FF0000?style=for-the-badge" alt="YouTube"></a>
</p>

During the webinar on “Driving E-Commerce Success Through Pricing Data: Are You Getting It Right?”, our engineering manager showcased how to collect product pricing data from https://books.toscrape.com, using Oxylabs [<u>Web Crawler</u>](https://oxylabs.io/products/web-api/scrape?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877) and [<u>Web Scraper API</u>](https://developers.oxylabs.io/products/web-scraper-api?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877). In this repository, you will find the Apache Airflow DAGs used during the webinar.

> Web Scraper API is currently available to existing customers only — the documentation now lists it as *Web Scraper API (Classic)*. New projects should start with [Web API](https://oxylabs.io/products/web-api?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877).

- [What the DAGs do](#what-the-dags-do)
- [Apache Airflow setup](#apache-airflow-setup)
- [Setup](#setup)
- [Practical use cases](#practical-use-cases)
- [Why choose Oxylabs?](#why-choose-oxylabs)
- [FAQ](#faq)
- [Learn more](#learn-more)
- [Contacts](#contacts)

## What the DAGs do

The pipeline is an Apache Airflow project with two moving parts. One DAG discovers product URLs on a store, the other visits each one, pulls the price and writes it to a local SQLite database — so a price history builds up on every scheduled run rather than being fetched on demand.

Airflow is what makes that practical: retries per task, a schedule you can reason about, and a UI showing which run failed and where. The collection itself is an API call per page, so the DAGs stay short and most of the code is scheduling and storage.

The demonstration target is `books.toscrape.com`, a site published for exactly this purpose. Pointing the same DAGs at a real store means changing the target and the parsing instructions, not the structure. 

## Apache Airflow setup
Follow official documentation `https://airflow.apache.org/docs/apache-airflow/stable/installation/index.html`

## Setup
1. Copy the contents of the files into your Apache Airflow project.
2. Configure your Oxylabs credentials in the `settings.py` file.
3. Specify the absolute path to the `database.db` file located in the `dags` folder.
4. Execute the DAGs using the Apache Airflow UI.

Watch the webinar to learn more about pricing data collection and follow the steps taken in the webinar to do it successfully. 

The webinar recording is available on our [<u>web</u>](https://oxylabs.io/resources/webinars?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877), next to all other web scraping-related webinars.

We wish you a smooth data collection. 

## Practical use cases

| Use case | What the pipeline does |
| --- | --- |
| Discovering products | Crawling a store's listing pages for product URLs |
| Collecting prices | One API request per product page, parsed into fields |
| Building a price history | Writing every run's results to the SQLite database in `dags` |
| Scheduling | Airflow DAG runs on a fixed interval, with retries per task |
| Credentials | Oxylabs credentials kept in `settings.py`, outside the DAG code |
| Operating it | Triggering, monitoring and re-running from the Airflow UI |

## Why choose Oxylabs?

- **Access handled for you:** JavaScript rendering, proxy rotation and traffic challenges are the service's problem, not your code's.
- **Built for scale:** the same infrastructure behind millions of daily requests, with a 195+ country proxy pool underneath.
- **Output you can use:** Markdown, HTML, structured JSON or a screenshot, chosen per request.
- **Pay for results, not attempts:** you are charged for successfully delivered results — see [pricing](https://oxylabs.io/products/web-api/scrape/pricing?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877).
- **Support around the clock:** 24/7 support, trusted by 15,000+ clients globally.

To evaluate our products before purchasing, you may request a free trial by submitting an inquiry. Free trials are subject to approval and involve no upfront commitment.

## FAQ

### What do I need before running this?

A working Apache Airflow installation, the files from this repository copied into its project, Oxylabs credentials in `settings.py`, and the absolute path to `database.db` filled in.

### Why Airflow rather than a cron job?

Because price collection is a pipeline, not one script: discovery feeds collection, tasks fail individually, and reruns need to be targeted. Airflow gives retries, dependencies and a history of runs without writing that scaffolding yourself.

### Can I point it at a different store?

Yes. The structure is target-agnostic — the discovery step and the parsing instructions are what change. For common e-commerce targets, [Web API](https://oxylabs.io/products/web-api?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877) returns parsed fields directly.

### Where is the collected data stored?

In the SQLite file in the `dags` folder, which is enough for a demonstration and for small runs. For production volumes, point the writing step at a database server instead.

### Is there a recording of the webinar?

Yes, on the [webinars page](https://oxylabs.io/resources/webinars?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877), alongside the other web scraping sessions.

## Learn more

- [Web API](https://oxylabs.io/products/web-api?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877) — managed fetching, rendering and parsing, and its [documentation](https://developers.oxylabs.io/products/web-api?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877)
- [Web Scraper API (Classic) documentation](https://developers.oxylabs.io/products/web-scraper-api?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877) — the product used in the webinar
- [building-scraping-pipeline-apache-airflow](https://github.com/oxylabs/building-scraping-pipeline-apache-airflow) — the Airflow pipeline tutorial in full
- [Webinars](https://oxylabs.io/resources/webinars?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877)
- [Pricing](https://oxylabs.io/products/web-api/scrape/pricing?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877)
- [Web scraping tutorials](https://github.com/oxylabs/web-scraping-tutorials) — the full index of Oxylabs tutorial repositories

## Contacts

If you have questions or need support, reach out at [support@oxylabs.io](mailto:support@oxylabs.io), through live chat on the [Oxylabs Dashboard](https://dashboard.oxylabs.io/?utm_source=github&utm_medium=referral&utm_content=pricing-data-collection-from-ecommerce-stores&groupid=877), or join our [Discord community](https://discord.gg/Pds3gBmKMH). You can also watch on [YouTube](https://www.youtube.com/@oxylabs) and follow Oxylabs on [GitHub](https://github.com/oxylabs). For enterprise inquiries, contact your dedicated account manager.
