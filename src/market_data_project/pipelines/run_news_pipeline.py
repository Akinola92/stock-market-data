import market_data_project.pipelines.news_landing_ingestion as news_landing



def main():

    print("Starting News Landing Ingestion Pipeline...")
    news_landing.main()
    print("News Landing Ingestion Pipeline completed successfully.")




if __name__ == "__main__":
    main()