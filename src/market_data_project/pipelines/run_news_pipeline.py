import market_data_project.pipelines.news_landing_ingestion as news_landing



def main():

    print("Starting News Landing Ingestion Pipeline...")
    news_landing.main()
    print("News Landing Ingestion Pipeline completed successfully.")
    # print("Starting Silver Processing Pipeline...")
    # silver_processing.main()
    # print("Silver Processing Pipeline completed successfully.")
    # print("Starting Gold Processing Pipeline...")
    # gold_modelling.main()
    # print("Gold Processing Pipeline completed successfully.")



if __name__ == "__main__":
    main()