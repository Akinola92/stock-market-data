import market_data_project.pipelines.bronze_ingestion as bronze_ingestion
import market_data_project.pipelines.silver_processing as silver_processing
import market_data_project.transforms.news_landing as news_landing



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