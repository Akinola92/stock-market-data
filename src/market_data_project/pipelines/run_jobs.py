import market_data_project.pipelines.bronze_ingestion as bronze_ingestion
import market_data_project.pipelines.silver_processing as silver_processing



def main():

    print("Starting Bronze Ingestion Pipeline...")
    bronze_ingestion.main()
    print("Bronze Ingestion Pipeline completed successfully.")
    print("Starting Silver Processing Pipeline...")
    silver_processing.main()
    print("Silver Processing Pipeline completed successfully.")




if __name__ == "__main__":
    main()