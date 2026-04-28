import market_data_project.pipelines.bronze_ingestion as bronze_ingestion
import market_data_project.pipelines.silver_processing as silver_processing
import market_data_project.pipelines.gold_modelling as gold_modelling
import market_data_project.pipelines.presentation_modelling as presentation


def main():

    print("Starting Bronze Ingestion Pipeline...")
    bronze_ingestion.main()
    print("Bronze Ingestion Pipeline completed successfully.")
    print("Starting Silver Processing Pipeline...")
    silver_processing.main()
    print("Silver Processing Pipeline completed successfully.")
    print("Starting Gold Processing Pipeline...")
    gold_modelling.main()
    print("Gold Processing Pipeline completed successfully.")
    print("Starting Presentation Pipeline...")
    presentation.main()
    print("Presentation Pipeline completed successfully.")


if __name__ == "__main__":
    main()