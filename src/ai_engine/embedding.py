import os
from typing import List, Dict, Any
import chromadb
from chromadb.utils import embedding_functions

class CelestialEntityResolver:
    """
    Semantic search engine to resolve mismatched or synonymous celestial entity names 
    (e.g., matching 'Crab Nebula' to 'NGC 1952') using vector embeddings.
    """
    def __init__(self, db_path: str = "data/processed/chroma_db"):
        # Initialize a persistent local vector database client
        self.client = chromadb.PersistentClient(path=db_path)
        
        # Use a lightweight, highly efficient sentence transformer model for embeddings
        self.embedding_fn = embedding_functions.SentenceTransformerEmbeddingFunction(
            model_name="all-MiniLM-L6-v2"
        )
        
        # Get or create a collection specifically for astronomical cross-referencing
        self.collection = self.client.get_or_create_collection(
            name="astrosat_sources",
            embedding_function=self.embedding_fn,
            metadata={"hnsw:space": "cosine"} # Using Cosine similarity for normalized text matching
        )

    def index_catalog(self, catalog_data: List[Dict[str, Any]]) -> None:
        """
        Batched ingestion system to populate the vector space with standardized ISRO/SIMBAD sources.
        """
        ids = [str(item['id']) for item in catalog_data]
        documents = [item['standard_name'] for item in catalog_data]
        metadatas = [{"coordinates": item['coords']} for item in catalog_data]

        # Upsert handles both inserting new records and updating existing ones cleanly
        self.collection.upsert(
            ids=ids,
            documents=documents,
            metadatas=metadatas
        )

    def resolve_entity(self, extracted_name: str, n_results: int = 1) -> List[Dict[str, Any]]:
        """
        Queries the vector space to find the closest semantic match for an ambiguous text string.
        """
        try:
            results = self.collection.query(
                query_texts=[extracted_name],
                n_results=n_results
            )
            return results
        except Exception as e:
            # Production-grade logging and graceful error handling
            print(class_name := self.__class__.__name__, f"Error during entity resolution: {e}")
            return []
