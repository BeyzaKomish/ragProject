import weaviate
from weaviate.classes.config import Property, DataType, Configure
from sentence_transformers import SentenceTransformer
import os
import re
import pypdf

# --- CONFIGURATION ---
DATA_FOLDER = "data"
COLLECTION_NAME = "Instructions"

# 1. Load Multilingual Model
print("⏳ Loading Multilingual Model...")
embed_model = SentenceTransformer('paraphrase-multilingual-MiniLM-L12-v2')

# 2. Connect to Port 8090
client = weaviate.connect_to_custom(
    http_host="localhost",
    http_port=8090,
    http_secure=False,
    grpc_host="localhost",
    grpc_port=50051,
    grpc_secure=False,
)

def create_collection():
    if client.collections.exists(COLLECTION_NAME):
        client.collections.delete(COLLECTION_NAME)
    
    # Configure HNSW index explicitly for Cosine distance
    client.collections.create(
        name=COLLECTION_NAME,
        properties=[
            Property(name="content", data_type=DataType.TEXT),
            Property(name="source", data_type=DataType.TEXT),
            Property(name="article", data_type=DataType.TEXT),
            Property(name="section", data_type=DataType.TEXT),
        ],
        vector_config=Configure.VectorIndex.hnsw(
            distance_metric=weaviate.classes.config.VectorDistances.COSINE
        )
    )
    print(f"✅ Collection '{COLLECTION_NAME}' created.")

def smart_chunk_logic(filepath):
    """
    Custom Logic: Splits PDF by 'MADDE' (Article) but keeps 'BÖLÜM' (Section) context.
    """
    reader = pypdf.PdfReader(filepath)
    full_text = ""
    for page in reader.pages:
        full_text += page.extract_text() + "\n"

    # Cleaning: Remove header/footer noise if distinct, normalize spaces
    # Regex Explanation:
    # 1. Finds 'BİRİNCİ BÖLÜM', 'İKİNCİ BÖLÜM' etc. to update context.
    # 2. Finds 'MADDE 1-', 'MADDE 2-' to split chunks.
    
    chunks = []
    lines = full_text.split('\n')
    
    current_section = "Genel"
    current_article_buffer = ""
    current_article_title = "Giriş"
    
    # Regex patterns
    section_pattern = re.compile(r"([A-ZİĞÜŞÖÇ]+\s+BÖLÜM)") # e.g., "BİRİNCİ BÖLÜM"
    article_pattern = re.compile(r"^(MADDE\s+\d+)")        # e.g., "MADDE 1"

    for line in lines:
        line = line.strip()
        if not line: continue

        # A. Check for New Section (Bölüm)
        section_match = section_pattern.search(line)
        if section_match:
            current_section = section_match.group(1)
            # Don't split just yet, wait for the next Madde

        # B. Check for New Article (Madde)
        article_match = article_pattern.search(line)
        if article_match:
            # 1. Save the PREVIOUS article (if exists)
            if current_article_buffer:
                chunks.append({
                    "text": current_article_buffer.strip(),
                    "section": current_section,
                    "article": current_article_title
                })
            
            # 2. Start NEW article
            current_article_title = article_match.group(1) # e.g. "MADDE 5"
            current_article_buffer = line + " " # Start buffer with title
        else:
            # C. Just normal text, append to current buffer
            current_article_buffer += line + " "

    # Don't forget the very last article in the buffer!
    if current_article_buffer:
        chunks.append({
            "text": current_article_buffer.strip(),
            "section": current_section,
            "article": current_article_title
        })

    return chunks


if __name__ == "__main__":
    try:
        create_collection()
        collection = client.collections.get(COLLECTION_NAME)
        
        for filename in os.listdir(DATA_FOLDER):
            if filename.endswith(".pdf"):
                print(f"📄 Processing Regulation: {filename}...")
                
                # 1. Smart Parsing
                chunks = smart_chunk_logic(os.path.join(DATA_FOLDER, filename))
                print(f"   -> Extracted {len(chunks)} Articles (Maddeler).")

                # 2. Vectorize & Insert
                for i, item in enumerate(chunks):
                    # Combine context for the AI: "SECTION: X. CONTENT: Y"
                    combined_text = f"BÖLÜM: {item['section']}\n{item['text']}"
                    
                    vector = embed_model.encode(combined_text).tolist()
                    
                    collection.data.insert(
                        properties={
                            "content": combined_text, # We store the full text
                            "source": filename,
                            "section": item['section'],
                            "article": item['article']
                        },
                        vector=vector
                    )
                    if i % 10 == 0: print(f"   Inserted {i}/{len(chunks)}...", end="\r")

        print("\n🎉 Ingestion Complete! Ready for specific regulation questions.")
    finally:
        client.close()