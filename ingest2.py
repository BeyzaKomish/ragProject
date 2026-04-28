import weaviate
from weaviate.classes.config import Property, DataType, Configure
from sentence_transformers import SentenceTransformer
import os
import re
import shutil

# --- AYARLAR ---
DATA_FOLDER = "data"
DEBUG_FOLDER = "debug_chunks"
COLLECTION_NAME = "Instructions_V3" 

print("Model Yükleniyor...")
embed_model = SentenceTransformer('sentence-transformers/paraphrase-multilingual-mpnet-base-v2')

# Weaviate Bağlantısı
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
    
    client.collections.create(
        name=COLLECTION_NAME,
        properties=[
            Property(name="text", data_type=DataType.TEXT),
            Property(name="doc_id", data_type=DataType.TEXT),
            Property(name="regulation", data_type=DataType.TEXT),
            Property(name="chapter", data_type=DataType.TEXT),
            Property(name="chapter_title", data_type=DataType.TEXT),
            Property(name="article_no", data_type=DataType.TEXT),
            Property(name="sub_title", data_type=DataType.TEXT),
            Property(name="source", data_type=DataType.TEXT),
        ],
        vector_index_config=Configure.VectorIndex.hnsw(
            distance_metric=weaviate.classes.config.VectorDistances.COSINE
        )
    )
    print(f"Collection '{COLLECTION_NAME}' oluşturuldu.")

def clean_text(text):
    return re.sub(r'\s+', ' ', text).strip()

def export_chunk(chunk, folder):
    filename = f"{chunk['doc_id']}.txt"
    safe_filename = re.sub(r'[<>:"/\\|?*]', '_', filename)
    
    with open(os.path.join(folder, safe_filename), "w", encoding="utf-8") as f:
        f.write(f"YÖNETMELİK: {chunk['regulation']}\n")
        f.write(f"BÖLÜM: {chunk['chapter']}\n")
        f.write(f"BÖLÜM BAŞLIĞI: {chunk['chapter_title']}\n")
        f.write(f"ALT BAŞLIK: {chunk['sub_title']}\n")
        f.write(f"İÇERİK:\n{chunk['text']}")

def parse_markdown_regex(file_path, filename):
    with open(file_path, "r", encoding="utf-8") as f:
        lines = f.readlines()

    chunks = []
    
    current_regulation = filename.replace(".md", "").replace("_", " ")
    current_chapter = "GİRİŞ"
    current_chapter_title = "Genel"
    
    pending_sub_title = None 
    current_sub_title = "Genel"
    current_article_no = "0"
    current_text_buffer = []

    # --- REGEX TANIMLARI ---
    REGEX_REGULATION = re.compile(r"^#\s+(.*)")
    REGEX_CHAPTER_NO = re.compile(r"^##\s+(.*)")
    REGEX_CHAPTER_TITLE = re.compile(r"^###\s+(.*)")
    REGEX_SUB_TITLE = re.compile(r"^\*\*(.*)\*\*\s*$")
    REGEX_MADDE_START = re.compile(r"^MADDE\s+(\d+)", re.IGNORECASE)

    def save_chunk():
        # Check how this line below changes the behaviour of the system 
        nonlocal current_text_buffer, current_article_no, current_regulation, current_chapter, current_chapter_title, current_sub_title
        if current_text_buffer and current_article_no != "0":
            safe_reg = re.sub(r'\s+', '', current_regulation)[:15].upper()
            
            # --- DÜZELTME: Dosya adı çakışmasını önle ---
            doc_id = f"{safe_reg}-MD-{current_article_no}"
            
            full_text = " ".join(current_text_buffer)
            chunks.append({
                "doc_id": doc_id,
                "regulation": current_regulation,
                "chapter": current_chapter,
                "chapter_title": current_chapter_title,
                "article_no": current_article_no,
                "sub_title": current_sub_title,
                "text": clean_text(full_text),
                "source": filename
            })
            current_text_buffer.clear()

    for line in lines:
        line = line.strip()
        if not line: continue

        # 1. YÖNETMELİK (#)
        match_reg = REGEX_REGULATION.match(line)
        if match_reg:
            save_chunk() 
            current_text_buffer = []
            current_article_no = "0"
            current_regulation = match_reg.group(1).strip()
            continue

        # 2. BÖLÜM NO (##)
        match_chap = REGEX_CHAPTER_NO.match(line)
        if match_chap:
            save_chunk()
            current_chapter = match_chap.group(1).strip()

            continue

        # 3. BÖLÜM BAŞLIĞI (###)
        match_title = REGEX_CHAPTER_TITLE.match(line)
        if match_title:
            save_chunk()
            current_chapter_title = match_title.group(1).strip()

            continue

        # 4. ALT BAŞLIK (**...**)
        match_sub = REGEX_SUB_TITLE.match(line)
        if match_sub:
            pending_sub_title = match_sub.group(1).strip()
            continue

        # 5. MADDE BAŞLANGICI
        match_madde = REGEX_MADDE_START.match(line)
        if match_madde:
            save_chunk()
            
            raw_no = match_madde.group(1)
            
            # --- KRİTİK DÜZELTME: "GEÇİCİ" KONTROLÜ ---
            # Eğer satırda GEÇİCİ kelimesi varsa, numarayı değiştir.
            # Örn: "1" -> "GECICI_1"
            if "GEÇİCİ" in line.upper() or "GEÇICI" in line.upper():
                current_article_no = f"GECICI_{raw_no}"
            else:
                current_article_no = raw_no
            
            if pending_sub_title:
                current_sub_title = pending_sub_title
                pending_sub_title = None 
            else:
                current_sub_title = "Başlıksız" 
            
            current_text_buffer = [line]
            continue

        # 6. İÇERİK
        current_text_buffer.append(line)

    save_chunk()
    return chunks

if __name__ == "__main__":
    if os.path.exists(DEBUG_FOLDER):
        shutil.rmtree(DEBUG_FOLDER)
    os.makedirs(DEBUG_FOLDER)

    try:
        create_collection()
        collection = client.collections.get(COLLECTION_NAME)
        
        for filename in os.listdir(DATA_FOLDER):
            if filename.endswith(".md"):
                print(f"İşleniyor: {filename}...")
                
                chunks = parse_markdown_regex(os.path.join(DATA_FOLDER, filename), filename)
                print(f"   -> {len(chunks)} Madde bulundu.")

                for j, item in enumerate(chunks):
                    export_chunk(item, DEBUG_FOLDER)

                    # VEKTÖR METNİ
                    vector_text = (
                        f"YÖNETMELİK: {item['regulation']}\n"
                        f"BÖLÜM: {item['chapter']}\n"
                        f"BÖLÜM BAŞLIĞI: {item['chapter_title']} {item['chapter_title']}\n"
                        f"ALT BAŞLIK: {item['sub_title']} {item['sub_title']}\n"
                        f"MADDE NO: {item['article_no']}\n"
                        f"İÇERİK: {item['text']}"
                    )
                    
                    vector = embed_model.encode(vector_text).tolist()
                    
                    collection.data.insert(
                        properties=item,
                        vector=vector
                    )
                    if j % 10 == 0: print(f"   Yüklenen {j}/{len(chunks)}...", end="\r")
                print(f"   Yüklenen {len(chunks)}/{len(chunks)}") 

        print(f"\n İşlem Tamamlandı")
    finally:
        client.close()