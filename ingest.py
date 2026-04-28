import weaviate
from weaviate.classes.config import Property, DataType, Configure
from sentence_transformers import SentenceTransformer
import os
import re
import shutil

# --- AYARLAR ---
DATA_FOLDER = "data"
DEBUG_FOLDER = "debug_chunks"
COLLECTION_NAME = "Instructions_Final2"

print("Transformer Modeli Yükleniyor...")
embed_model = SentenceTransformer('sentence-transformers/paraphrase-multilingual-mpnet-base-v2')

def create_collection(client):
    """Weaviate koleksiyonunu güvenli bir şekilde oluşturur."""
    if client.collections.exists(COLLECTION_NAME):
        client.collections.delete(COLLECTION_NAME)
    
    client.collections.create(
        name=COLLECTION_NAME,
        properties=[
            Property(name="text", data_type=DataType.TEXT),
            Property(name="doc_id", data_type=DataType.TEXT),
            Property(name="regulation", data_type=DataType.TEXT),
            Property(name="article_no", data_type=DataType.TEXT)
        ],
        vector_index_config=Configure.VectorIndex.hnsw(
            distance_metric=weaviate.classes.config.VectorDistances.COSINE
        )
    )
    print(f"Koleksiyon '{COLLECTION_NAME}' başarıyla oluşturuldu.")

def parse_safely(file_path, filename):
    """Hiçbir metni kaybetmeden, bentleri giriş cümlesiyle birleştirerek böler."""
    chunks = []
    
    # Başlangıç Durumu (State) ve Giriş Tamponu (Intro Buffer)
    state = {
        "reg": filename.replace(".md", "").replace("_", " "),
        "chap": "Genel",
        "title": "Genel Hükümler",
        "sub": "Genel",
        "art_no": "0",
        "intro_buffer": "",         # Fıkra/Madde giriş cümlesini tutar
        "gathering_intro": False    # Giriş cümlesi okunmaya devam ediyor mu?
    }
    
    active_chunk = None
    chunk_counter = 1

    with open(file_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line: 
                continue

            # 1. KÜNYE GÜNCELLEMELERİ (Metadata - Markdown Başlıkları)
            if line.startswith("# "): 
                state["reg"] = line[2:].strip()
                continue
            if line.startswith("## "): 
                state["chap"] = line[3:].strip()
                continue
            if line.startswith("### "): 
                state["title"] = line[4:].strip()
                continue
            if line.startswith("**") and line.endswith("**"): 
                state["sub"] = line.strip("* ")
                continue

            # 2. YENİ MADDE BAŞLANGICI
            madde_match = re.match(r"^MADDE\s+(\d+)", line, re.IGNORECASE)
            if madde_match:
                raw_no = madde_match.group(1)
                state["art_no"] = f"GECICI_{raw_no}" if "GEÇİCİ" in line.upper() or "GEÇICI" in line.upper() else raw_no
                
                state["intro_buffer"] = line
                state["gathering_intro"] = True # Giriş metni toplamaya başla
                
                active_chunk = {
                    "reg": state["reg"], "chap": state["chap"], "title": state["title"],
                    "sub": state["sub"], "art_no": state["art_no"], "content": line
                }
                chunks.append(active_chunk)
                continue

            # 3. YENİ FIKRA BAŞLANGICI Örn: (1), (2)
            fikra_match = re.match(r"^\((\d+)\)", line)
            if fikra_match and active_chunk is not None:
                state["intro_buffer"] = line
                state["gathering_intro"] = True # Fıkranın girişini toplamaya başla
                
                active_chunk = {
                    "reg": state["reg"], "chap": state["chap"], "title": state["title"],
                    "sub": state["sub"], "art_no": state["art_no"], "content": line
                }
                chunks.append(active_chunk)
                continue

            # 4. YENİ BENT BAŞLANGICI Örn: a), b), 1)
            bent_match = re.match(r"^([a-zçğıöşüA-Z0-9]+)\)", line)
            if bent_match and active_chunk is not None:
                state["gathering_intro"] = False # Bent başladıysa giriş cümlesi bitmiştir
                
                # BENT İÇİN SİHİRLİ DOKUNUŞ: Bent metninin başına giriş tamponunu ekle
                combined_content = f"{state['intro_buffer']} {line}"
                
                active_chunk = {
                    "reg": state["reg"], "chap": state["chap"], "title": state["title"],
                    "sub": state["sub"], "art_no": state["art_no"], "content": combined_content
                }
                chunks.append(active_chunk)
                continue

            # 5. İÇERİK BİRLEŞTİRME (Kayıpsız Ekleme - Cümle devamı)
            if active_chunk is not None:
                active_chunk["content"] += f" {line}"
                
                # Eğer bent başlamadıysa ve biz hala giriş cümlesi (örn: fıkra başı) okuyorsak tampona da ekle
                if state["gathering_intro"]:
                    state["intro_buffer"] += f" {line}"

    # --- TAM İSTENİLEN FORMATTA DÜZENLEME ---
    formatted_chunks = []
    for c in chunks:
        final_text = (
            f"YÖNETMELİK: {c['reg']}\n"
            f"BÖLÜM: {c['chap']} - {c['title']}\n"
            f"ALT BAŞLIK: {c['sub']}\n"
            f"MADDE NO: {c['art_no']}\n"
            f"İÇERİK:\n{c['content']}"
        )
        
        doc_id = f"DOC_{chunk_counter}"
        chunk_counter += 1
        
        formatted_chunks.append({
            "doc_id": doc_id,
            "regulation": c['reg'],
            "article_no": c['art_no'],
            "text": final_text
        })

    return formatted_chunks

# --- ANA DÖNGÜ VE YÜKLEME ---
if __name__ == "__main__":
    if os.path.exists(DEBUG_FOLDER):
        shutil.rmtree(DEBUG_FOLDER)
    os.makedirs(DEBUG_FOLDER)

    print("Weaviate'e bağlanılıyor...")
    # Bağlantıyı 'with' ile açıyoruz: Çökse bile bağlantı güvenle kapanır.
    with weaviate.connect_to_custom(
        http_host="localhost", http_port=8090, http_secure=False,
        grpc_host="localhost", grpc_port=50051, grpc_secure=False,
    ) as client:
        
        create_collection(client)
        collection = client.collections.get(COLLECTION_NAME)

        for filename in os.listdir(DATA_FOLDER):
            if filename.endswith(".md"):
                print(f"\nİşleniyor: {filename}...")
                
                items = parse_safely(os.path.join(DATA_FOLDER, filename), filename)
                print(f"   -> {len(items)} bilgi kartı çıkarıldı.")

                for i, item in enumerate(items):
                    # 1. Debug klasörüne yaz (Gözle kontrol için)
                    with open(os.path.join(DEBUG_FOLDER, f"{item['doc_id']}.txt"), "w", encoding="utf-8") as f:
                        f.write(item['text'])

                    # 2. Vektörle ve Veritabanına Ekle
                    vector = embed_model.encode(item["text"]).tolist()
                    collection.data.insert(
                        properties=item,
                        vector=vector
                    )
                
                print(f"   -> {filename} başarıyla Weaviate'e yüklendi.")

    print("\n🚀 Tüm işlemler tamamlandı. Bağlantı güvenle kapatıldı.")